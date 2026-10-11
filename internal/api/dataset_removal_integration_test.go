//go:build integration

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/cli"
	"dispatch.local/dispatch/internal/objectstore"
	"dispatch.local/dispatch/internal/store"
	"github.com/google/uuid"
)

func TestHTTPAndCLIDatasetRemovalRequireScopedOperatorAndReplay(t *testing.T) {
	pool := apiPool(t)
	ctx := context.Background()
	issue := func(project string, role store.Role) string {
		t.Helper()
		token, _, err := store.IssueToken(ctx, pool, project, role)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	operator := issue("research", store.RoleOperator)
	p, err := store.Authenticate(ctx, pool, operator)
	if err != nil {
		t.Fatal(err)
	}
	upload, err := store.CreateDatasetUpload(ctx, pool, store.DatasetUploadRequest{ProjectID: p.ProjectID, RequestID: uuid.NewString(), Name: "removable", SizeBytes: 3, SHA256: strings.Repeat("a", 64)})
	if err != nil {
		t.Fatal(err)
	}
	dataset, err := store.RegisterDataset(ctx, pool, store.DatasetRegistrationRequest{ProjectID: p.ProjectID, UploadID: upload.ID, Version: "registered-version",
		Manifest: store.DatasetManifest{Format: "tar.v1", Files: []store.DatasetFile{{Path: "data.txt", SizeBytes: 3, SHA256: strings.Repeat("b", 64)}}}}, func(context.Context, objectstore.Object) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	h := New(pool, nil, nil)
	path := "/v1/datasets/" + dataset.ID
	for _, role := range []store.Role{store.RoleRead, store.RoleSubmit} {
		if w := call(h, http.MethodDelete, path, issue("research", role), "", nil); w.Code != 403 {
			t.Fatal("non-operator removed a dataset", role, w.Code)
		}
	}
	if w := call(h, http.MethodDelete, path, issue("other", store.RoleOperator), "", nil); w.Code != 404 {
		t.Fatal("foreign operator discovered or removed a dataset", w.Code)
	}
	for _, test := range []struct{ path, body string }{{path + "?force=true", ""}, {path, `{}`}} {
		if w := call(h, http.MethodDelete, test.path, operator, "", []byte(test.body)); w.Code != 400 {
			t.Fatal("ignored destructive options", w.Code, w.Body.String())
		}
	}
	server := httptest.NewServer(h)
	defer server.Close()
	env := func(key string) string {
		return map[string]string{"DISPATCH_URL": server.URL, "DISPATCH_TOKEN": operator, "DISPATCH_DEV_INSECURE": "1"}[key]
	}
	var out, errout bytes.Buffer
	args := []string{"dataset", "remove", dataset.ID, "--json"}
	if code := cli.Run(ctx, args, env, &out, &errout); code != 0 {
		t.Fatal("CLI removal failed", code, errout.String())
	}
	var removed store.DatasetRemoval
	if json.Unmarshal(out.Bytes(), &removed) != nil || removed.DatasetID != dataset.ID || removed.DeletedAt != nil || removed.Replayed {
		t.Fatal("CLI misreported queued removal", out.String())
	}
	out.Reset()
	errout.Reset()
	if code := cli.Run(ctx, args[:3], env, &out, &errout); code != 0 || !strings.Contains(out.String(), "cleanup pending") {
		t.Fatal("repeat removal failed or claimed physical deletion", code, out.String(), errout.String())
	}
	if w := call(h, http.MethodDelete, path, operator, "", nil); w.Code != 200 || !strings.Contains(w.Body.String(), `"replayed":true`) {
		t.Fatal("HTTP removal did not replay", w.Code, w.Body.String())
	}
}

func TestHTTPDatasetRemovalDuringSigningDeniesFreshGrant(t *testing.T) {
	pool := apiPool(t)
	ctx := context.Background()
	operator, _, err := store.IssueToken(ctx, pool, "research", store.RoleOperator)
	if err != nil {
		t.Fatal(err)
	}
	p, err := store.Authenticate(ctx, pool, operator)
	if err != nil {
		t.Fatal(err)
	}
	request := store.DatasetUploadRequest{ProjectID: p.ProjectID, RequestID: uuid.NewString(), Name: "signing-race", SizeBytes: 3, SHA256: strings.Repeat("a", 64)}
	upload, err := store.CreateDatasetUpload(ctx, pool, request)
	if err != nil {
		t.Fatal(err)
	}
	dataset, err := store.RegisterDataset(ctx, pool, store.DatasetRegistrationRequest{ProjectID: p.ProjectID, UploadID: upload.ID, Version: "registered-version",
		Manifest: store.DatasetManifest{Format: "tar.v1", Files: []store.DatasetFile{{Path: "data.txt", SizeBytes: 3, SHA256: strings.Repeat("b", 64)}}}}, func(context.Context, objectstore.Object) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	signed := false
	signer := datasetUploadSigner(func(context.Context, string, int64, string, time.Duration) (objectstore.Grant, error) {
		signed = true
		if _, err := store.RequestDatasetRemoval(ctx, pool, p, dataset.ID); err != nil {
			t.Fatal(err)
		}
		return objectstore.Grant{URL: "https://storage.example.test/private-grant", Method: http.MethodPut, ExpiresAt: time.Now().Add(time.Minute)}, nil
	})
	body, _ := json.Marshal(map[string]any{"requestId": request.RequestID, "name": request.Name, "sizeBytes": request.SizeBytes, "sha256": request.SHA256})
	w := call(New(pool, nil, signer), http.MethodPost, "/v1/datasets/uploads", operator, "", body)
	if w.Code != 410 || !signed || strings.Contains(w.Body.String(), "private-grant") {
		t.Fatal("removed declaration exposed a fresh signed capability", w.Code, w.Body.String())
	}
}
