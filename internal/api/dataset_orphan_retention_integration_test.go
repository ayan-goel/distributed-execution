//go:build integration

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"dispatch.local/dispatch/internal/store"
	"github.com/google/uuid"
)

type expiredDatasetStorage struct{ datasetUploadSigner }

func (expiredDatasetStorage) Verify(context.Context, objectstore.Object) error {
	return objectstore.ErrUnavailable
}

func TestHTTPDatasetOrphanRetentionDeniesExpiredGrantsAndCompletion(t *testing.T) {
	for _, duringSigning := range []bool{false, true} {
		name := "before-signing"
		if duringSigning {
			name = "during-signing"
		}
		t.Run(name, func(t *testing.T) {
			pool := apiPool(t)
			ctx := context.Background()
			token, _, err := store.IssueToken(ctx, pool, "research", store.RoleSubmit)
			if err != nil {
				t.Fatal(err)
			}
			p, err := store.Authenticate(ctx, pool, token)
			if err != nil {
				t.Fatal(err)
			}
			request := store.DatasetUploadRequest{ProjectID: p.ProjectID, RequestID: uuid.NewString(), Name: "expired-input", SizeBytes: 3, SHA256: strings.Repeat("a", 64)}
			u, err := store.CreateDatasetUpload(ctx, pool, request)
			if err != nil {
				t.Fatal(err)
			}
			// Age only this isolated schema's fixture before exercising real HTTP
			// grant issuance; restore immutable-upload protection immediately.
			if _, err := pool.Exec(ctx, `ALTER TABLE dataset_uploads DISABLE TRIGGER protect_dataset_upload;
                UPDATE dataset_uploads SET created_at=clock_timestamp()-interval '25 hours';
                ALTER TABLE dataset_uploads ENABLE TRIGGER protect_dataset_upload`); err != nil {
				t.Fatal(err)
			}
			seal := func() {
				t.Helper()
				if sealed, err := store.TombstoneDatasetOrphanUploads(ctx, pool, p.ProjectID, 1); err != nil || len(sealed) != 1 {
					t.Fatal("failed to seal old upload", sealed, err)
				}
			}
			if !duringSigning {
				seal()
			}
			calls := 0
			signer := expiredDatasetStorage{datasetUploadSigner(func(context.Context, string, int64, string, time.Duration) (objectstore.Grant, error) {
				calls++
				seal()
				return objectstore.Grant{URL: "https://storage.example.test/private-grant", Method: http.MethodPut, ExpiresAt: time.Now().Add(time.Minute)}, nil
			})}
			h := New(pool, nil, signer)
			body, _ := json.Marshal(map[string]any{"requestId": request.RequestID, "name": request.Name, "sizeBytes": request.SizeBytes, "sha256": request.SHA256})
			w := call(h, http.MethodPost, "/v1/datasets/uploads", token, "", body)
			wantCalls := 0
			if duringSigning {
				wantCalls = 1
			}
			if w.Code != 410 || !strings.Contains(w.Body.String(), "DATASET_UPLOAD_EXPIRED") || strings.Contains(w.Body.String(), "private-grant") || calls != wantCalls {
				t.Fatal("expired upload leaked new grant or wrong status", w.Code, calls, w.Body.String())
			}
			body, _ = json.Marshal(datasetCompletionRequest{Version: "late-version", Manifest: store.DatasetManifest{Format: "tar.v1", Files: []store.DatasetFile{{Path: "data.txt", SizeBytes: 3, SHA256: strings.Repeat("b", 64)}}}})
			w = call(h, http.MethodPost, "/v1/datasets/uploads/"+u.ID+"/complete", token, "", body)
			if w.Code != 410 || !strings.Contains(w.Body.String(), "DATASET_UPLOAD_EXPIRED") {
				t.Fatal("sealed registration performed verification or revived bytes", w.Code, w.Body.String())
			}
		})
	}
}
