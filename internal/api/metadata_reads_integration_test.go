//go:build integration

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"dispatch.local/dispatch/internal/cli"
	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
)

func TestHTTPMetadataExpiryReadsSubmissionRecoveryAndCLIExport(t *testing.T) {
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
	submit, reader, foreign := issue("research", store.RoleSubmit), issue("research", store.RoleRead), issue("other", store.RoleSubmit)
	resolved := 0
	h := New(pool, resolverFunc(func(context.Context, string) (string, error) {
		resolved++
		return "registry.example.org/eval@sha256:" + strings.Repeat("a", 64), nil
	}), nil)
	jobBody := jobBody(t)
	jobResponse := call(h, "POST", "/v1/jobs", submit, "expired-job", jobBody)
	var job store.JobRecord
	if jobResponse.Code != 201 || json.Unmarshal(jobResponse.Body.Bytes(), &job) != nil {
		t.Fatal(jobResponse.Code, jobResponse.Body.String())
	}
	template, err := spec.DecodeJob(bytes.NewReader(jobBody))
	if err != nil {
		t.Fatal(err)
	}
	sweep := spec.Sweep{APIVersion: spec.APIVersion, Kind: "Sweep", Metadata: template.Metadata,
		Spec: spec.SweepSpec{JobTemplate: template, Matrix: map[string][]string{"SEED": {"1", "2"}}, MaxConcurrent: 2}}
	sweepBody, _ := json.Marshal(sweep)
	sweepResponse := call(h, "POST", "/v1/sweeps", submit, "expired-sweep", sweepBody)
	var source store.SweepRecord
	if sweepResponse.Code != 201 || json.Unmarshal(sweepResponse.Body.Bytes(), &source) != nil {
		t.Fatal(sweepResponse.Code, sweepResponse.Body.String())
	}
	for _, id := range source.ChildIDs {
		if _, err := store.RequestCancellation(ctx, pool, source.ProjectID, id); err != nil {
			t.Fatal(err)
		}
	}
	retryPath := "/v1/sweeps/" + source.ID + "/retry"
	retryResponse := call(h, "POST", retryPath, submit, "expired-retry-result", nil)
	var retry store.SweepRetryRecord
	if retryResponse.Code != 201 || json.Unmarshal(retryResponse.Body.Bytes(), &retry) != nil {
		t.Fatal(retryResponse.Code, retryResponse.Body.String())
	}
	ids := append([]string{job.ID}, source.ChildIDs...)
	for _, child := range retry.Children {
		ids = append(ids, child.ID)
	}
	for _, id := range ids {
		if _, err := store.RequestCancellation(ctx, pool, job.ProjectID, id); err != nil {
			t.Fatal(err)
		}
	}
	ageAPIMetadataJobs(t, pool, ids)
	for _, id := range []string{job.ID, source.ChildIDs[0], retry.Children[0].ID} {
		if _, err := store.SealJobMetadataExpiry(ctx, pool, job.ProjectID, id); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range ids {
		if result, err := store.CompactJobMetadata(ctx, pool, job.ProjectID, id); err != nil || !result.JobDone {
			t.Fatal("HTTP fixture did not reclaim expired payloads", result, err)
		}
	}
	for _, path := range []string{
		"/v1/jobs/" + job.ID, "/v1/jobs/" + job.ID + "/attempts", "/v1/jobs/" + job.ID + "/events",
		"/v1/jobs/" + job.ID + "/artifacts", "/v1/sweeps/" + source.ID, "/v1/sweeps/" + retry.ID,
		"/v1/jobs/" + source.ChildIDs[0],
	} {
		for _, tc := range []struct {
			token string
			code  int
		}{{reader, 410}, {foreign, 404}, {"", 401}} {
			response := call(h, "GET", path, tc.token, "", nil)
			if response.Code != tc.code {
				t.Fatal("expiry read escaped scope", path, response.Code, tc.code, response.Body.String())
			}
			if tc.code == 410 {
				var result struct{ Error APIError }
				if json.Unmarshal(response.Body.Bytes(), &result) != nil || result.Error.Code != "METADATA_EXPIRED" || result.Error.Retryable || result.Error.RequestID == "" {
					t.Fatal("invalid expiry error contract", response.Body.String())
				}
			}
		}
	}
	for _, request := range []struct {
		path, key string
		body      []byte
	}{
		{"/v1/jobs", "expired-job", jobBody}, {"/v1/sweeps", "expired-sweep", sweepBody},
		{retryPath, "expired-retry-result", nil}, {"/v1/jobs/" + job.ID + "/cancel", "", nil},
	} {
		response := call(h, "POST", request.path, submit, request.key, request.body)
		if response.Code != 410 {
			t.Fatal("expired mutation/replay returned the wrong result", request.path, response.Code, response.Body.String())
		}
	}
	template.Metadata.Name = "changed-job-request"
	changedJob, _ := json.Marshal(template)
	sweep.Metadata.Name = "changed-sweep-request"
	changedSweep, _ := json.Marshal(sweep)
	for _, request := range []struct {
		path, key string
		body      []byte
	}{{"/v1/jobs", "expired-job", changedJob}, {"/v1/sweeps", "expired-sweep", changedSweep}} {
		if response := call(h, "POST", request.path, submit, request.key, request.body); response.Code != 409 {
			t.Fatal("expired key forgot its request hash", response.Code, response.Body.String())
		}
	}
	if resolved != 2 {
		t.Fatal("expired submission recovery contacted the registry", resolved)
	}
	if response := call(h, "GET", "/v1/jobs", reader, "", nil); response.Code != 200 || strings.Contains(response.Body.String(), job.ID) || strings.Contains(response.Body.String(), source.ChildIDs[0]) {
		t.Fatal("listing exposed expired jobs", response.Code, response.Body.String())
	}
	server := httptest.NewServer(h)
	defer server.Close()
	env := func(key string) string {
		return map[string]string{"DISPATCH_URL": server.URL, "DISPATCH_TOKEN": reader, "DISPATCH_DEV_INSECURE": "1"}[key]
	}
	for _, format := range []string{"json", "csv"} {
		var out, errout bytes.Buffer
		if code := cli.Run(ctx, []string{"sweep", "export", source.ID, "--format", format}, env, &out, &errout); code != 2 || out.Len() != 0 || !strings.Contains(errout.String(), "METADATA_EXPIRED") {
			t.Fatal("expired export wrote partial results or hid the error", format, code, out.String(), errout.String())
		}
	}
	var jobs, keys int
	if err := pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM jobs),(SELECT count(*) FROM idempotency_keys)").Scan(&jobs, &keys); err != nil || jobs != 5 || keys != 3 {
		t.Fatal("expired replay recreated or forgot work", jobs, keys, err)
	}
}
