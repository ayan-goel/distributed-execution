//go:build integration

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

func ageAPIMetadataJobs(t *testing.T, pool *pgxpool.Pool, ids []string) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	// Only this disposable fixture bypasses the immutable clock; sealing still
	// validates the actual project, terminal state, age, and artifact obligations.
	if _, err := tx.Exec(ctx, `SET CONSTRAINTS ALL IMMEDIATE;
		ALTER TABLE jobs DISABLE TRIGGER protect_job_terminal_clock`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE jobs SET terminal_at=clock_timestamp()-interval '91 days' WHERE id=ANY($1::uuid[]) AND terminal_at IS NOT NULL", ids); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "ALTER TABLE jobs ENABLE TRIGGER protect_job_terminal_clock"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPMetadataRetentionFencesNewRetriesAndKeepsAdmittedReplay(t *testing.T) {
	pool := apiPool(t)
	ctx := context.Background()
	submit, _, err := store.IssueToken(ctx, pool, "research", store.RoleSubmit)
	if err != nil {
		t.Fatal(err)
	}
	foreign, _, err := store.IssueToken(ctx, pool, "other", store.RoleSubmit)
	if err != nil {
		t.Fatal(err)
	}
	job, err := spec.DecodeJob(bytes.NewReader(jobBody(t)))
	if err != nil {
		t.Fatal(err)
	}
	sweep := spec.Sweep{APIVersion: spec.APIVersion, Kind: "Sweep", Metadata: job.Metadata,
		Spec: spec.SweepSpec{JobTemplate: job, Matrix: map[string][]string{"SEED": {"1", "2"}}, MaxConcurrent: 2}}
	body, _ := json.Marshal(sweep)
	h := New(pool, resolverFunc(func(context.Context, string) (string, error) {
		return "registry.example.org/eval@sha256:" + strings.Repeat("a", 64), nil
	}), nil)
	created := call(h, "POST", "/v1/sweeps", submit, "metadata-source", body)
	var source store.SweepRecord
	if created.Code != 201 || json.Unmarshal(created.Body.Bytes(), &source) != nil {
		t.Fatal("source admission failed", created.Code, created.Body.String())
	}
	for _, id := range source.ChildIDs {
		if _, err := store.RequestCancellation(ctx, pool, source.ProjectID, id); err != nil {
			t.Fatal(err)
		}
	}
	path := "/v1/sweeps/" + source.ID + "/retry"
	before := call(h, "POST", path, submit, "before-expiry", nil)
	if before.Code != 201 {
		t.Fatal(before.Code, before.Body.String())
	}
	ageAPIMetadataJobs(t, pool, source.ChildIDs)
	if _, err := store.SealJobMetadataExpiry(ctx, pool, source.ProjectID, source.ChildIDs[0]); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		token, key string
		code       int
	}{
		{submit, "after-expiry", 410}, {foreign, "after-expiry", 404}, {"", "after-expiry", 401}, {submit, "before-expiry", 200},
	} {
		response := call(h, "POST", path, tc.token, tc.key, nil)
		if response.Code != tc.code {
			t.Fatal("expiry response broke scope/replay", response.Code, tc.code, response.Body.String())
		}
		if tc.code == 410 {
			var result struct{ Error APIError }
			if json.Unmarshal(response.Body.Bytes(), &result) != nil || result.Error.Code != "METADATA_EXPIRED" || result.Error.Retryable || result.Error.RequestID == "" {
				t.Fatal("invalid expiry error contract", response.Body.String())
			}
		}
	}
	var keys int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM idempotency_keys WHERE endpoint=$1", path).Scan(&keys); err != nil || keys != 1 {
		t.Fatal("expired retry admitted work or lost replay identity", keys, err)
	}
}
