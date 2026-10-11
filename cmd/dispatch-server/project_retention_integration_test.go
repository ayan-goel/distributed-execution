//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"testing"

	"dispatch.local/dispatch/internal/store"
)

type retentionCommandOutput struct {
	ProjectID string                `json:"projectId"`
	Project   string                `json:"project"`
	Policy    store.RetentionPolicy `json:"policy"`
}

func retentionSetArgs(project string, policy store.RetentionPolicy) []string {
	return []string{"project", "retention", "set", "--project", project,
		"--job-seconds", strconv.FormatInt(policy.JobSeconds, 10),
		"--success-seconds", strconv.FormatInt(policy.SuccessfulArtifactSeconds, 10),
		"--failure-seconds", strconv.FormatInt(policy.FailedArtifactSeconds, 10),
		"--orphan-seconds", strconv.FormatInt(policy.OrphanUploadSeconds, 10)}
}

func TestProjectRetentionCommands(t *testing.T) {
	configureServerTestDatabase(t)
	ctx := context.Background()
	command := func(args ...string) retentionCommandOutput {
		t.Helper()
		var out bytes.Buffer
		if err := run(ctx, args, &out); err != nil {
			t.Fatal(err)
		}
		var result retentionCommandOutput
		if err := json.Unmarshal(out.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if result.ProjectID == "" || result.Project == "" {
			t.Fatal("missing project identity", result)
		}
		return result
	}
	initial := command("project", "retention", "get", "--project", "research")
	if initial.Project != "research" || initial.Policy != store.DefaultRetentionPolicy() {
		t.Fatal("incorrect defaults", initial)
	}
	if err := run(ctx, []string{"project", "create", "--name", "other"}, io.Discard); err != nil {
		t.Fatal(err)
	}
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	// Disabled projects still need maintenance policy controls for retained data.
	if _, err := pool.Exec(ctx, "UPDATE projects SET enabled=false WHERE id=$1", initial.ProjectID); err != nil {
		t.Fatal(err)
	}
	for _, policy := range []store.RetentionPolicy{
		{JobSeconds: 1, SuccessfulArtifactSeconds: 1, FailedArtifactSeconds: 1, OrphanUploadSeconds: 1},
		{JobSeconds: store.MaxRetentionSeconds, SuccessfulArtifactSeconds: store.MaxRetentionSeconds, FailedArtifactSeconds: store.MaxRetentionSeconds, OrphanUploadSeconds: store.MaxRetentionSeconds},
	} {
		updated := command(retentionSetArgs("research", policy)...)
		if updated.ProjectID != initial.ProjectID || updated.Policy != policy {
			t.Fatal("incorrect write response", updated)
		}
		// Each command opens a new pool, so this read proves durable persistence.
		if persisted := command("project", "retention", "get", "--project", "research"); persisted != updated {
			t.Fatal("policy did not persist", persisted)
		}
	}
	if other := command("project", "retention", "get", "--project", "other"); other.Policy != store.DefaultRetentionPolicy() {
		t.Fatal("changed another project's policy", other)
	}
	for _, args := range [][]string{
		{"project", "retention", "get", "--project", "missing"},
		retentionSetArgs("missing", store.DefaultRetentionPolicy()),
	} {
		var out bytes.Buffer
		if err := run(ctx, args, &out); err == nil || err.Error() != "project not found" || out.Len() != 0 {
			t.Fatal("unknown project response", err, out.String())
		}
	}
	var count, otherCount int
	if err := pool.QueryRow(ctx, "SELECT count(*) FILTER (WHERE project_id=$1),count(*) FILTER (WHERE project_id<>$1) FROM audit_events WHERE action='RETENTION_POLICY_UPDATED'", initial.ProjectID).Scan(&count, &otherCount); err != nil || count != 2 || otherCount != 0 {
		t.Fatal("incorrect update audit", count, otherCount, err)
	}
	wanted := errors.New("output unavailable")
	if err := run(ctx, []string{"project", "retention", "get", "--project", "research"}, retentionFailWriter{wanted}); !errors.Is(err, wanted) {
		t.Fatal("output failure not propagated", err)
	}
	if err := run(ctx, retentionSetArgs("research", store.DefaultRetentionPolicy()), retentionFailWriter{wanted}); !errors.Is(err, wanted) {
		t.Fatal("write output failure not propagated", err)
	}
	if persisted := command("project", "retention", "get", "--project", "research"); persisted.Policy != store.DefaultRetentionPolicy() {
		t.Fatal("an output failure must not misrepresent a committed update", persisted)
	}
}

type retentionFailWriter struct{ err error }

func (w retentionFailWriter) Write([]byte) (int, error) { return 0, w.err }

func TestProjectRetentionDatabaseErrorIsRedactedAndAtomic(t *testing.T) {
	configureServerTestDatabase(t)
	ctx := context.Background()
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	// Inject a failure only in this test's disposable schema. The command must
	// neither expose backend details nor acknowledge a partially committed policy.
	if _, err := pool.Exec(ctx, `CREATE FUNCTION reject_policy_update() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'private-backend-detail'; END $$;
        CREATE TRIGGER reject_policy_update BEFORE UPDATE ON projects
        FOR EACH ROW EXECUTE FUNCTION reject_policy_update()`); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	policy := store.RetentionPolicy{JobSeconds: 1, SuccessfulArtifactSeconds: 1, FailedArtifactSeconds: 1, OrphanUploadSeconds: 1}
	if err := run(ctx, retentionSetArgs("research", policy), &out); err == nil || err.Error() != "retention policy operation failed" || out.Len() != 0 {
		t.Fatal("unsafe failure response", err, out.String())
	}
	if err := run(ctx, []string{"project", "retention", "get", "--project", "research"}, &out); err != nil {
		t.Fatal(err)
	}
	var result retentionCommandOutput
	if err := json.Unmarshal(out.Bytes(), &result); err != nil || result.Policy != store.DefaultRetentionPolicy() {
		t.Fatal("failed update changed policy", result, err)
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM audit_events WHERE action='RETENTION_POLICY_UPDATED'").Scan(&count); err != nil || count != 0 {
		t.Fatal("failed update produced success audit", count, err)
	}
}

func TestProjectRetentionPolicyControlsArtifactExpiry(t *testing.T) {
	configureServerTestDatabase(t)
	ctx := context.Background()
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	artifactID, _ := seedServerRetentionArtifact(t, pool, nil)
	var projectID string
	if err := pool.QueryRow(ctx, "SELECT id::text FROM projects WHERE name='research'").Scan(&projectID); err != nil {
		t.Fatal(err)
	}
	policy := store.DefaultRetentionPolicy()
	for index, days := range []int64{10, 7, 10} {
		policy.FailedArtifactSeconds = days * 86400
		if err := run(ctx, retentionSetArgs("research", policy), io.Discard); err != nil {
			t.Fatal(err)
		}
		created, err := store.TombstoneExpiredArtifacts(ctx, pool, projectID, 100)
		want := 0
		if index == 1 {
			want = 1
		}
		if err != nil || len(created) != want {
			t.Fatal("policy eligibility", index, len(created), err)
		}
		availability := store.CheckArtifactAvailability(ctx, pool, projectID, []string{artifactID})
		if index == 0 && availability != nil || index > 0 && !errors.Is(availability, store.ErrArtifactExpired) {
			t.Fatal("extension must not restore an already expired artifact", index, availability)
		}
	}
}
