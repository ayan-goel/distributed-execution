//go:build integration

package store

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/jackc/pgx/v5/pgxpool"
)

func artifactRetentionRollbackFixture(t *testing.T, reason string, prepare ...func(*pgxpool.Pool, WorkerIdentity, CompletionRequest)) (*pgxpool.Pool, string, []string) {
	t.Helper()
	pool, worker, request, refs := completionRollbackFixture(t)
	ctx := context.Background()
	for _, setup := range prepare {
		setup(pool, worker, request)
	}
	request.Reason = reason
	signCompletion(t, &request)
	want := "SUCCEEDED"
	if reason != "" {
		want = "FAILED"
	}
	if result, err := CompleteAttempt(ctx, pool, worker, request); err != nil || result.State != want {
		t.Fatal("retention terminal result fixture", result.State, err)
	}
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs WHERE id=$1", request.Authority.JobID).Scan(&project); err != nil {
		t.Fatal(err)
	}
	policy := RetentionPolicy{JobSeconds: 12345, SuccessfulArtifactSeconds: 17, FailedArtifactSeconds: 31, OrphanUploadSeconds: 43}
	if err := SetRetentionPolicy(ctx, pool, project, policy); err != nil {
		t.Fatal(err)
	}
	addSchedulerProject(t, pool, worker)
	foreign := queueAcquisitionJob(t, pool, func(job *spec.Job) {
		job.Metadata.Project = "second"
		job.Spec.Outputs = []spec.Output{{Name: "foreign", Path: "/outputs/foreign", MaxBytes: 32, Required: true}}
	})
	other := acquireSchedulerJob(t, pool, worker, request.Authority.SessionID, foreign.ID)
	finalizeUploadFixture(t, pool, worker, other.Authority)
	artifact := verifiedCatalogArtifact(t, pool, worker, other.Authority, "OUTPUT", "foreign")
	completed := completionRequest()
	completed.Authority, completed.Outputs = other.Authority, []CompletionOutput{{Name: "foreign", ArtifactID: artifact}}
	signCompletion(t, &completed)
	if result, err := CompleteAttempt(ctx, pool, worker, completed); err != nil || result.State != "SUCCEEDED" {
		t.Fatal("foreign eligible artifact fixture", result.State, err)
	}
	// Backdate completed attempts only, so both projects have eligible artifacts
	// without sleeps. The foreign candidate makes project isolation observable.
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '1 hour' WHERE id=$1", request.Authority.AttemptID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '31 days' WHERE id=$1", other.Authority.AttemptID); err != nil {
		t.Fatal(err)
	}
	return pool, project, refs
}

func assertArtifactRetentionRows(t *testing.T, before string, rows fencingRollbackRows, refs []string, seconds int64, started, finished time.Time) []ArtifactTombstone {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	ordered := slices.Clone(refs)
	slices.Sort(ordered)
	var targets []ArtifactTombstone
	for _, id := range ordered {
		artifact := fencingIDRow(t, expected, "artifacts", "id", id)
		upload := fencingIDRow(t, expected, "artifact_uploads", "upload_id", artifact["upload_id"].(string))
		attempt := fencingIDRow(t, expected, "attempts", "id", upload["attempt_id"].(string))
		ended := fencingTime(t, attempt["finished_at"], time.Unix(0, 0), started)
		expires := ended.Add(time.Duration(seconds) * time.Second)
		row := fencingIDRow(t, rows, "artifact_tombstones", "artifact_id", id)
		actualExpiry := fencingTime(t, row["expires_at"], time.Unix(0, 0), started)
		if !actualExpiry.Equal(expires) {
			t.Fatal("artifact expiry differs from frozen outcome policy", actualExpiry, expires)
		}
		created := fencingTime(t, row["created_at"], started, finished)
		expected["artifact_tombstones"] = append(expected["artifact_tombstones"], map[string]any{"artifact_id": id, "retention_seconds": json.Number(fmt.Sprint(seconds)), "expires_at": row["expires_at"], "created_at": row["created_at"], "deleted_at": nil})
		targets = append(targets, ArtifactTombstone{ArtifactID: id, Object: ArtifactObject{Key: upload["object_key"].(string), Version: artifact["object_version"].(string), SizeBytes: fencingInt(t, upload["size_bytes"]), SHA256: upload["sha256"].(string)}, RetentionSeconds: seconds, ExpiresAt: expires.UTC(), CreatedAt: created.UTC()})
	}
	assertUploadRowsEqual(t, expected, rows)
	return targets
}

func assertArtifactRetentionTargets(t *testing.T, actual, expected []ArtifactTombstone) {
	t.Helper()
	if len(actual) != len(expected) {
		t.Fatal("wrong artifact retention target count", len(actual), len(expected))
	}
	for index, want := range expected {
		got := actual[index]
		if got.ArtifactID != want.ArtifactID || got.Object != want.Object || got.RetentionSeconds != want.RetentionSeconds || !got.ExpiresAt.Equal(want.ExpiresAt) || !got.CreatedAt.Equal(want.CreatedAt) {
			t.Fatal("artifact retention target lost exact identity, outcome policy or clock", got.ArtifactID, want.ArtifactID)
		}
		for _, clock := range []time.Time{got.ExpiresAt, got.CreatedAt} {
			if _, offset := clock.Zone(); offset != 0 {
				t.Fatal("artifact retention target clock is not UTC")
			}
		}
	}
}

func TestArtifactRetentionRollsBackEachInsertAndDeferredCommit(t *testing.T) {
	for _, outcome := range []struct {
		name, reason string
		seconds      int64
	}{{"success", "", 17}, {"failure", "OUTPUT_INVALID", 31}} {
		for index, name := range []string{"alpha", "omega", "stderr", "stdout", "commit"} {
			t.Run(outcome.name+"/"+name, func(t *testing.T) {
				pool, project, refs := artifactRetentionRollbackFixture(t, outcome.reason)
				local := nonUTCFixturePool(t, pool)
				ctx := context.Background()
				boundary := uploadRollbackBoundary{name: name, table: "artifact_tombstones", operation: "INSERT", predicate: fmt.Sprintf("NEW.artifact_id='%s'::uuid", refs[index%len(refs)]), deferred: name == "commit"}
				remove := installUploadRollbackFault(t, pool, boundary)
				// Snapshot serialization must match the UTC baseline even when the
				// operation uses a non-UTC connection and timestamp decoder.
				if _, err := pool.Exec(ctx, "ALTER FUNCTION fixture_upload_rollback() SET timezone='UTC'"); err != nil {
					t.Fatal(err)
				}
				before := rollbackRows(t, pool)
				started := datasetRollbackClock(t, pool)
				targets, err := TombstoneExpiredArtifacts(ctx, local, project, 10)
				finished := datasetRollbackClock(t, pool)
				if len(targets) != 0 {
					t.Fatal("failed retention exposed uncommitted deletion targets", len(targets))
				}
				pending := datasetRollbackPending(t, err, boundary)
				// The four targets share one INSERT statement; any AFTER fault sees
				// its complete batch, while every unrelated table/row stays strict.
				assertArtifactRetentionRows(t, before, pending, refs, outcome.seconds, started, finished)
				if rollbackRows(t, pool) != before {
					t.Fatal("retention failure changed eligibility, canonical results or authority")
				}
				remove()
				started = datasetRollbackClock(t, pool)
				targets, err = TombstoneExpiredArtifacts(ctx, local, project, 10)
				finished = datasetRollbackClock(t, pool)
				if err != nil {
					t.Fatal("artifact retention did not recover", err)
				}
				committed := rollbackRows(t, pool)
				want := assertArtifactRetentionRows(t, before, decodeFencingRows(t, []byte(committed)), refs, outcome.seconds, started, finished)
				assertArtifactRetentionTargets(t, targets, want)
				if repeated, err := TombstoneExpiredArtifacts(ctx, local, project, 10); err != nil || len(repeated) != 0 || rollbackRows(t, pool) != committed {
					t.Fatal("retention repeated targets or changed frozen decisions", len(repeated), err)
				}
			})
		}
	}
}
