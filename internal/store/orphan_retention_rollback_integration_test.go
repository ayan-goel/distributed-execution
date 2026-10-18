//go:build integration

package store

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func orphanRetentionRollbackFixture(t *testing.T) (*pgxpool.Pool, string, []string) {
	t.Helper()
	var uploads []string
	pool, project, refs := artifactRetentionRollbackFixture(t, "", func(pool *pgxpool.Pool, worker WorkerIdentity, completion CompletionRequest) {
		// Unverified output declarations exercise null exclusions beside
		// verified output/log versions. All declarations still use live authority.
		for _, name := range []string{"alpha", "omega"} {
			request := uploadRequest()
			request.Authority, request.LogicalName = completion.Authority, name
			result, err := CreateUpload(context.Background(), pool, worker, request)
			if err != nil || result.Upload == nil {
				t.Fatal("unverified orphan declaration fixture", result, err)
			}
			uploads = append(uploads, result.Upload.UploadID)
		}
		var live AttemptAuthority
		ctx := context.Background()
		if err := pool.QueryRow(ctx, `SELECT a.job_id::text,a.id::text,a.generation,a.worker_id::text,a.session_id::text
            FROM attempts a JOIN jobs j ON j.current_attempt_id=a.id
            WHERE a.worker_id=$1 AND a.id<>$2`, worker.WorkerID, completion.Authority.AttemptID).Scan(&live.JobID, &live.AttemptID, &live.Generation, &live.WorkerID, &live.SessionID); err != nil {
			t.Fatal(err)
		}
		finalizeUploadFixture(t, pool, worker, live)
		request := uploadRequest()
		request.Authority, request.Kind, request.LogicalName = live, "LOG", "stdout"
		if result, err := CreateUpload(ctx, pool, worker, request); err != nil || result.Upload == nil {
			t.Fatal("live upload exclusion fixture", result, err)
		}
	})
	frozen := decodeFencingRows(t, []byte(rollbackRows(t, pool)))
	for _, id := range refs {
		uploads = append(uploads, fencingIDRow(t, frozen, "artifacts", "id", id)["upload_id"].(string))
	}
	slices.Sort(uploads)
	return pool, project, uploads
}

func assertOrphanRetentionRows(t *testing.T, before string, actual fencingRollbackRows, uploads []string, started, finished time.Time) []OrphanUploadTombstone {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	targets := make([]OrphanUploadTombstone, 0, len(uploads))
	for _, id := range uploads {
		upload := fencingIDRow(t, expected, "artifact_uploads", "upload_id", id)
		attempt := fencingIDRow(t, expected, "attempts", "id", upload["attempt_id"].(string))
		inactive := fencingTime(t, attempt["finished_at"], time.Unix(0, 0), started)
		row := fencingIDRow(t, actual, "orphan_upload_tombstones", "upload_id", id)
		expires := fencingTime(t, row["expires_at"], time.Unix(0, 0), started)
		if !expires.Equal(inactive.Add(120 * time.Second)) {
			t.Fatal("orphan expiry lost its short-policy grant floor")
		}
		created := fencingTime(t, row["created_at"], started, finished)
		var protected any
		for _, artifact := range expected["artifacts"] {
			if artifact["upload_id"] == id {
				protected = artifact["object_version"]
			}
		}
		expected["orphan_upload_tombstones"] = append(expected["orphan_upload_tombstones"], map[string]any{"upload_id": id, "protected_version": protected, "retention_seconds": json.Number("43"), "inactive_at": attempt["finished_at"], "expires_at": row["expires_at"], "created_at": row["created_at"]})
		version, _ := protected.(string)
		targets = append(targets, OrphanUploadTombstone{UploadID: id, ObjectKey: upload["object_key"].(string), ProtectedVersion: version, RetentionSeconds: 43, InactiveAt: inactive.UTC(), ExpiresAt: expires.UTC(), CreatedAt: created.UTC()})
	}
	assertUploadRowsEqual(t, expected, actual)
	return targets
}

func TestOrphanRetentionRollsBackEachInsertAndDeferredCommit(t *testing.T) {
	for index := range 7 {
		t.Run(fmt.Sprintf("boundary-%d", index), func(t *testing.T) {
			pool, project, uploads := orphanRetentionRollbackFixture(t)
			if len(uploads) != 6 {
				t.Fatal("orphan rollback fixture lost verified or unverified declarations")
			}
			ctx := context.Background()
			local := nonUTCFixturePool(t, pool)
			boundary := uploadRollbackBoundary{name: "upload", table: "orphan_upload_tombstones", operation: "INSERT", predicate: fmt.Sprintf("NEW.upload_id='%s'::uuid", uploads[index%len(uploads)]), deferred: index == 6}
			remove := installUploadRollbackFault(t, pool, boundary)
			// Keep full pending-row serialization independent of the operation's
			// non-UTC decoder and database timezone.
			if _, err := pool.Exec(ctx, "ALTER FUNCTION fixture_upload_rollback() SET timezone='UTC'"); err != nil {
				t.Fatal(err)
			}
			before := rollbackRows(t, pool)
			started := datasetRollbackClock(t, pool)
			targets, err := TombstoneOrphanUploads(ctx, local, project, 10)
			finished := datasetRollbackClock(t, pool)
			if len(targets) != 0 {
				t.Fatal("failed orphan sealing exposed uncommitted cleanup authority")
			}
			pending := datasetRollbackPending(t, err, boundary)
			// All rows share one batch statement, so any AFTER fault must expose
			// the complete pending batch rather than just its triggering row.
			assertOrphanRetentionRows(t, before, pending, uploads, started, finished)
			if rollbackRows(t, pool) != before {
				t.Fatal("orphan sealing failure changed exclusions, publication or authority")
			}
			remove()
			started = datasetRollbackClock(t, pool)
			targets, err = TombstoneOrphanUploads(ctx, local, project, 10)
			finished = datasetRollbackClock(t, pool)
			if err != nil {
				t.Fatal("orphan sealing did not recover", err)
			}
			committed := rollbackRows(t, pool)
			want := assertOrphanRetentionRows(t, before, decodeFencingRows(t, []byte(committed)), uploads, started, finished)
			if !slices.Equal(targets, want) {
				t.Fatal("orphan target changed exact keys, exclusions, policy or UTC clocks")
			}
			if repeated, err := TombstoneOrphanUploads(ctx, local, project, 10); err != nil || len(repeated) != 0 || rollbackRows(t, pool) != committed {
				t.Fatal("orphan seal replay changed frozen eligibility", repeated, err)
			}
		})
	}
}
