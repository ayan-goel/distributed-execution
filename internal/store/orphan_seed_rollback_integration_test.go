//go:build integration

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func orphanSeedRollbackFixture(t *testing.T) (*pgxpool.Pool, OrphanUploadTombstone) {
	t.Helper()
	pool, worker, request := artifactFixture(t)
	ctx := context.Background()
	failed := errors.New("fixture version verification failed")
	for _, version := range []string{"alpha", "omega"} {
		candidate := request
		candidate.RequestID, candidate.Object.Version = uuid.NewString(), version
		if _, err := FinalizeUpload(ctx, pool, worker, candidate, func(context.Context, ArtifactObject) error { return failed }); !errors.Is(err, failed) {
			t.Fatal("known unverified version fixture", err)
		}
	}
	if result, err := FinalizeUpload(ctx, pool, worker, request, verifiedFixtureObject); err != nil || result.Artifact == nil {
		t.Fatal("protected verified version fixture", result, err)
	}
	finishMultipartRetentionAttempt(t, pool, worker, UploadRequest{Authority: request.Authority}, "OUTPUT_INVALID", "25 hours")
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs WHERE id=$1", request.Authority.JobID).Scan(&project); err != nil {
		t.Fatal(err)
	}
	sealed, err := TombstoneOrphanUploads(ctx, pool, project, 1)
	if err != nil || len(sealed) != 1 || sealed[0].UploadID != request.UploadID || sealed[0].ProtectedVersion != request.Object.Version {
		t.Fatal("known version owner fixture", sealed, err)
	}
	if prior, err := TombstoneOrphanVersions(ctx, pool, request.UploadID, []string{"retained"}); err != nil || len(prior) != 1 {
		t.Fatal("prior version receipt fixture", prior, err)
	}
	return pool, sealed[0]
}

func assertOrphanSeedRows(t *testing.T, before string, actual fencingRollbackRows, owner OrphanUploadTombstone, versions bool, started, finished time.Time) {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	row := fencingIDRow(t, actual, "orphan_cleanup_scans", "upload_id", owner.UploadID)
	fencingTime(t, row["next_scan_at"], started, finished)
	expected["orphan_cleanup_scans"] = append(expected["orphan_cleanup_scans"], map[string]any{"upload_id": owner.UploadID, "key_marker": "", "version_id_marker": "", "revision": json.Number("0"), "next_scan_at": row["next_scan_at"]})
	body, err := json.Marshal(expected)
	if err != nil {
		t.Fatal(err)
	}
	var added []string
	if versions {
		added = []string{"alpha", "omega"}
	}
	assertOrphanVersionRows(t, string(body), actual, owner, added, started, finished)
}

func TestOrphanCleanupSeedRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for index, name := range []string{"scan", "alpha", "omega", "commit"} {
		t.Run(name, func(t *testing.T) {
			pool, owner := orphanSeedRollbackFixture(t)
			boundary := uploadRollbackBoundary{name: name, table: "orphan_cleanup_scans", operation: "INSERT", predicate: fmt.Sprintf("NEW.upload_id='%s'::uuid", owner.UploadID), deferred: index == 3}
			if index == 1 || index == 2 {
				boundary.table, boundary.predicate = "orphan_version_tombstones", fmt.Sprintf("NEW.upload_id='%s'::uuid AND NEW.object_version='%s'", owner.UploadID, name)
			}
			remove := installUploadRollbackFault(t, pool, boundary)
			before := rollbackRows(t, pool)
			calls, allowList := 0, false
			var stop context.CancelFunc
			var started time.Time
			objects := orphanCleanupStorage{
				list: func(ctx context.Context, key string, cursor objectstore.VersionInventoryCursor, limit int) (objectstore.VersionInventoryPage, error) {
					if !allowList || key != owner.ObjectKey || cursor != (objectstore.VersionInventoryCursor{}) || limit != objectstore.MaxVersionInventoryPage {
						t.Fatal("storage discovery escaped the intended seed boundary or changed its scope")
					}
					calls++
					assertOrphanSeedRows(t, before, decodeFencingRows(t, []byte(rollbackRows(t, pool))), owner, true, started, datasetRollbackClock(t, pool))
					// Cancel the following I/O stage, isolating committed seed recovery
					// from later cursor/deletion writes in the public reconciler.
					stop()
					return objectstore.VersionInventoryPage{}, ctx.Err()
				},
				delete: func(context.Context, string, string) error {
					t.Fatal("cancelled discovery reached deletion")
					return nil
				},
			}
			started = datasetRollbackClock(t, pool)
			batch, err := ReconcileOrphanCleanup(context.Background(), pool, objects, "", 1)
			finished := datasetRollbackClock(t, pool)
			if batch != (OrphanCleanupBatch{After: owner.UploadID}) || calls != 0 {
				t.Fatal("failed seed exposed scan/deletion progress", batch, calls)
			}
			pending := datasetRollbackPending(t, err, boundary)
			assertOrphanSeedRows(t, before, pending, owner, index > 0, started, finished)
			if rollbackRows(t, pool) != before {
				t.Fatal("failed seeding changed prior receipts, exclusion or authority")
			}
			remove()
			allowList = true
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stop = cancel
			started = datasetRollbackClock(t, pool)
			batch, err = ReconcileOrphanCleanup(ctx, pool, objects, "", 1)
			finished = datasetRollbackClock(t, pool)
			if !errors.Is(err, context.Canceled) || batch != (OrphanCleanupBatch{After: owner.UploadID, Failed: 1}) || calls != 1 {
				t.Fatal("seed recovery did not reach the deliberately cancelled listing", batch, calls, err)
			}
			committed := rollbackRows(t, pool)
			assertOrphanSeedRows(t, before, decodeFencingRows(t, []byte(committed)), owner, true, started, finished)
			ctx, cancelAgain := context.WithCancel(context.Background())
			defer cancelAgain()
			stop = cancelAgain
			if repeated, err := ReconcileOrphanCleanup(ctx, pool, objects, "", 1); !errors.Is(err, context.Canceled) || repeated != batch || calls != 2 || rollbackRows(t, pool) != committed {
				t.Fatal("repeated seed changed durable discovery/receipts", repeated, calls, err)
			}
		})
	}
}
