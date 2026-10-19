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
)

func assertDatasetOrphanSeedRows(t *testing.T, before string, actual fencingRollbackRows, owner DatasetOrphanUploadTombstone, started, finished time.Time) {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	row := fencingIDRow(t, actual, "dataset_orphan_cleanup_scans", "upload_id", owner.UploadID)
	fencingTime(t, row["next_scan_at"], started, finished)
	expected["dataset_orphan_cleanup_scans"] = append(expected["dataset_orphan_cleanup_scans"], map[string]any{"upload_id": owner.UploadID, "key_marker": "", "version_id_marker": "", "revision": json.Number("0"), "next_scan_at": row["next_scan_at"]})
	assertUploadRowsEqual(t, expected, actual)
}

func TestDatasetOrphanCleanupSeedRollsBackInsertAndImplicitCommit(t *testing.T) {
	for _, deferred := range []bool{false, true} {
		t.Run(fmt.Sprintf("deferred-%v", deferred), func(t *testing.T) {
			pool, dataset, owner := datasetOrphanCleanupFixture(t)
			if owner.ProtectedVersion != dataset.Object.Version || owner.UploadID != dataset.UploadID {
				t.Fatal("fixture lost registered dataset exclusion")
			}
			ageDatasetOrphanCleanupFixture(t, pool)
			boundary := uploadRollbackBoundary{name: "scan", table: "dataset_orphan_cleanup_scans", operation: "INSERT", predicate: fmt.Sprintf("NEW.upload_id='%s'::uuid", owner.UploadID), deferred: deferred}
			remove := installUploadRollbackFault(t, pool, boundary)
			before := rollbackRows(t, pool)
			calls, allowList := 0, false
			var stop context.CancelFunc
			var started time.Time
			objects := orphanCleanupStorage{
				list: func(ctx context.Context, key string, cursor objectstore.VersionInventoryCursor, limit int) (objectstore.VersionInventoryPage, error) {
					if !allowList || key != owner.ObjectKey || cursor != (objectstore.VersionInventoryCursor{}) || limit != objectstore.MaxVersionInventoryPage {
						t.Fatal("listing escaped seed commit or changed exact scope")
					}
					calls++
					assertDatasetOrphanSeedRows(t, before, decodeFencingRows(t, []byte(rollbackRows(t, pool))), owner, started, datasetRollbackClock(t, pool))
					// Observe the committed seed, then cancel the next stage so this
					// audit cannot mistake page or deletion writes for seed recovery.
					stop()
					return objectstore.VersionInventoryPage{}, ctx.Err()
				},
				delete: func(context.Context, string, string) error {
					t.Fatal("cancelled seed recovery reached deletion")
					return nil
				},
			}
			started = datasetRollbackClock(t, pool)
			batch, err := ReconcileDatasetOrphanCleanup(context.Background(), pool, objects, "", 1)
			finished := datasetRollbackClock(t, pool)
			if batch != (OrphanCleanupBatch{After: owner.UploadID}) || calls != 0 {
				t.Fatal("failed seed exposed committed storage progress", batch, calls)
			}
			assertDatasetOrphanSeedRows(t, before, datasetRollbackPending(t, err, boundary), owner, started, finished)
			if rollbackRows(t, pool) != before {
				t.Fatal("failed seed changed dataset, exclusion or cleanup authority")
			}
			remove()
			allowList = true
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stop = cancel
			started = datasetRollbackClock(t, pool)
			batch, err = ReconcileDatasetOrphanCleanup(ctx, pool, objects, "", 1)
			finished = datasetRollbackClock(t, pool)
			if !errors.Is(err, context.Canceled) || batch != (OrphanCleanupBatch{After: owner.UploadID, Failed: 1}) || calls != 1 {
				t.Fatal("seed recovery missed deliberately cancelled listing", batch, calls, err)
			}
			committed := rollbackRows(t, pool)
			assertDatasetOrphanSeedRows(t, before, decodeFencingRows(t, []byte(committed)), owner, started, finished)
			ctx, cancelAgain := context.WithCancel(context.Background())
			defer cancelAgain()
			stop = cancelAgain
			if repeated, err := ReconcileDatasetOrphanCleanup(ctx, pool, objects, "", 1); !errors.Is(err, context.Canceled) || repeated != batch || calls != 2 || rollbackRows(t, pool) != committed {
				t.Fatal("repeated seed changed discovery, exclusion or dataset history", repeated, calls, err)
			}
		})
	}
}
