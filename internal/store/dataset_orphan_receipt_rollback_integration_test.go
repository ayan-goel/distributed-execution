//go:build integration

package store

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
)

func assertDatasetOrphanReceiptRows(t *testing.T, before string, actual fencingRollbackRows, owner DatasetOrphanUploadTombstone, versions []string, receipts int, lastFailed bool, started, finished time.Time) {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	for index, version := range versions[:receipts] {
		matches := func(row map[string]any) bool {
			return row["upload_id"] == owner.UploadID && row["object_version"] == version
		}
		row := fencingRow(t, actual, "dataset_orphan_version_tombstones", matches)
		prior := fencingRow(t, expected, "dataset_orphan_version_tombstones", matches)
		fencingTime(t, row["last_attempt_at"], started, finished)
		deleted := prior["deleted_at"]
		if !lastFailed || index < receipts-1 {
			fencingTime(t, row["deleted_at"], started, finished)
			deleted = row["deleted_at"]
		}
		setFencingFields(prior, map[string]any{"last_attempt_at": row["last_attempt_at"], "deleted_at": deleted})
	}
	assertUploadRowsEqual(t, expected, actual)
}

func TestDatasetOrphanCleanupReceiptsRollBackEachWriteAndImplicitCommit(t *testing.T) {
	for _, storageFails := range []bool{false, true} {
		for _, deferred := range []bool{false, true} {
			for index := range 3 {
				t.Run(fmt.Sprintf("storage-fails-%v/deferred-%v/receipt-%d", storageFails, deferred, index), func(t *testing.T) {
					pool, owner, after := datasetOrphanPageRollbackFixture(t)
					ctx := context.Background()
					page := objectstore.VersionInventoryPage{Versions: []objectstore.ObjectVersion{{Key: owner.ObjectKey, Version: "page-alpha"}, {Key: owner.ObjectKey, Version: "page-omega"}}}
					prior := rollbackRows(t, pool)
					seedStarted := datasetRollbackClock(t, pool)
					if err := saveDatasetOrphanPage(ctx, pool, owner.UploadID, owner.ObjectKey, 1, after, page); err != nil {
						t.Fatal(err)
					}
					assertDatasetOrphanPageRows(t, prior, decodeFencingRows(t, []byte(rollbackRows(t, pool))), owner, page.Next, true, seedStarted, datasetRollbackClock(t, pool))
					// Freeze only this fixture's listing schedule beyond the test budget,
					// isolating receipt writes without introducing unrelated page updates.
					if _, err := pool.Exec(ctx, "UPDATE dataset_orphan_cleanup_scans SET next_scan_at=clock_timestamp()+interval '1 day' WHERE upload_id=$1", owner.UploadID); err != nil {
						t.Fatal(err)
					}
					versions := []string{"page-alpha", "page-omega", "alpha"}
					boundary := uploadRollbackBoundary{name: "receipt", table: "dataset_orphan_version_tombstones", operation: "UPDATE", predicate: fmt.Sprintf("NEW.upload_id='%s'::uuid AND NEW.object_version='%s'", owner.UploadID, versions[index]), deferred: deferred}
					remove := installUploadRollbackFault(t, pool, boundary)
					before := rollbackRows(t, pool)
					position, failCurrent := 0, storageFails
					calls := map[string]int{}
					objects := orphanCleanupStorage{
						list: func(context.Context, string, objectstore.VersionInventoryCursor, int) (objectstore.VersionInventoryPage, error) {
							t.Fatal("receipt-only fixture unexpectedly listed storage")
							return objectstore.VersionInventoryPage{}, nil
						},
						delete: func(_ context.Context, key, version string) error {
							if position >= len(versions) || key != owner.ObjectKey || version != versions[position] {
								t.Fatal("cleanup repeated acknowledged work or changed exact key/version")
							}
							var deleted *time.Time
							if err := pool.QueryRow(ctx, "SELECT deleted_at FROM dataset_orphan_version_tombstones WHERE upload_id=$1 AND object_version=$2", owner.UploadID, version).Scan(&deleted); err != nil || deleted != nil {
								t.Fatal("receipt preceded the exact-version absence callback", err)
							}
							calls[version]++
							position++
							if failCurrent && version == versions[index] {
								return errors.New("fixture uncertain storage outcome")
							}
							// Success models confirmed absence. PostgreSQL receipt rollback
							// cannot undo an external deletion, and no bytes are deleted here.
							return nil
						},
					}
					started := datasetRollbackClock(t, pool)
					batch, err := ReconcileDatasetOrphanCleanup(ctx, pool, objects, "", 1)
					finished := datasetRollbackClock(t, pool)
					failed := 0
					if storageFails {
						failed = 1
					}
					if batch != (OrphanCleanupBatch{After: owner.UploadID, Attempted: index + 1, Deleted: index, Failed: failed}) || position != index+1 {
						t.Fatal("failed receipt lost exact partial outcome/counters", batch, position)
					}
					pending := datasetRollbackPending(t, err, boundary)
					assertDatasetOrphanReceiptRows(t, before, pending, owner, versions, index+1, storageFails, started, finished)
					matches := func(row map[string]any) bool {
						return row["upload_id"] == owner.UploadID && row["object_version"] == versions[index]
					}
					// Each receipt commits separately; retain earlier acknowledgements
					// and restore only the failed receipt's original fields.
					original := fencingRow(t, decodeFencingRows(t, []byte(before)), "dataset_orphan_version_tombstones", matches)
					setFencingFields(fencingRow(t, pending, "dataset_orphan_version_tombstones", matches), map[string]any{"last_attempt_at": original["last_attempt_at"], "deleted_at": original["deleted_at"]})
					partial := rollbackRows(t, pool)
					assertUploadRowsEqual(t, pending, decodeFencingRows(t, []byte(partial)))
					remove()
					position, failCurrent = index, false
					started = datasetRollbackClock(t, pool)
					batch, err = ReconcileDatasetOrphanCleanup(ctx, pool, objects, "", 1)
					finished = datasetRollbackClock(t, pool)
					if err != nil || batch != (OrphanCleanupBatch{After: owner.UploadID, Attempted: 3 - index, Deleted: 3 - index}) || position != 3 {
						t.Fatal("receipt recovery lost pending exact versions", batch, position, err)
					}
					committed := rollbackRows(t, pool)
					assertDatasetOrphanReceiptRows(t, partial, decodeFencingRows(t, []byte(committed)), owner, versions[index:], 3-index, false, started, finished)
					for at, version := range versions {
						want := 1
						if at == index {
							want = 2
						}
						if calls[version] != want {
							t.Fatal("cleanup replayed a completed version or skipped uncertain absence", version, calls[version], want)
						}
					}
					if repeated, err := ReconcileDatasetOrphanCleanup(ctx, pool, objects, "", 1); err != nil || repeated != (OrphanCleanupBatch{}) || position != 3 || rollbackRows(t, pool) != committed {
						t.Fatal("completed receipt replay performed I/O or changed history", repeated, position, err)
					}
				})
			}
		}
	}
}
