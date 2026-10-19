//go:build integration

package store

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func datasetCleanupRollbackFixture(t *testing.T) (*pgxpool.Pool, []DatasetRecord) {
	t.Helper()
	pool, p, first, upload, registration := datasetRemovalFixture(t)
	registration.Version = "second-version"
	second := addDatasetCleanupFixture(t, pool, upload, registration, "second")
	addDatasetCleanupFixture(t, pool, upload, registration, "retained")
	registration.Version = "prior-version"
	prior := addDatasetCleanupFixture(t, pool, upload, registration, "prior")
	ctx := context.Background()
	if _, err := RequestDatasetRemoval(ctx, pool, p, prior.ID); err != nil {
		t.Fatal(err)
	}
	ageDatasetRemovalFixture(t, pool)
	started := datasetRollbackClock(t, pool)
	calls := 0
	if batch, err := DeleteRemovedDatasets(ctx, pool, deletionFunc(func(_ context.Context, key, version string) error {
		if key != prior.Object.Key || version != prior.Object.Version {
			t.Fatal("prior confirmed fixture changed exact version")
		}
		calls++
		return nil
	}), "", 10); err != nil || batch != (DatasetCleanupBatch{Attempted: 1, Deleted: 1}) || calls != 1 {
		t.Fatal("prior confirmed receipt fixture", batch, calls, err)
	}
	rows := decodeFencingRows(t, []byte(rollbackRows(t, pool)))
	fencingTime(t, fencingIDRow(t, rows, "dataset_tombstones", "dataset_id", prior.ID)["deleted_at"], started, datasetRollbackClock(t, pool))
	for _, d := range []DatasetRecord{first, second} {
		if _, err := RequestDatasetRemoval(ctx, pool, p, d.ID); err != nil {
			t.Fatal(err)
		}
	}
	ageDatasetRemovalFixture(t, pool)
	return pool, []DatasetRecord{first, second}
}

func assertDatasetCleanupRows(t *testing.T, before string, actual fencingRollbackRows, refs []string, acknowledged int, started, finished time.Time) {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	for _, id := range refs[:acknowledged] {
		row := fencingIDRow(t, actual, "dataset_tombstones", "dataset_id", id)
		fencingTime(t, row["deleted_at"], started, finished)
		fencingIDRow(t, expected, "dataset_tombstones", "dataset_id", id)["deleted_at"] = row["deleted_at"]
	}
	assertUploadRowsEqual(t, expected, actual)
}

func TestDatasetCleanupRollsBackEachReceiptAndImplicitCommit(t *testing.T) {
	for _, deferred := range []bool{false, true} {
		for index := range 2 {
			t.Run(fmt.Sprintf("receipt-%d/deferred-%v", index, deferred), func(t *testing.T) {
				pool, targets := datasetCleanupRollbackFixture(t)
				refs := []string{targets[0].ID, targets[1].ID}
				ctx := context.Background()
				slices.Sort(refs)
				before := rollbackRows(t, pool)
				boundary := uploadRollbackBoundary{name: "receipt", table: "dataset_tombstones", operation: "UPDATE", predicate: fmt.Sprintf("NEW.dataset_id='%s'::uuid", refs[index]), deferred: deferred}
				remove := installUploadRollbackFault(t, pool, boundary)
				calls := 0
				checkTarget := func(_ context.Context, key, version string) error {
					if calls >= len(refs) {
						t.Fatal("cleanup repeated a previously acknowledged target")
					}
					var target DatasetRecord
					for _, d := range targets {
						if d.ID == refs[calls] {
							target = d
						}
					}
					if key != target.Object.Key || version != target.Object.Version {
						t.Fatal("cleanup changed frozen key/version or target order")
					}
					var deleted *time.Time
					if err := pool.QueryRow(ctx, "SELECT deleted_at FROM dataset_tombstones WHERE dataset_id=$1", refs[calls]).Scan(&deleted); err != nil || deleted != nil {
						t.Fatal("deletion receipt preceded confirmed absence callback", err)
					}
					calls++
					// This callback models confirmed absence; it does not delete bytes.
					// A later database fault cannot roll back the storage side effect.
					return nil
				}
				started := datasetRollbackClock(t, pool)
				batch, err := DeleteRemovedDatasets(ctx, pool, deletionFunc(checkTarget), "", 10)
				finished := datasetRollbackClock(t, pool)
				if batch != (DatasetCleanupBatch{After: refs[index], Attempted: index + 1, Deleted: index}) || calls != index+1 {
					t.Fatal("failed acknowledgement lost exact partial progress", batch, calls)
				}
				pending := datasetRollbackPending(t, err, boundary)
				assertDatasetCleanupRows(t, before, pending, refs, index+1, started, finished)
				// Each acknowledgement is its own transaction. Earlier receipts stay
				// committed; only this failed receipt returns to the pending state.
				fencingIDRow(t, pending, "dataset_tombstones", "dataset_id", refs[index])["deleted_at"] = nil
				partial := rollbackRows(t, pool)
				assertUploadRowsEqual(t, pending, decodeFencingRows(t, []byte(partial)))
				remove()
				calls = index
				started = datasetRollbackClock(t, pool)
				batch, err = DeleteRemovedDatasets(ctx, pool, deletionFunc(checkTarget), "", 10)
				finished = datasetRollbackClock(t, pool)
				if err != nil || batch != (DatasetCleanupBatch{Attempted: 2 - index, Deleted: 2 - index}) || calls != 2 {
					t.Fatal("cleanup did not replay the unacknowledged exact versions", batch, calls, err)
				}
				committed := rollbackRows(t, pool)
				assertDatasetCleanupRows(t, partial, decodeFencingRows(t, []byte(committed)), refs[index:], 2-index, started, finished)
				if repeated, err := DeleteRemovedDatasets(ctx, pool, deletionFunc(checkTarget), "", 10); err != nil || repeated != (DatasetCleanupBatch{}) || calls != 2 || rollbackRows(t, pool) != committed {
					t.Fatal("cleanup repeated completed storage work or changed history", repeated, calls, err)
				}
			})
		}
	}
}
