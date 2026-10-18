//go:build integration

package store

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"
)

func assertArtifactCleanupRows(t *testing.T, before string, actual fencingRollbackRows, refs []string, acknowledged int, started, finished time.Time) {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	for _, id := range refs[:acknowledged] {
		row := fencingIDRow(t, actual, "artifact_tombstones", "artifact_id", id)
		fencingTime(t, row["deleted_at"], started, finished)
		fencingIDRow(t, expected, "artifact_tombstones", "artifact_id", id)["deleted_at"] = row["deleted_at"]
	}
	assertUploadRowsEqual(t, expected, actual)
}

func TestArtifactCleanupRollsBackEachReceiptAndImplicitCommit(t *testing.T) {
	for _, deferred := range []bool{false, true} {
		for index := range 4 {
			t.Run(fmt.Sprintf("receipt-%d/deferred-%v", index, deferred), func(t *testing.T) {
				pool, project, refs := artifactRetentionRollbackFixture(t, "")
				ctx := context.Background()
				if sealed, err := TombstoneExpiredArtifacts(ctx, pool, project, 10); err != nil || len(sealed) != 4 {
					t.Fatal("cleanup sealed target fixture", len(sealed), err)
				}
				ageCleanupFixture(t, pool)
				refs = slices.Clone(refs)
				slices.Sort(refs)
				before := rollbackRows(t, pool)
				frozen := decodeFencingRows(t, []byte(before))
				boundary := uploadRollbackBoundary{name: "receipt", table: "artifact_tombstones", operation: "UPDATE", predicate: fmt.Sprintf("NEW.artifact_id='%s'::uuid", refs[index]), deferred: deferred}
				remove := installUploadRollbackFault(t, pool, boundary)
				calls := 0
				checkTarget := func(_ context.Context, key, version string) error {
					if calls >= len(refs) {
						t.Fatal("cleanup repeated a previously acknowledged target")
					}
					artifact := fencingIDRow(t, frozen, "artifacts", "id", refs[calls])
					upload := fencingIDRow(t, frozen, "artifact_uploads", "upload_id", artifact["upload_id"].(string))
					if key != upload["object_key"] || version != artifact["object_version"] {
						t.Fatal("cleanup changed frozen key/version or target order")
					}
					var deleted *time.Time
					if err := pool.QueryRow(ctx, "SELECT deleted_at FROM artifact_tombstones WHERE artifact_id=$1", refs[calls]).Scan(&deleted); err != nil || deleted != nil {
						t.Fatal("deletion receipt preceded confirmed absence callback", err)
					}
					calls++
					// This callback models confirmed absence; it does not delete bytes.
					// A later database fault cannot roll back the storage side effect.
					return nil
				}
				started := datasetRollbackClock(t, pool)
				batch, err := DeleteTombstonedArtifacts(ctx, pool, deletionFunc(checkTarget), "", 10)
				finished := datasetRollbackClock(t, pool)
				if batch != (ArtifactCleanupBatch{After: refs[index], Attempted: index + 1, Deleted: index}) || calls != index+1 {
					t.Fatal("failed acknowledgement lost exact partial progress", batch, calls)
				}
				pending := datasetRollbackPending(t, err, boundary)
				assertArtifactCleanupRows(t, before, pending, refs, index+1, started, finished)
				// Each acknowledgement is its own transaction. Earlier receipts stay
				// committed; only this failed receipt returns to the pending state.
				fencingIDRow(t, pending, "artifact_tombstones", "artifact_id", refs[index])["deleted_at"] = nil
				partial := rollbackRows(t, pool)
				assertUploadRowsEqual(t, pending, decodeFencingRows(t, []byte(partial)))
				remove()
				calls = index
				started = datasetRollbackClock(t, pool)
				batch, err = DeleteTombstonedArtifacts(ctx, pool, deletionFunc(checkTarget), "", 10)
				finished = datasetRollbackClock(t, pool)
				if err != nil || batch != (ArtifactCleanupBatch{Attempted: 4 - index, Deleted: 4 - index}) || calls != 4 {
					t.Fatal("cleanup did not replay the unacknowledged exact versions", batch, calls, err)
				}
				committed := rollbackRows(t, pool)
				assertArtifactCleanupRows(t, partial, decodeFencingRows(t, []byte(committed)), refs[index:], 4-index, started, finished)
				if repeated, err := DeleteTombstonedArtifacts(ctx, pool, deletionFunc(checkTarget), "", 10); err != nil || repeated != (ArtifactCleanupBatch{}) || calls != 4 || rollbackRows(t, pool) != committed {
					t.Fatal("cleanup repeated completed storage work or changed history", repeated, calls, err)
				}
			})
		}
	}
}
