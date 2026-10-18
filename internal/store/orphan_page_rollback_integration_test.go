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

func assertOrphanPageRows(t *testing.T, before string, actual fencingRollbackRows, owner OrphanUploadTombstone, next objectstore.VersionInventoryCursor, versions bool, started, finished time.Time) {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	row := fencingIDRow(t, actual, "orphan_cleanup_scans", "upload_id", owner.UploadID)
	if next == (objectstore.VersionInventoryCursor{}) {
		started, finished = started.Add(60*time.Second), finished.Add(60*time.Second)
	}
	fencingTime(t, row["next_scan_at"], started, finished)
	prior := fencingIDRow(t, expected, "orphan_cleanup_scans", "upload_id", owner.UploadID)
	setFencingFields(prior, map[string]any{"key_marker": next.KeyMarker, "version_id_marker": next.VersionIDMarker, "revision": json.Number(fmt.Sprint(fencingInt(t, prior["revision"]) + 1)), "next_scan_at": row["next_scan_at"]})
	body, err := json.Marshal(expected)
	if err != nil {
		t.Fatal(err)
	}
	var added []string
	if versions {
		added = []string{"page-alpha", "page-omega"}
	}
	// Only the rescan clock moves into the future. New version creation clocks
	// must still lie inside the actual database request window.
	if next == (objectstore.VersionInventoryCursor{}) {
		started, finished = started.Add(-60*time.Second), finished.Add(-60*time.Second)
	}
	assertOrphanVersionRows(t, string(body), actual, owner, added, started, finished)
}

func TestOrphanCleanupPageRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for _, complete := range []bool{false, true} {
		for index, name := range []string{"cursor", "page-alpha", "page-omega", "commit"} {
			t.Run(fmt.Sprintf("complete-%v/%s", complete, name), func(t *testing.T) {
				pool, owner := orphanSeedRollbackFixture(t)
				ctx := context.Background()
				if err := seedOrphanCleanup(ctx, pool, owner.UploadID); err != nil {
					t.Fatal(err)
				}
				after := objectstore.VersionInventoryCursor{KeyMarker: owner.ObjectKey, VersionIDMarker: "old+/marker="}
				if err := saveOrphanCleanupPage(ctx, pool, owner.UploadID, owner.ObjectKey, 0, objectstore.VersionInventoryCursor{}, objectstore.VersionInventoryPage{Next: after}); err != nil {
					t.Fatal("prior cursor fixture", err)
				}
				page := objectstore.VersionInventoryPage{Versions: []objectstore.ObjectVersion{{Key: owner.ObjectKey, Version: "page-omega"}, {Key: owner.ObjectKey, Version: owner.ProtectedVersion}, {Key: owner.ObjectKey, Version: "alpha"}, {Key: owner.ObjectKey, Version: "retained"}, {Key: owner.ObjectKey, Version: "page-alpha"}}}
				if !complete {
					page.Next = objectstore.VersionInventoryCursor{KeyMarker: owner.ObjectKey, VersionIDMarker: "next+/marker="}
				}
				boundary := uploadRollbackBoundary{name: name, table: "orphan_cleanup_scans", operation: "UPDATE", predicate: fmt.Sprintf("NEW.upload_id='%s'::uuid", owner.UploadID), deferred: index == 3}
				if index == 1 || index == 2 {
					boundary.table, boundary.operation, boundary.predicate = "orphan_version_tombstones", "INSERT", fmt.Sprintf("NEW.upload_id='%s'::uuid AND NEW.object_version='%s'", owner.UploadID, name)
				}
				remove := installUploadRollbackFault(t, pool, boundary)
				before := rollbackRows(t, pool)
				lists, deletes, allowDelete := 0, 0, false
				var started time.Time
				var stop context.CancelFunc
				objects := orphanCleanupStorage{
					list: func(_ context.Context, key string, cursor objectstore.VersionInventoryCursor, limit int) (objectstore.VersionInventoryPage, error) {
						if key != owner.ObjectKey || cursor != after || limit != objectstore.MaxVersionInventoryPage {
							t.Fatal("listing lost exact key or prior opaque cursor")
						}
						lists++
						return page, nil
					},
					delete: func(ctx context.Context, key, version string) error {
						if !allowDelete || key != owner.ObjectKey || version != "alpha" {
							t.Fatal("deletion escaped page commit or immutable pending scope")
						}
						deletes++
						assertOrphanPageRows(t, before, decodeFencingRows(t, []byte(rollbackRows(t, pool))), owner, page.Next, true, started, datasetRollbackClock(t, pool))
						// Cancel before any receipt can be saved. This observes committed
						// page recovery without claiming a successful storage deletion.
						stop()
						return ctx.Err()
					},
				}
				started = datasetRollbackClock(t, pool)
				batch, err := ReconcileOrphanCleanup(ctx, pool, objects, "", 1)
				finished := datasetRollbackClock(t, pool)
				if batch != (OrphanCleanupBatch{After: owner.UploadID}) || lists != 1 || deletes != 0 {
					t.Fatal("failed page exposed committed progress or deletion", batch, lists, deletes)
				}
				pending := datasetRollbackPending(t, err, boundary)
				assertOrphanPageRows(t, before, pending, owner, page.Next, index > 0, started, finished)
				if rollbackRows(t, pool) != before {
					t.Fatal("failed inventory page advanced its cursor or changed prior targets")
				}
				remove()
				allowDelete = true
				recovery, cancel := context.WithCancel(ctx)
				defer cancel()
				stop = cancel
				started = datasetRollbackClock(t, pool)
				batch, err = ReconcileOrphanCleanup(recovery, pool, objects, "", 1)
				finished = datasetRollbackClock(t, pool)
				if !errors.Is(err, context.Canceled) || batch != (OrphanCleanupBatch{After: owner.UploadID, Scanned: 1, Attempted: 1, Failed: 1}) || lists != 2 || deletes != 1 {
					t.Fatal("page recovery did not reach deliberately cancelled deletion", batch, lists, deletes, err)
				}
				committed := rollbackRows(t, pool)
				assertOrphanPageRows(t, before, decodeFencingRows(t, []byte(committed)), owner, page.Next, true, started, finished)
				stale := page
				// An unseen stale version detects insertion after a lost revision race;
				// replaying existing versions alone could pass through conflict skips.
				stale.Versions = []objectstore.ObjectVersion{{Key: owner.ObjectKey, Version: "stale-unseen"}}
				for _, replay := range []objectstore.VersionInventoryPage{page, stale} {
					if err := saveOrphanCleanupPage(ctx, pool, owner.UploadID, owner.ObjectKey, 1, after, replay); err != nil || rollbackRows(t, pool) != committed {
						t.Fatal("stale page replay rewound progress or changed receipts", err)
					}
				}
			})
		}
	}
}
