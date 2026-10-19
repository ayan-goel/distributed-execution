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

func assertMultipartSeedRows(t *testing.T, before string, actual fencingRollbackRows, owner UploadRecord, abort bool, started, finished time.Time) {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	row := fencingIDRow(t, actual, "multipart_cleanup_scans", "upload_id", owner.UploadID)
	fencingTime(t, row["next_scan_at"], started, finished)
	expected["multipart_cleanup_scans"] = append(expected["multipart_cleanup_scans"], map[string]any{"upload_id": owner.UploadID, "key_marker": "", "upload_id_marker": "", "revision": json.Number("0"), "next_scan_at": row["next_scan_at"]})
	if abort {
		binding := fencingIDRow(t, expected, "artifact_multipart_uploads", "upload_id", owner.UploadID)
		expected["multipart_cleanup_aborts"] = append(expected["multipart_cleanup_aborts"], map[string]any{"upload_id": owner.UploadID, "backend_upload_id": binding["backend_upload_id"], "revision": json.Number("1"), "last_attempt_at": nil, "confirmed_at": nil})
	}
	assertUploadRowsEqual(t, expected, actual)
}

func TestMultipartCleanupSeedRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for _, bound := range []bool{false, true} {
		names := []string{"scan", "commit"}
		if bound {
			names = []string{"scan", "abort", "commit"}
		}
		for _, name := range names {
			t.Run(fmt.Sprintf("bound-%v/%s", bound, name), func(t *testing.T) {
				pool, worker, request, owner := multipartRetentionFixture(t, bound)
				ctx := context.Background()
				finishMultipartRetentionAttempt(t, pool, worker, request, "OUTPUT_INVALID", "25 hours")
				if sealed, err := TombstoneAbandonedMultipartUploads(ctx, pool, owner.ProjectID, 1); err != nil || len(sealed) != 1 || sealed[0].UploadID != owner.UploadID {
					t.Fatal("multipart seed owner fixture", sealed, err)
				}
				boundary := uploadRollbackBoundary{name: name, table: "multipart_cleanup_scans", operation: "INSERT", predicate: fmt.Sprintf("NEW.upload_id='%s'::uuid", owner.UploadID), deferred: name == "commit"}
				if name == "abort" {
					boundary.table = "multipart_cleanup_aborts"
				}
				remove := installUploadRollbackFault(t, pool, boundary)
				before := rollbackRows(t, pool)
				binding := fencingIDRow(t, decodeFencingRows(t, []byte(before)), "artifact_multipart_uploads", "upload_id", owner.UploadID)
				if bound && binding["backend_upload_id"] != "bound-backend" || !bound && binding["backend_upload_id"] != nil {
					t.Fatal("fixture did not establish exact bound/null backend")
				}
				calls, allowList := 0, false
				var started time.Time
				var stop context.CancelFunc
				var exactAtList string
				objects := multipartCleanupStorage{
					list: func(ctx context.Context, key string, cursor objectstore.MultipartInventoryCursor, limit int) (objectstore.MultipartInventoryPage, error) {
						if !allowList || key != owner.ObjectKey || cursor != (objectstore.MultipartInventoryCursor{}) || limit != objectstore.MaxMultipartInventoryPage {
							t.Fatal("listing escaped seed boundary or changed exact scope")
						}
						calls++
						if exactAtList != "" {
							if rollbackRows(t, pool) != exactAtList {
								t.Fatal("reseed reopened acknowledged abort authority or changed its history")
							}
						} else {
							assertMultipartSeedRows(t, before, decodeFencingRows(t, []byte(rollbackRows(t, pool))), owner, bound, started, datasetRollbackClock(t, pool))
						}
						// Cancel the following stage after observing committed seed rows;
						// this does not model or acknowledge a physical backend abort.
						stop()
						return objectstore.MultipartInventoryPage{}, ctx.Err()
					},
					abort: func(context.Context, objectstore.MultipartUpload) error {
						t.Fatal("cancelled listing reached abort")
						return nil
					},
				}
				started = datasetRollbackClock(t, pool)
				batch, err := ReconcileMultipartCleanup(ctx, pool, objects, "", 1)
				finished := datasetRollbackClock(t, pool)
				if batch != (MultipartCleanupBatch{After: owner.UploadID}) || calls != 0 {
					t.Fatal("failed seed exposed cleanup progress", batch, calls)
				}
				pending := datasetRollbackPending(t, err, boundary)
				assertMultipartSeedRows(t, before, pending, owner, bound && name != "scan", started, finished)
				if rollbackRows(t, pool) != before {
					t.Fatal("failed seed changed seal, binding or abort authority")
				}
				remove()
				allowList = true
				recovery, cancel := context.WithCancel(ctx)
				defer cancel()
				stop = cancel
				started = datasetRollbackClock(t, pool)
				batch, err = ReconcileMultipartCleanup(recovery, pool, objects, "", 1)
				finished = datasetRollbackClock(t, pool)
				if !errors.Is(err, context.Canceled) || batch != (MultipartCleanupBatch{After: owner.UploadID, Failed: 1}) || calls != 1 {
					t.Fatal("seed recovery missed intentionally cancelled listing", batch, calls, err)
				}
				committed := rollbackRows(t, pool)
				assertMultipartSeedRows(t, before, decodeFencingRows(t, []byte(committed)), owner, bound, started, finished)
				replay, cancelAgain := context.WithCancel(ctx)
				defer cancelAgain()
				stop = cancelAgain
				if repeated, err := ReconcileMultipartCleanup(replay, pool, objects, "", 1); !errors.Is(err, context.Canceled) || repeated != batch || calls != 2 || rollbackRows(t, pool) != committed {
					t.Fatal("reseed changed abort revision, identity or scan clocks", repeated, calls, err)
				}
				if bound {
					// Model only a durable confirmation receipt, without invoking storage.
					// Reseeding must preserve it even while the next listing is due.
					if _, err := pool.Exec(ctx, "UPDATE multipart_cleanup_aborts SET last_attempt_at=clock_timestamp(),confirmed_at=clock_timestamp() WHERE upload_id=$1 AND backend_upload_id='bound-backend'", owner.UploadID); err != nil {
						t.Fatal(err)
					}
					exactAtList = rollbackRows(t, pool)
					ackReplay, cancelAck := context.WithCancel(ctx)
					defer cancelAck()
					stop = cancelAck
					if repeated, err := ReconcileMultipartCleanup(ackReplay, pool, objects, "", 1); !errors.Is(err, context.Canceled) || repeated != batch || calls != 3 || rollbackRows(t, pool) != exactAtList {
						t.Fatal("reseed changed acknowledged abort revision, confirmation or clocks", repeated, calls, err)
					}
				}
			})
		}
	}
}
