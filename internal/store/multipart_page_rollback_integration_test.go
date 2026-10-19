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
	"github.com/jackc/pgx/v5/pgxpool"
)

func multipartPageRollbackFixture(t *testing.T) (*pgxpool.Pool, UploadRecord, objectstore.MultipartInventoryCursor) {
	t.Helper()
	pool, worker, request, owner := multipartRetentionFixture(t, true)
	ctx := context.Background()
	finishMultipartRetentionAttempt(t, pool, worker, request, "OUTPUT_INVALID", "25 hours")
	if sealed, err := TombstoneAbandonedMultipartUploads(ctx, pool, owner.ProjectID, 1); err != nil || len(sealed) != 1 {
		t.Fatal("multipart page seal fixture", sealed, err)
	}
	if err := seedMultipartCleanup(ctx, pool, owner.UploadID, "bound-backend"); err != nil {
		t.Fatal(err)
	}
	after := objectstore.MultipartInventoryCursor{KeyMarker: owner.ObjectKey, UploadIDMarker: "old+/marker="}
	if err := saveMultipartCleanupPage(ctx, pool, owner.UploadID, owner.ObjectKey, 0, objectstore.MultipartInventoryPage{Uploads: []objectstore.MultipartUpload{{Key: owner.ObjectKey, UploadID: "pending-old"}}, Next: after}); err != nil {
		t.Fatal(err)
	}
	var batch MultipartCleanupBatch
	objects := multipartCleanupStorage{abort: func(_ context.Context, upload objectstore.MultipartUpload) error {
		if upload.Key != owner.ObjectKey || upload.UploadID != "bound-backend" && upload.UploadID != "pending-old" {
			t.Fatal("prior abort fixture changed exact scope")
		}
		if upload.UploadID == "pending-old" {
			return errors.New("fixture uncertain prior abort")
		}
		return nil
	}}
	started := datasetRollbackClock(t, pool)
	if err := abortPendingMultipart(ctx, pool, objects, owner.UploadID, owner.ObjectKey, &batch); err != nil || batch != (MultipartCleanupBatch{Attempted: 2, Aborted: 1, Failed: 1}) {
		t.Fatal("prior confirmed/pending metadata fixture", batch, err)
	}
	finished := datasetRollbackClock(t, pool)
	rows := decodeFencingRows(t, []byte(rollbackRows(t, pool)))
	for _, backend := range []string{"bound-backend", "pending-old"} {
		row := fencingRow(t, rows, "multipart_cleanup_aborts", func(row map[string]any) bool {
			return row["upload_id"] == owner.UploadID && row["backend_upload_id"] == backend
		})
		if fencingInt(t, row["revision"]) != 1 || row["last_attempt_at"] == nil || (row["confirmed_at"] != nil) != (backend == "bound-backend") {
			t.Fatal("fixture lost independently observed prior revision/confirmation/history")
		}
		fencingTime(t, row["last_attempt_at"], started, finished)
		if backend == "bound-backend" {
			fencingTime(t, row["confirmed_at"], started, finished)
		}
	}
	return pool, owner, after
}

func assertMultipartPageRows(t *testing.T, before string, actual fencingRollbackRows, owner UploadRecord, page objectstore.MultipartInventoryPage, writes int, started, finished time.Time) {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	row := fencingIDRow(t, actual, "multipart_cleanup_scans", "upload_id", owner.UploadID)
	lower, upper := started, finished
	if page.Next == (objectstore.MultipartInventoryCursor{}) {
		lower, upper = lower.Add(60*time.Second), upper.Add(60*time.Second)
	}
	fencingTime(t, row["next_scan_at"], lower, upper)
	prior := fencingIDRow(t, expected, "multipart_cleanup_scans", "upload_id", owner.UploadID)
	setFencingFields(prior, map[string]any{"key_marker": page.Next.KeyMarker, "upload_id_marker": page.Next.UploadIDMarker, "revision": json.Number(fmt.Sprint(fencingInt(t, prior["revision"]) + 1)), "next_scan_at": row["next_scan_at"]})
	for _, upload := range page.Uploads[:writes] {
		var previous map[string]any
		for _, candidate := range expected["multipart_cleanup_aborts"] {
			if candidate["upload_id"] == owner.UploadID && candidate["backend_upload_id"] == upload.UploadID {
				previous = candidate
				break
			}
		}
		if previous != nil {
			setFencingFields(previous, map[string]any{"revision": json.Number(fmt.Sprint(fencingInt(t, previous["revision"]) + 1)), "confirmed_at": nil})
		} else {
			expected["multipart_cleanup_aborts"] = append(expected["multipart_cleanup_aborts"], map[string]any{"upload_id": owner.UploadID, "backend_upload_id": upload.UploadID, "revision": json.Number("1"), "last_attempt_at": nil, "confirmed_at": nil})
		}
	}
	assertUploadRowsEqual(t, expected, actual)
}

func TestMultipartCleanupPageRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for _, complete := range []bool{false, true} {
		for index, name := range []string{"cursor", "new-alpha", "bound-backend", "new-omega", "pending-old", "commit"} {
			t.Run(fmt.Sprintf("complete-%v/%s", complete, name), func(t *testing.T) {
				pool, owner, after := multipartPageRollbackFixture(t)
				ctx := context.Background()
				page := objectstore.MultipartInventoryPage{}
				for _, backend := range []string{"new-alpha", "bound-backend", "new-omega", "pending-old"} {
					page.Uploads = append(page.Uploads, objectstore.MultipartUpload{Key: owner.ObjectKey, UploadID: backend})
				}
				if !complete {
					page.Next = objectstore.MultipartInventoryCursor{KeyMarker: owner.ObjectKey, UploadIDMarker: "next+/marker="}
				}
				boundary := uploadRollbackBoundary{name: name, table: "multipart_cleanup_scans", operation: "UPDATE", predicate: fmt.Sprintf("NEW.upload_id='%s'::uuid", owner.UploadID), deferred: index == 5}
				if index > 0 && index < 5 {
					boundary.table, boundary.operation = "multipart_cleanup_aborts", "INSERT"
					if name == "bound-backend" || name == "pending-old" {
						boundary.operation = "UPDATE"
					}
					boundary.predicate += fmt.Sprintf(" AND NEW.backend_upload_id='%s'", name)
				}
				remove := installUploadRollbackFault(t, pool, boundary)
				before := rollbackRows(t, pool)
				lists, aborts, allowAbort := 0, 0, false
				var started time.Time
				var stop context.CancelFunc
				objects := multipartCleanupStorage{
					list: func(_ context.Context, key string, cursor objectstore.MultipartInventoryCursor, limit int) (objectstore.MultipartInventoryPage, error) {
						if key != owner.ObjectKey || cursor != after || limit != objectstore.MaxMultipartInventoryPage {
							t.Fatal("listing changed exact key/opaque cursor/bounds")
						}
						lists++
						return page, nil
					},
					abort: func(ctx context.Context, upload objectstore.MultipartUpload) error {
						if !allowAbort || upload.Key != owner.ObjectKey || upload.UploadID != "new-alpha" {
							t.Fatal("abort escaped page boundary or changed pending identity")
						}
						aborts++
						assertMultipartPageRows(t, before, decodeFencingRows(t, []byte(rollbackRows(t, pool))), owner, page, 4, started, datasetRollbackClock(t, pool))
						// Stop before saving an abort receipt, isolating committed page
						// recovery without claiming a confirmed physical storage outcome.
						stop()
						return ctx.Err()
					},
				}
				started = datasetRollbackClock(t, pool)
				batch, err := ReconcileMultipartCleanup(ctx, pool, objects, "", 1)
				finished := datasetRollbackClock(t, pool)
				if batch != (MultipartCleanupBatch{After: owner.UploadID}) || lists != 1 || aborts != 0 {
					t.Fatal("failed page exposed committed progress/abort", batch, lists, aborts)
				}
				pending := datasetRollbackPending(t, err, boundary)
				assertMultipartPageRows(t, before, pending, owner, page, min(index, 4), started, finished)
				if rollbackRows(t, pool) != before {
					t.Fatal("failed page changed prior confirmation, revisions, receipts or cursor")
				}
				remove()
				allowAbort = true
				recovery, cancel := context.WithCancel(ctx)
				defer cancel()
				stop = cancel
				started = datasetRollbackClock(t, pool)
				batch, err = ReconcileMultipartCleanup(recovery, pool, objects, "", 1)
				finished = datasetRollbackClock(t, pool)
				if !errors.Is(err, context.Canceled) || batch != (MultipartCleanupBatch{After: owner.UploadID, Scanned: 1, Attempted: 1, Failed: 1}) || lists != 2 || aborts != 1 {
					t.Fatal("page recovery missed deliberately cancelled abort", batch, lists, aborts, err)
				}
				committed := rollbackRows(t, pool)
				assertMultipartPageRows(t, before, decodeFencingRows(t, []byte(committed)), owner, page, 4, started, finished)
				stale := page
				stale.Uploads = []objectstore.MultipartUpload{{Key: owner.ObjectKey, UploadID: "stale-unseen"}}
				for _, replay := range []objectstore.MultipartInventoryPage{page, stale} {
					if err := saveMultipartCleanupPage(ctx, pool, owner.UploadID, owner.ObjectKey, 1, replay); err != nil || rollbackRows(t, pool) != committed {
						t.Fatal("stale page reopened abort authority, changed revisions or introduced targets", err)
					}
				}
			})
		}
	}
}
