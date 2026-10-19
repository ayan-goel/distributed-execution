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

func assertMultipartReceiptRows(t *testing.T, before string, actual fencingRollbackRows, owner UploadRecord, backends []string, receipts int, lastFailed bool, started, finished time.Time) {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	for index, backend := range backends[:receipts] {
		matches := func(row map[string]any) bool {
			return row["upload_id"] == owner.UploadID && row["backend_upload_id"] == backend
		}
		row := fencingRow(t, actual, "multipart_cleanup_aborts", matches)
		prior := fencingRow(t, expected, "multipart_cleanup_aborts", matches)
		fencingTime(t, row["last_attempt_at"], started, finished)
		confirmed := prior["confirmed_at"]
		if !lastFailed || index < receipts-1 {
			fencingTime(t, row["confirmed_at"], started, finished)
			confirmed = row["confirmed_at"]
		}
		setFencingFields(prior, map[string]any{"last_attempt_at": row["last_attempt_at"], "confirmed_at": confirmed})
	}
	assertUploadRowsEqual(t, expected, actual)
}

func TestMultipartCleanupReceiptsRollBackEachWriteAndImplicitCommit(t *testing.T) {
	for _, storageFails := range []bool{false, true} {
		for _, deferred := range []bool{false, true} {
			for index := range 3 {
				t.Run(fmt.Sprintf("storage-fails-%v/deferred-%v/receipt-%d", storageFails, deferred, index), func(t *testing.T) {
					pool, owner, _ := multipartPageRollbackFixture(t)
					ctx := context.Background()
					page := objectstore.MultipartInventoryPage{Uploads: []objectstore.MultipartUpload{{Key: owner.ObjectKey, UploadID: "new-alpha"}, {Key: owner.ObjectKey, UploadID: "new-omega"}}}
					prior := rollbackRows(t, pool)
					seedStarted := datasetRollbackClock(t, pool)
					if err := saveMultipartCleanupPage(ctx, pool, owner.UploadID, owner.ObjectKey, 1, page); err != nil {
						t.Fatal(err)
					}
					assertMultipartPageRows(t, prior, decodeFencingRows(t, []byte(rollbackRows(t, pool))), owner, page, 2, seedStarted, datasetRollbackClock(t, pool))
					// Freeze only this fixture's listing schedule beyond the test budget,
					// isolating receipt writes without introducing unrelated page updates.
					if _, err := pool.Exec(ctx, "UPDATE multipart_cleanup_scans SET next_scan_at=clock_timestamp()+interval '1 day' WHERE upload_id=$1", owner.UploadID); err != nil {
						t.Fatal(err)
					}
					backends := []string{"new-alpha", "new-omega", "pending-old"}
					boundary := uploadRollbackBoundary{name: "receipt", table: "multipart_cleanup_aborts", operation: "UPDATE", predicate: fmt.Sprintf("NEW.upload_id='%s'::uuid AND NEW.backend_upload_id='%s'", owner.UploadID, backends[index]), deferred: deferred}
					remove := installUploadRollbackFault(t, pool, boundary)
					before := rollbackRows(t, pool)
					position, failCurrent := 0, storageFails
					calls := map[string]int{}
					objects := multipartCleanupStorage{
						list: func(context.Context, string, objectstore.MultipartInventoryCursor, int) (objectstore.MultipartInventoryPage, error) {
							t.Fatal("receipt-only fixture unexpectedly listed storage")
							return objectstore.MultipartInventoryPage{}, nil
						},
						abort: func(_ context.Context, upload objectstore.MultipartUpload) error {
							key, backend := upload.Key, upload.UploadID
							if position >= len(backends) || key != owner.ObjectKey || backend != backends[position] {
								t.Fatal("cleanup repeated acknowledged work or changed exact key/backend")
							}
							var confirmed *time.Time
							if err := pool.QueryRow(ctx, "SELECT confirmed_at FROM multipart_cleanup_aborts WHERE upload_id=$1 AND backend_upload_id=$2", owner.UploadID, backend).Scan(&confirmed); err != nil || confirmed != nil {
								t.Fatal("receipt preceded the exact-backend absence callback", err)
							}
							calls[backend]++
							position++
							if failCurrent && backend == backends[index] {
								return errors.New("fixture uncertain storage outcome")
							}
							// Success models confirmed absence. PostgreSQL receipt rollback
							// cannot undo an external abort, and no physical abort occurs here.
							return nil
						},
					}
					started := datasetRollbackClock(t, pool)
					batch, err := ReconcileMultipartCleanup(ctx, pool, objects, "", 1)
					finished := datasetRollbackClock(t, pool)
					failed := 0
					if storageFails {
						failed = 1
					}
					if batch != (MultipartCleanupBatch{After: owner.UploadID, Attempted: index + 1, Aborted: index, Failed: failed}) || position != index+1 {
						t.Fatal("failed receipt lost exact partial outcome/counters", batch, position)
					}
					pending := datasetRollbackPending(t, err, boundary)
					assertMultipartReceiptRows(t, before, pending, owner, backends, index+1, storageFails, started, finished)
					matches := func(row map[string]any) bool {
						return row["upload_id"] == owner.UploadID && row["backend_upload_id"] == backends[index]
					}
					// Each receipt commits separately; retain earlier acknowledgements
					// and restore only the failed receipt's original fields.
					original := fencingRow(t, decodeFencingRows(t, []byte(before)), "multipart_cleanup_aborts", matches)
					setFencingFields(fencingRow(t, pending, "multipart_cleanup_aborts", matches), map[string]any{"last_attempt_at": original["last_attempt_at"], "confirmed_at": original["confirmed_at"]})
					partial := rollbackRows(t, pool)
					assertUploadRowsEqual(t, pending, decodeFencingRows(t, []byte(partial)))
					remove()
					position, failCurrent = index, false
					started = datasetRollbackClock(t, pool)
					batch, err = ReconcileMultipartCleanup(ctx, pool, objects, "", 1)
					finished = datasetRollbackClock(t, pool)
					if err != nil || batch != (MultipartCleanupBatch{After: owner.UploadID, Attempted: 3 - index, Aborted: 3 - index}) || position != 3 {
						t.Fatal("receipt recovery lost pending exact backends", batch, position, err)
					}
					committed := rollbackRows(t, pool)
					assertMultipartReceiptRows(t, partial, decodeFencingRows(t, []byte(committed)), owner, backends[index:], 3-index, false, started, finished)
					for at, backend := range backends {
						want := 1
						if at == index {
							want = 2
						}
						if calls[backend] != want {
							t.Fatal("cleanup replayed a completed backend or skipped uncertain absence", backend, calls[backend], want)
						}
					}
					if repeated, err := ReconcileMultipartCleanup(ctx, pool, objects, "", 1); err != nil || repeated != (MultipartCleanupBatch{}) || position != 3 || rollbackRows(t, pool) != committed {
						t.Fatal("completed receipt replay performed I/O or changed history", repeated, position, err)
					}
				})
			}
		}
	}
}
