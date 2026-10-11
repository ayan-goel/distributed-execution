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

func TestMultipartCleanupRediscoveryDuringAbortStaysPending(t *testing.T) {
	pool, id, request, upload := multipartRetentionFixture(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	finishMultipartRetentionAttempt(t, pool, id, request, "OUTPUT_INVALID", "25 hours")
	if _, err := TombstoneAbandonedMultipartUploads(ctx, pool, upload.ProjectID, 1); err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	objects := multipartCleanupStorage{
		list: func(context.Context, string, objectstore.MultipartInventoryCursor, int) (objectstore.MultipartInventoryPage, error) {
			return objectstore.MultipartInventoryPage{}, nil
		},
		abort: func(ctx context.Context, _ objectstore.MultipartUpload) error {
			close(started)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
	type outcome struct {
		batch MultipartCleanupBatch
		err   error
	}
	done := make(chan outcome, 1)
	go func() {
		batch, err := ReconcileMultipartCleanup(ctx, pool, objects, "", 1)
		done <- outcome{batch, err}
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Discovery after the abort began is newer evidence than that request's
	// revision. It must survive even when the older abort reports success.
	page := objectstore.MultipartInventoryPage{Uploads: []objectstore.MultipartUpload{{Key: upload.ObjectKey, UploadID: upload.BackendUploadID}}}
	if err := saveMultipartCleanupPage(ctx, pool, upload.UploadID, upload.ObjectKey, 1, page); err != nil {
		close(release)
		t.Fatal(err)
	}
	close(release)
	result := <-done
	if result.err != nil || result.batch.Aborted != 0 {
		t.Fatal("stale abort acknowledged rediscovery", result)
	}
	var pending bool
	if err := pool.QueryRow(ctx, "SELECT confirmed_at IS NULL FROM multipart_cleanup_aborts WHERE upload_id=$1", upload.UploadID).Scan(&pending); err != nil || !pending {
		t.Fatal(pending, err)
	}
	objects.abort = func(context.Context, objectstore.MultipartUpload) error { return nil }
	if batch, err := ReconcileMultipartCleanup(ctx, pool, objects, "", 1); err != nil || batch.Aborted != 1 {
		t.Fatal("rediscovered revision was lost", batch, err)
	}
}

func TestMultipartCleanupRejectsStalePageAndForeignIdentity(t *testing.T) {
	pool, id, request, upload := multipartRetentionFixture(t, false)
	ctx := context.Background()
	finishMultipartRetentionAttempt(t, pool, id, request, "OUTPUT_INVALID", "25 hours")
	if _, err := TombstoneAbandonedMultipartUploads(ctx, pool, upload.ProjectID, 1); err != nil {
		t.Fatal(err)
	}
	if err := seedMultipartCleanup(ctx, pool, upload.UploadID, ""); err != nil {
		t.Fatal(err)
	}
	next := objectstore.MultipartInventoryCursor{UploadIDMarker: "next-page"}
	if err := saveMultipartCleanupPage(ctx, pool, upload.UploadID, upload.ObjectKey, 0, objectstore.MultipartInventoryPage{Next: next}); err != nil {
		t.Fatal(err)
	}
	stale := objectstore.MultipartInventoryPage{Uploads: []objectstore.MultipartUpload{{Key: upload.ObjectKey, UploadID: "stale"}}}
	if err := saveMultipartCleanupPage(ctx, pool, upload.UploadID, upload.ObjectKey, 0, stale); err != nil {
		t.Fatal(err)
	}
	foreign := objectstore.MultipartInventoryPage{Uploads: []objectstore.MultipartUpload{{Key: upload.ObjectKey + "-neighbor", UploadID: "foreign"}}}
	if err := saveMultipartCleanupPage(ctx, pool, upload.UploadID, upload.ObjectKey, 1, foreign); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	var marker string
	var count int
	if err := pool.QueryRow(ctx, `SELECT upload_id_marker,(SELECT count(*) FROM multipart_cleanup_aborts)
        FROM multipart_cleanup_scans WHERE upload_id=$1`, upload.UploadID).Scan(&marker, &count); err != nil || marker != next.UploadIDMarker || count != 0 {
		t.Fatal("stale or foreign page modified progress", marker, count, err)
	}
}

func TestMultipartCleanupBoundFailureDoesNotStarvePendingInventory(t *testing.T) {
	pool, id, request, upload := multipartRetentionFixture(t, true)
	ctx := context.Background()
	finishMultipartRetentionAttempt(t, pool, id, request, "OUTPUT_INVALID", "25 hours")
	if _, err := TombstoneAbandonedMultipartUploads(ctx, pool, upload.ProjectID, 1); err != nil {
		t.Fatal(err)
	}
	if err := seedMultipartCleanup(ctx, pool, upload.UploadID, upload.BackendUploadID); err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		if _, err := pool.Exec(ctx, "INSERT INTO multipart_cleanup_aborts(upload_id,backend_upload_id) VALUES($1,$2)", upload.UploadID, fmt.Sprintf("upload-%02d", i)); err != nil {
			t.Fatal(err)
		}
	}
	seen := map[string]int{}
	objects := multipartCleanupStorage{
		list: func(context.Context, string, objectstore.MultipartInventoryCursor, int) (objectstore.MultipartInventoryPage, error) {
			return objectstore.MultipartInventoryPage{}, errors.New("private backend diagnostics")
		},
		abort: func(_ context.Context, u objectstore.MultipartUpload) error {
			seen[u.UploadID]++
			return errors.New("private abort diagnostics")
		},
	}
	for range 2 {
		batch, err := ReconcileMultipartCleanup(ctx, pool, objects, "", 1)
		if err != nil || batch.Scanned != 0 || batch.Attempted != 16 || batch.Failed != 17 {
			t.Fatal("backend failure lost bounded retry", batch, err)
		}
	}
	if len(seen) != 21 {
		t.Fatal("failed early identities starved later pending uploads", len(seen))
	}
}
