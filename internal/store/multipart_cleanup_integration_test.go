//go:build integration

package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
)

type multipartCleanupStorage struct {
	list  func(context.Context, string, objectstore.MultipartInventoryCursor, int) (objectstore.MultipartInventoryPage, error)
	abort func(context.Context, objectstore.MultipartUpload) error
}

func (s multipartCleanupStorage) ListMultipartUploadsForKey(ctx context.Context, key string, cursor objectstore.MultipartInventoryCursor, limit int) (objectstore.MultipartInventoryPage, error) {
	return s.list(ctx, key, cursor, limit)
}
func (s multipartCleanupStorage) AbortMultipart(ctx context.Context, upload objectstore.MultipartUpload) error {
	return s.abort(ctx, upload)
}

func TestMultipartCleanupPersistsDiscoveryRetriesAndRescans(t *testing.T) {
	pool, id, request, upload := multipartRetentionFixture(t, true)
	ctx := context.Background()
	finishMultipartRetentionAttempt(t, pool, id, request, "OUTPUT_INVALID", "25 hours")
	if created, err := TombstoneAbandonedMultipartUploads(ctx, pool, upload.ProjectID, 1); err != nil || len(created) != 1 {
		t.Fatal(created, err)
	}
	next := objectstore.MultipartInventoryCursor{UploadIDMarker: "opaque-position"}
	pass, failed := 0, true
	seen := map[string]int{}
	objects := multipartCleanupStorage{
		list: func(ctx context.Context, key string, after objectstore.MultipartInventoryCursor, limit int) (objectstore.MultipartInventoryPage, error) {
			if key != upload.ObjectKey || limit != objectstore.MaxMultipartInventoryPage {
				t.Fatal("inventory changed scope or bounds")
			}
			if _, ok := ctx.Deadline(); !ok {
				t.Fatal("inventory lacks deadline")
			}
			pass++
			switch pass {
			case 1:
				if after != (objectstore.MultipartInventoryCursor{}) {
					t.Fatal("first scan has a cursor")
				}
				return objectstore.MultipartInventoryPage{Uploads: []objectstore.MultipartUpload{{Key: key, UploadID: "unknown-init"}}, Next: next}, nil
			case 2:
				if after != next {
					t.Fatal("restart lost durable backend position")
				}
				return objectstore.MultipartInventoryPage{}, nil
			default:
				if after != (objectstore.MultipartInventoryCursor{}) {
					t.Fatal("completed inventory did not reset")
				}
				return objectstore.MultipartInventoryPage{Uploads: []objectstore.MultipartUpload{{Key: key, UploadID: "late-init"}}}, nil
			}
		},
		abort: func(ctx context.Context, u objectstore.MultipartUpload) error {
			if u.Key != upload.ObjectKey {
				t.Fatal("abort crossed declaration scope")
			}
			if _, ok := ctx.Deadline(); !ok {
				t.Fatal("abort lacks deadline")
			}
			seen[u.UploadID]++
			var saved int
			if err := pool.QueryRow(ctx, "SELECT count(*) FROM multipart_cleanup_aborts WHERE upload_id=$1 AND backend_upload_id=$2 AND confirmed_at IS NULL", upload.UploadID, u.UploadID).Scan(&saved); err != nil || saved != 1 {
				t.Fatal("storage ran before durable discovery", saved, err)
			}
			if failed && u.UploadID == "unknown-init" {
				return errors.New("injected lost abort acknowledgement")
			}
			return nil
		},
	}
	batch, err := ReconcileMultipartCleanup(ctx, pool, objects, "", 1)
	if err != nil || batch.Scanned != 1 || batch.Attempted != 2 || batch.Aborted != 1 || batch.Failed != 1 {
		t.Fatal("initial discovery lost a pending identity", batch, err)
	}
	failed = false
	// A fresh invocation has no in-memory continuation. Its durable scan and
	// pending abort records must still recover independently.
	batch, err = ReconcileMultipartCleanup(ctx, pool, objects, "", 1)
	if err != nil || batch.Scanned != 1 || batch.Aborted != 1 || seen["bound-backend"] != 1 || seen["unknown-init"] != 2 {
		t.Fatal("restart failed to resume discovery and uncertain abort", batch, err)
	}
	if batch, err := ReconcileMultipartCleanup(ctx, pool, objects, "", 1); err != nil || batch.Scanned != 0 || batch.Attempted != 0 {
		t.Fatal("completed inventory ignored rescan delay", batch, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE multipart_cleanup_scans SET next_scan_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	batch, err = ReconcileMultipartCleanup(ctx, pool, objects, "", 1)
	if err != nil || batch.Scanned != 1 || batch.Aborted != 1 || seen["late-init"] != 1 {
		t.Fatal("late initialization escaped repeated discovery", batch, err)
	}
}

func TestMultipartCleanupRejectsInvalidInputBeforeDatabase(t *testing.T) {
	objects := multipartCleanupStorage{}
	for _, test := range []struct {
		after string
		limit int
	}{{"bad", 1}, {"", 0}, {"", MaxRetentionBatch + 1}} {
		if _, err := ReconcileMultipartCleanup(context.Background(), nil, objects, test.after, test.limit); !errors.Is(err, ErrInvalid) {
			t.Fatal(err)
		}
	}
	if _, err := ReconcileMultipartCleanup(context.Background(), nil, nil, "", 1); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}

func TestMultipartCleanupCancellationLeavesAbortReplayable(t *testing.T) {
	pool, id, request, upload := multipartRetentionFixture(t, true)
	finishMultipartRetentionAttempt(t, pool, id, request, "OUTPUT_INVALID", "25 hours")
	if _, err := TombstoneAbandonedMultipartUploads(context.Background(), pool, upload.ProjectID, 1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	objects := multipartCleanupStorage{
		list: func(context.Context, string, objectstore.MultipartInventoryCursor, int) (objectstore.MultipartInventoryPage, error) {
			return objectstore.MultipartInventoryPage{}, nil
		},
		abort: func(context.Context, objectstore.MultipartUpload) error { cancel(); return nil },
	}
	if batch, err := ReconcileMultipartCleanup(ctx, pool, objects, "", 1); err == nil || batch.Aborted != 0 {
		t.Fatal(batch, err)
	}
	objects.abort = func(context.Context, objectstore.MultipartUpload) error { return nil }
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	if batch, err := ReconcileMultipartCleanup(ctx, pool, objects, "", 1); err != nil || batch.Aborted != 1 {
		t.Fatal(batch, err)
	}
}
