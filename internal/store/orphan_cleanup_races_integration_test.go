//go:build integration

package store

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"github.com/google/uuid"
)

func TestOrphanCleanupRejectsStaleAndUnscopedPages(t *testing.T) {
	pool, request, sealed := orphanCleanupFixture(t, false)
	ctx := context.Background()
	if err := seedOrphanCleanup(ctx, pool, request.UploadID); err != nil {
		t.Fatal(err)
	}
	next := objectstore.VersionInventoryCursor{KeyMarker: sealed.ObjectKey, VersionIDMarker: "next"}
	if err := saveOrphanCleanupPage(ctx, pool, request.UploadID, sealed.ObjectKey, 0, objectstore.VersionInventoryCursor{}, objectstore.VersionInventoryPage{Next: next}); err != nil {
		t.Fatal(err)
	}
	stale := objectstore.VersionInventoryPage{Versions: []objectstore.ObjectVersion{{Key: sealed.ObjectKey, Version: "stale"}}}
	if err := saveOrphanCleanupPage(ctx, pool, request.UploadID, sealed.ObjectKey, 0, objectstore.VersionInventoryCursor{}, stale); err != nil {
		t.Fatal(err)
	}
	for _, page := range []objectstore.VersionInventoryPage{
		{Versions: []objectstore.ObjectVersion{{Key: sealed.ObjectKey + "-neighbor", Version: "foreign"}}},
		{Versions: []objectstore.ObjectVersion{{Key: sealed.ObjectKey, Version: "null"}}},
		{Versions: []objectstore.ObjectVersion{{Key: sealed.ObjectKey, Version: "bad\nversion"}}},
		{Versions: []objectstore.ObjectVersion{{Key: sealed.ObjectKey, Version: "duplicate"}, {Key: sealed.ObjectKey, Version: "duplicate"}}},
		{Versions: make([]objectstore.ObjectVersion, 17)},
		{Next: objectstore.VersionInventoryCursor{VersionIDMarker: "missing-key"}},
		{Next: objectstore.VersionInventoryCursor{KeyMarker: "foreign/key", VersionIDMarker: "next"}},
		{Next: next},
	} {
		if err := saveOrphanCleanupPage(ctx, pool, request.UploadID, sealed.ObjectKey, 1, next, page); !errors.Is(err, ErrInvalid) {
			t.Fatal("unscoped page accepted", page, err)
		}
	}
	var marker string
	var count int
	if err := pool.QueryRow(ctx, `SELECT version_id_marker,(SELECT count(*) FROM orphan_version_tombstones)
        FROM orphan_cleanup_scans WHERE upload_id=$1`, request.UploadID).Scan(&marker, &count); err != nil || marker != "next" || count != 0 {
		t.Fatal("rejected pages changed durable progress", marker, count, err)
	}
}

func TestOrphanCleanupSeedsKnownVersionsAndRotatesFailures(t *testing.T) {
	pool, id, request := artifactFixture(t)
	ctx := context.Background()
	for i := range 20 {
		r := request
		r.RequestID, r.Object.Version = uuid.NewString(), fmt.Sprintf("known-%02d", i)
		if _, err := FinalizeUpload(ctx, pool, id, r, func(context.Context, ArtifactObject) error { return errors.New("fixture verification failure") }); err == nil {
			t.Fatal("fixture unexpectedly verified")
		}
	}
	finishMultipartRetentionAttempt(t, pool, id, UploadRequest{Authority: request.Authority}, "OUTPUT_INVALID", "25 hours")
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs").Scan(&project); err != nil {
		t.Fatal(err)
	}
	if sealed, err := TombstoneOrphanUploads(ctx, pool, project, 1); err != nil || len(sealed) != 1 {
		t.Fatal(sealed, err)
	}
	seen := map[string]bool{}
	objects := orphanCleanupStorage{
		list: func(context.Context, string, objectstore.VersionInventoryCursor, int) (objectstore.VersionInventoryPage, error) {
			return objectstore.VersionInventoryPage{}, errors.New("private listing diagnostics")
		},
		delete: func(_ context.Context, key, version string) error {
			if key != request.Object.Key {
				t.Fatal("known target escaped key")
			}
			seen[version] = true
			return errors.New("private deletion diagnostics")
		},
	}
	for range 2 {
		batch, err := ReconcileOrphanCleanup(ctx, pool, objects, "", 1)
		if err != nil || batch.Scanned != 0 || batch.Attempted != 16 || batch.Failed != 17 {
			t.Fatal("outage lost bounded known-target retry", batch, err)
		}
	}
	if len(seen) != 20 {
		t.Fatal("failed early versions starved later targets", len(seen))
	}
	objects.delete = func(context.Context, string, string) error { return nil }
	for range 2 {
		if _, err := ReconcileOrphanCleanup(ctx, pool, objects, "", 1); err != nil {
			t.Fatal(err)
		}
	}
	var confirmed int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM orphan_version_tombstones WHERE deleted_at IS NOT NULL").Scan(&confirmed); err != nil || confirmed != 20 {
		t.Fatal("known versions required storage listing", confirmed, err)
	}
}

func TestOrphanCleanupSeedsStoredMultipartVersion(t *testing.T) {
	pool, id, r, upload := multipartRetentionFixture(t, true)
	ctx := context.Background()
	request := MultipartCompletionRequest{Authority: r.Authority, RequestID: uuid.NewString(), UploadID: upload.UploadID, Parts: []MultipartCompletionPart{{Number: 1, ETag: "first", SHA256: r.SHA256}, {Number: 2, ETag: "last", SHA256: r.SHA256}}}
	declareMultipartCompletionParts(t, pool, id, request)
	if result, err := CompleteMultipartUpload(ctx, pool, id, request, func(context.Context, UploadRecord, []MultipartCompletionPart) (string, error) {
		return "stored-unverified", nil
	}); err != nil || result.Version != "stored-unverified" {
		t.Fatal(result, err)
	}
	finishMultipartRetentionAttempt(t, pool, id, r, "OUTPUT_INVALID", "25 hours")
	if _, err := TombstoneOrphanUploads(ctx, pool, upload.ProjectID, 1); err != nil {
		t.Fatal(err)
	}
	objects := orphanCleanupStorage{
		list: func(context.Context, string, objectstore.VersionInventoryCursor, int) (objectstore.VersionInventoryPage, error) {
			return objectstore.VersionInventoryPage{}, errors.New("listing unavailable")
		},
		delete: func(_ context.Context, key, version string) error {
			if key != upload.ObjectKey || version != "stored-unverified" {
				t.Fatal("stored completion identity changed")
			}
			return nil
		},
	}
	if batch, err := ReconcileOrphanCleanup(ctx, pool, objects, "", 1); err != nil || batch.Scanned != 0 || batch.Deleted != 1 || batch.Failed != 1 {
		t.Fatal("stored multipart version was not seeded", batch, err)
	}
}

func TestOrphanCleanupConcurrentDeletionAcknowledgesOnce(t *testing.T) {
	pool, request, _ := orphanCleanupFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := TombstoneOrphanVersions(ctx, pool, request.UploadID, []string{"shared-pending"}); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	release := make(chan struct{})
	objects := orphanCleanupStorage{
		list: func(context.Context, string, objectstore.VersionInventoryCursor, int) (objectstore.VersionInventoryPage, error) {
			return objectstore.VersionInventoryPage{}, nil
		},
		delete: func(ctx context.Context, _ string, _ string) error {
			if calls.Add(1) == 3 {
				close(release)
			}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
	type outcome struct {
		batch OrphanCleanupBatch
		err   error
	}
	done := make(chan outcome, 3)
	for range 3 {
		go func() { batch, err := ReconcileOrphanCleanup(ctx, pool, objects, "", 1); done <- outcome{batch, err} }()
	}
	total := 0
	for range 3 {
		got := <-done
		if got.err != nil {
			t.Fatal(got)
		}
		total += got.batch.Deleted
	}
	if calls.Load() != 3 || total != 1 {
		t.Fatal("concurrent deletion acknowledgement duplicated", calls.Load(), total)
	}
}
