//go:build integration

package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
)

func TestDatasetOrphanCleanupConcurrentPagesAndAcknowledgements(t *testing.T) {
	pool, dataset, sealed := datasetOrphanCleanupFixture(t)
	ageDatasetOrphanCleanupFixture(t, pool)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	started, release := make(chan struct{}, 2), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	objects := orphanCleanupStorage{
		list: func(ctx context.Context, key string, _ objectstore.VersionInventoryCursor, _ int) (objectstore.VersionInventoryPage, error) {
			started <- struct{}{}
			select {
			case <-release:
				return objectstore.VersionInventoryPage{Versions: []objectstore.ObjectVersion{{Key: key, Version: "overlapping"}}}, nil
			case <-ctx.Done():
				return objectstore.VersionInventoryPage{}, ctx.Err()
			}
		},
		delete: func(context.Context, string, string) error { return nil },
	}
	results, errs := make(chan OrphanCleanupBatch, 2), make(chan error, 2)
	for range 2 {
		go func() {
			batch, err := ReconcileDatasetOrphanCleanup(ctx, pool, objects, "", 1)
			results <- batch
			errs <- err
		}()
	}
	for range 2 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("concurrent dataset scans blocked on retained database ownership")
		}
	}
	once.Do(func() { close(release) })
	deleted := 0
	for range 2 {
		deleted += (<-results).Deleted
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if deleted != 1 {
		t.Fatal("concurrent acknowledgements counted deletion twice", deleted)
	}
	stale := objectstore.VersionInventoryPage{Versions: []objectstore.ObjectVersion{{Key: sealed.ObjectKey, Version: "stale-authority"}}}
	if err := saveDatasetOrphanPage(ctx, pool, sealed.UploadID, sealed.ObjectKey, 0, objectstore.VersionInventoryCursor{}, stale); err != nil {
		t.Fatal(err)
	}
	for _, page := range []objectstore.VersionInventoryPage{
		{Versions: []objectstore.ObjectVersion{{Key: sealed.ObjectKey + "-neighbor", Version: "foreign"}}},
		{Versions: []objectstore.ObjectVersion{{Key: sealed.ObjectKey, Version: "null"}}},
		{Versions: []objectstore.ObjectVersion{{Key: sealed.ObjectKey, Version: "duplicate"}, {Key: sealed.ObjectKey, Version: "duplicate"}}},
		{Next: objectstore.VersionInventoryCursor{VersionIDMarker: "orphan-marker"}},
	} {
		if err := saveDatasetOrphanPage(ctx, pool, sealed.UploadID, sealed.ObjectKey, 1, objectstore.VersionInventoryCursor{}, page); !errors.Is(err, ErrInvalid) {
			t.Fatal("malformed dataset inventory acquired authority", err)
		}
	}
	var revision int64
	var versions int
	if err := pool.QueryRow(ctx, `SELECT revision,(SELECT count(*) FROM dataset_orphan_version_tombstones WHERE upload_id=$1)
        FROM dataset_orphan_cleanup_scans WHERE upload_id=$1`, dataset.UploadID).Scan(&revision, &versions); err != nil || revision != 1 || versions != 1 {
		t.Fatal("stale/malformed page changed durable progress", revision, versions, err)
	}
}

func TestDatasetOrphanCleanupBoundedFailureRotationDuringInventoryOutage(t *testing.T) {
	pool, dataset, _ := datasetOrphanCleanupFixture(t)
	ageDatasetOrphanCleanupFixture(t, pool)
	ctx := context.Background()
	for i := range 17 {
		if _, err := pool.Exec(ctx, "INSERT INTO dataset_orphan_version_tombstones(upload_id,object_version) VALUES($1,$2)", dataset.UploadID, fmt.Sprintf("pending-%02d", i)); err != nil {
			t.Fatal(err)
		}
	}
	pass, lastSeen := 0, false
	objects := orphanCleanupStorage{
		list: func(context.Context, string, objectstore.VersionInventoryCursor, int) (objectstore.VersionInventoryPage, error) {
			return objectstore.VersionInventoryPage{}, errors.New("inventory unavailable")
		},
		delete: func(_ context.Context, _ string, version string) error {
			if version == "pending-16" {
				if pass == 0 {
					t.Fatal("dataset deletion exceeded per-key bound")
				}
				lastSeen = true
				return nil
			}
			return errors.New("locked version")
		},
	}
	batch, err := ReconcileDatasetOrphanCleanup(ctx, pool, objects, "", 1)
	if err != nil || batch.Scanned != 0 || batch.Attempted != 16 || batch.Deleted != 0 || batch.Failed != 17 {
		t.Fatal("dataset inventory outage blocked bounded pending deletion", batch, err)
	}
	pass++
	batch, err = ReconcileDatasetOrphanCleanup(ctx, pool, objects, "", 1)
	if err != nil || batch.Attempted != 16 || batch.Deleted != 1 || !lastSeen {
		t.Fatal("failed dataset versions starved later target", batch, err)
	}
}
