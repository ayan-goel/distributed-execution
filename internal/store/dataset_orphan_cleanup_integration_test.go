//go:build integration

package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"github.com/jackc/pgx/v5/pgxpool"
)

func datasetOrphanCleanupFixture(t *testing.T) (*pgxpool.Pool, DatasetRecord, DatasetOrphanUploadTombstone) {
	t.Helper()
	pool, p, dataset, _, _ := datasetRemovalFixture(t)
	ageDatasetUploadFixture(t, pool)
	sealed, err := TombstoneDatasetOrphanUploads(context.Background(), pool, p.ProjectID, 1)
	if err != nil || len(sealed) != 1 {
		t.Fatal(sealed, err)
	}
	return pool, dataset, sealed[0]
}

func ageDatasetOrphanCleanupFixture(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	// Advance only this disposable seal's clocks while preserving their
	// two-minute relationship. Production identity protection is restored.
	if _, err := pool.Exec(context.Background(), `ALTER TABLE dataset_orphan_upload_tombstones DISABLE TRIGGER protect_dataset_orphan_tombstone;
        UPDATE dataset_orphan_upload_tombstones SET created_at=clock_timestamp()-interval '3 minutes',cleanup_after=clock_timestamp()-interval '1 minute';
        ALTER TABLE dataset_orphan_upload_tombstones ENABLE TRIGGER protect_dataset_orphan_tombstone`); err != nil {
		t.Fatal(err)
	}
}

func TestDatasetOrphanCleanupPersistsPagesRetriesAndRescans(t *testing.T) {
	pool, dataset, sealed := datasetOrphanCleanupFixture(t)
	ctx := context.Background()
	cfg := pool.Config()
	cfg.MaxConns = 1
	one, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer one.Close()
	next := objectstore.VersionInventoryCursor{KeyMarker: sealed.ObjectKey, VersionIDMarker: "opaque+/position="}
	pass, fail := 0, true
	seen := map[string]int{}
	objects := orphanCleanupStorage{
		list: func(ctx context.Context, key string, after objectstore.VersionInventoryCursor, limit int) (objectstore.VersionInventoryPage, error) {
			if key != sealed.ObjectKey || limit != objectstore.MaxVersionInventoryPage {
				t.Fatal("dataset inventory scope/bounds changed")
			}
			if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > artifactDeletionBudget {
				t.Fatal("unbounded dataset inventory")
			}
			pass++
			switch pass {
			case 1:
				if after != (objectstore.VersionInventoryCursor{}) {
					t.Fatal("first dataset scan skipped versions")
				}
				return objectstore.VersionInventoryPage{Versions: []objectstore.ObjectVersion{{Key: key, Version: dataset.Object.Version}, {Key: key, Version: "orphan-a"}}, Next: next}, nil
			case 2:
				if after != next {
					t.Fatal("dataset restart lost continuation")
				}
				return objectstore.VersionInventoryPage{Versions: []objectstore.ObjectVersion{{Key: key, Version: "orphan-b"}}}, nil
			default:
				if after != (objectstore.VersionInventoryCursor{}) {
					t.Fatal("completed dataset inventory did not reset")
				}
				return objectstore.VersionInventoryPage{Versions: []objectstore.ObjectVersion{{Key: key, Version: "late-orphan"}}}, nil
			}
		},
		delete: func(ctx context.Context, key, version string) error {
			if key != sealed.ObjectKey || version == dataset.Object.Version {
				t.Fatal("dataset deletion escaped frozen authority")
			}
			if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > artifactDeletionBudget {
				t.Fatal("unbounded dataset deletion")
			}
			var pending int
			if err := one.QueryRow(ctx, `SELECT count(*) FROM dataset_orphan_version_tombstones
                WHERE upload_id=$1 AND object_version=$2 AND deleted_at IS NULL`, dataset.UploadID, version).Scan(&pending); err != nil || pending != 1 {
				t.Fatal("deletion preceded committed discovery or retained connection", pending, err)
			}
			seen[version]++
			if fail && version == "orphan-a" {
				return errors.New("injected lost reply")
			}
			return nil
		},
	}
	if batch, err := ReconcileDatasetOrphanCleanup(ctx, one, objects, "", 1); err != nil || batch.Scanned != 0 || batch.Attempted != 0 || pass != 0 {
		t.Fatal("dataset cleanup bypassed post-seal grace", batch, err)
	}
	ageDatasetOrphanCleanupFixture(t, pool)
	batch, err := ReconcileDatasetOrphanCleanup(ctx, one, objects, "", 1)
	if err != nil || batch.Scanned != 1 || batch.Attempted != 1 || batch.Failed != 1 || batch.Deleted != 0 {
		t.Fatal("initial uncertain dataset deletion", batch, err)
	}
	fail = false
	batch, err = ReconcileDatasetOrphanCleanup(ctx, one, objects, "", 1)
	if err != nil || batch.Scanned != 1 || batch.Deleted != 2 || seen["orphan-a"] != 2 || seen["orphan-b"] != 1 {
		t.Fatal("dataset page/retry did not survive restart", batch, err)
	}
	if batch, err := ReconcileDatasetOrphanCleanup(ctx, one, objects, "", 1); err != nil || batch.Scanned != 0 || batch.Attempted != 0 {
		t.Fatal("dataset rescan interval ignored", batch, err)
	}
	if _, err := one.Exec(ctx, "UPDATE dataset_orphan_cleanup_scans SET next_scan_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	batch, err = ReconcileDatasetOrphanCleanup(ctx, one, objects, "", 1)
	if err != nil || batch.Scanned != 1 || batch.Deleted != 1 || seen["late-orphan"] != 1 {
		t.Fatal("late dataset version escaped rescan", batch, err)
	}
}

func TestDatasetOrphanCleanupCancellationAndArgumentBounds(t *testing.T) {
	pool, _, _ := datasetOrphanCleanupFixture(t)
	ageDatasetOrphanCleanupFixture(t, pool)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	objects := orphanCleanupStorage{
		list: func(_ context.Context, key string, _ objectstore.VersionInventoryCursor, _ int) (objectstore.VersionInventoryPage, error) {
			return objectstore.VersionInventoryPage{Versions: []objectstore.ObjectVersion{{Key: key, Version: "uncertain"}}}, nil
		},
		delete: func(context.Context, string, string) error { cancel(); return nil },
	}
	if batch, err := ReconcileDatasetOrphanCleanup(ctx, pool, objects, "", 1); !errors.Is(err, context.Canceled) || batch.Deleted != 0 {
		t.Fatal("cancelled dataset acknowledgement lost pending work", batch, err)
	}
	objects.delete = func(context.Context, string, string) error { return nil }
	if batch, err := ReconcileDatasetOrphanCleanup(context.Background(), pool, objects, "", 1); err != nil || batch.Deleted != 1 {
		t.Fatal("fresh dataset executor forgot uncertain deletion", batch, err)
	}
	for _, invalid := range []struct {
		after string
		limit int
	}{{"bad", 1}, {"", 0}, {"", MaxRetentionBatch + 1}} {
		if _, err := ReconcileDatasetOrphanCleanup(context.Background(), nil, objects, invalid.after, invalid.limit); !errors.Is(err, ErrInvalid) {
			t.Fatal("invalid dataset cleanup reached database", err)
		}
	}
	if _, err := ReconcileDatasetOrphanCleanup(context.Background(), nil, nil, "", 1); !errors.Is(err, ErrInvalid) {
		t.Fatal("missing dataset cleaner accepted")
	}
}
