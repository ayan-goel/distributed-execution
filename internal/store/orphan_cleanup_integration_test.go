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

type orphanCleanupStorage struct {
	list   func(context.Context, string, objectstore.VersionInventoryCursor, int) (objectstore.VersionInventoryPage, error)
	delete func(context.Context, string, string) error
}

func (s orphanCleanupStorage) ListObjectVersionsForKey(ctx context.Context, key string, after objectstore.VersionInventoryCursor, limit int) (objectstore.VersionInventoryPage, error) {
	return s.list(ctx, key, after, limit)
}
func (s orphanCleanupStorage) DeleteVersion(ctx context.Context, key, version string) error {
	return s.delete(ctx, key, version)
}

func orphanCleanupFixture(t *testing.T, verified bool) (*pgxpool.Pool, FinalizeUploadRequest, OrphanUploadTombstone) {
	t.Helper()
	pool, id, request := artifactFixture(t)
	ctx := context.Background()
	if verified {
		if result, err := FinalizeUpload(ctx, pool, id, request, verifiedFixtureObject); err != nil || result.Artifact == nil {
			t.Fatal(result, err)
		}
	}
	finishMultipartRetentionAttempt(t, pool, id, UploadRequest{Authority: request.Authority}, "OUTPUT_INVALID", "25 hours")
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs").Scan(&project); err != nil {
		t.Fatal(err)
	}
	sealed, err := TombstoneOrphanUploads(ctx, pool, project, 1)
	if err != nil || len(sealed) != 1 {
		t.Fatal(sealed, err)
	}
	return pool, request, sealed[0]
}

func TestOrphanCleanupPersistsPagesRetriesAndRescans(t *testing.T) {
	pool, request, sealed := orphanCleanupFixture(t, true)
	ctx := context.Background()
	// A one-connection pool proves storage I/O releases its database connection:
	// the storage callback must read already committed candidates through it.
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
				t.Fatal("inventory scope/bounds changed")
			}
			if _, ok := ctx.Deadline(); !ok {
				t.Fatal("inventory lacks deadline")
			}
			pass++
			switch pass {
			case 1:
				if after != (objectstore.VersionInventoryCursor{}) {
					t.Fatal("first scan skipped versions")
				}
				return objectstore.VersionInventoryPage{Versions: []objectstore.ObjectVersion{{Key: key, Version: request.Object.Version}, {Key: key, Version: "orphan-a"}}, Next: next}, nil
			case 2:
				if after != next {
					t.Fatal("restart lost opaque continuation")
				}
				return objectstore.VersionInventoryPage{Versions: []objectstore.ObjectVersion{{Key: key, Version: "orphan-b"}}}, nil
			default:
				if after != (objectstore.VersionInventoryCursor{}) {
					t.Fatal("completed inventory did not reset")
				}
				return objectstore.VersionInventoryPage{Versions: []objectstore.ObjectVersion{{Key: key, Version: "late-orphan"}}}, nil
			}
		},
		delete: func(ctx context.Context, key, version string) error {
			if key != sealed.ObjectKey || version == request.Object.Version {
				t.Fatal("deletion escaped orphan scope")
			}
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) > artifactDeletionBudget {
				t.Fatal("unbounded deletion")
			}
			var count int
			if err := one.QueryRow(ctx, "SELECT count(*) FROM orphan_version_tombstones WHERE upload_id=$1 AND object_version=$2 AND deleted_at IS NULL", request.UploadID, version).Scan(&count); err != nil || count != 1 {
				t.Fatal("deletion preceded committed discovery or retained connection", count, err)
			}
			seen[version]++
			if fail && version == "orphan-a" {
				return errors.New("injected lost deletion reply")
			}
			return nil
		},
	}
	batch, err := ReconcileOrphanCleanup(ctx, one, objects, "", 1)
	if err != nil || batch.Scanned != 1 || batch.Attempted != 1 || batch.Deleted != 0 || batch.Failed != 1 {
		t.Fatal("initial uncertain deletion", batch, err)
	}
	fail = false
	batch, err = ReconcileOrphanCleanup(ctx, one, objects, "", 1)
	if err != nil || batch.Scanned != 1 || batch.Attempted != 2 || batch.Deleted != 2 || seen["orphan-a"] != 2 || seen["orphan-b"] != 1 {
		t.Fatal("durable retry/page replay", batch, err)
	}
	if batch, err := ReconcileOrphanCleanup(ctx, one, objects, "", 1); err != nil || batch.Scanned != 0 || batch.Attempted != 0 {
		t.Fatal("rescan interval ignored", batch, err)
	}
	if _, err := one.Exec(ctx, "UPDATE orphan_cleanup_scans SET next_scan_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	batch, err = ReconcileOrphanCleanup(ctx, one, objects, "", 1)
	if err != nil || batch.Scanned != 1 || batch.Deleted != 1 || seen["late-orphan"] != 1 {
		t.Fatal("late completed upload escaped rescan", batch, err)
	}
}

func TestOrphanCleanupCancellationPreservesPendingDeletion(t *testing.T) {
	pool, request, _ := orphanCleanupFixture(t, false)
	if _, err := TombstoneOrphanVersions(context.Background(), pool, request.UploadID, []string{"pending"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	objects := orphanCleanupStorage{
		list: func(context.Context, string, objectstore.VersionInventoryCursor, int) (objectstore.VersionInventoryPage, error) {
			return objectstore.VersionInventoryPage{}, nil
		},
		delete: func(context.Context, string, string) error { cancel(); return nil },
	}
	if batch, err := ReconcileOrphanCleanup(ctx, pool, objects, "", 1); !errors.Is(err, context.Canceled) || batch.Deleted != 0 {
		t.Fatal("cancelled acknowledgement lost pending state", batch, err)
	}
	objects.delete = func(context.Context, string, string) error { return nil }
	if batch, err := ReconcileOrphanCleanup(context.Background(), pool, objects, "", 1); err != nil || batch.Deleted != 1 {
		t.Fatal("fresh runner lost uncertain deletion", batch, err)
	}
}

func TestOrphanCleanupRejectsInvalidBatchesBeforeDatabase(t *testing.T) {
	objects := orphanCleanupStorage{}
	for _, test := range []struct {
		after string
		limit int
	}{{"bad", 1}, {"", 0}, {"", MaxRetentionBatch + 1}} {
		if _, err := ReconcileOrphanCleanup(context.Background(), nil, objects, test.after, test.limit); !errors.Is(err, ErrInvalid) {
			t.Fatal(err)
		}
	}
	if _, err := ReconcileOrphanCleanup(context.Background(), nil, nil, "", 1); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}
