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

func cleanupMetric(t *testing.T, pool *pgxpool.Pool, kind string, pending, due int64) {
	t.Helper()
	s, err := ReadPlatformSnapshot(context.Background(), pool)
	if err != nil || s.StorageCleanup[kind] != pending || s.CleanupInventory[kind] != due {
		t.Fatal("cleanup snapshot mismatch", kind, pending, due, s, err)
	}
}

func TestCleanupMetricsTrackArtifactGraceFailureAndAcknowledgement(t *testing.T) {
	pool, _ := cleanupFixture(t)
	ctx := context.Background()
	cleanupMetric(t, pool, "artifact_versions", 1, 0)
	if _, err := pool.Exec(ctx, "UPDATE projects SET enabled=false"); err != nil {
		t.Fatal(err)
	}
	ageCleanupFixture(t, pool)
	if batch, err := DeleteTombstonedArtifacts(ctx, pool, deletionFunc(func(context.Context, string, string) error {
		return errors.New("uncertain storage outcome")
	}), "", 10); err != nil || batch.Failed != 1 {
		t.Fatal(batch, err)
	}
	cleanupMetric(t, pool, "artifact_versions", 1, 0)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "UPDATE artifact_tombstones SET deleted_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	s, err := ReadPlatformSnapshot(short, pool)
	if err != nil || s.StorageCleanup["artifact_versions"] != 1 {
		t.Fatal("snapshot blocked on acknowledgement or read uncommitted state", s, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if batch, err := DeleteTombstonedArtifacts(ctx, pool, deletionFunc(func(context.Context, string, string) error { return nil }), "", 10); err != nil || batch.Deleted != 1 {
		t.Fatal(batch, err)
	}
	cleanupMetric(t, pool, "artifact_versions", 0, 0)
}

func TestCleanupMetricsTrackRemovedDatasetWithoutCountingRegisteredData(t *testing.T) {
	pool, p, dataset, _, _ := datasetRemovalFixture(t)
	ctx := context.Background()
	cleanupMetric(t, pool, "dataset_versions", 0, 0)
	if _, err := RequestDatasetRemoval(ctx, pool, p, dataset.ID); err != nil {
		t.Fatal(err)
	}
	cleanupMetric(t, pool, "dataset_versions", 1, 0)
	ageDatasetRemovalFixture(t, pool)
	if batch, err := DeleteRemovedDatasets(ctx, pool, deletionFunc(func(context.Context, string, string) error { return nil }), "", 10); err != nil || batch.Deleted != 1 {
		t.Fatal(batch, err)
	}
	cleanupMetric(t, pool, "dataset_versions", 0, 0)
}

func TestCleanupMetricsSeparateMultipartInventoryFromDiscoveredAborts(t *testing.T) {
	pool, id, request, upload := multipartRetentionFixture(t, true)
	ctx := context.Background()
	cleanupMetric(t, pool, "multipart", 0, 0)
	finishMultipartRetentionAttempt(t, pool, id, request, "OUTPUT_INVALID", "25 hours")
	if _, err := TombstoneAbandonedMultipartUploads(ctx, pool, upload.ProjectID, 1); err != nil {
		t.Fatal(err)
	}
	cleanupMetric(t, pool, "multipart", 0, 1)
	objects := multipartCleanupStorage{
		list: func(context.Context, string, objectstore.MultipartInventoryCursor, int) (objectstore.MultipartInventoryPage, error) {
			return objectstore.MultipartInventoryPage{}, nil
		},
		abort: func(context.Context, objectstore.MultipartUpload) error { return errors.New("lost abort reply") },
	}
	if b, err := ReconcileMultipartCleanup(ctx, pool, objects, "", 1); err != nil || b.Failed != 1 {
		t.Fatal(b, err)
	}
	cleanupMetric(t, pool, "multipart", 0, 0)
	cleanupMetric(t, pool, "multipart_aborts", 1, 0)
	// A new invocation resumes durable abort work even while inventory is deferred.
	objects.abort = func(context.Context, objectstore.MultipartUpload) error { return nil }
	if b, err := ReconcileMultipartCleanup(ctx, pool, objects, "", 1); err != nil || b.Aborted != 1 || b.Scanned != 0 {
		t.Fatal(b, err)
	}
	cleanupMetric(t, pool, "multipart_aborts", 0, 0)
	if _, err := pool.Exec(ctx, "UPDATE multipart_cleanup_scans SET next_scan_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	cleanupMetric(t, pool, "multipart", 0, 1)
}

func TestCleanupMetricsTrackOrphanDiscoveryAndProtectedVersions(t *testing.T) {
	for _, dataset := range []bool{false, true} {
		t.Run(map[bool]string{false: "artifact", true: "dataset"}[dataset], func(t *testing.T) {
			var pool *pgxpool.Pool
			var protected, inventory, versions, scans string
			if dataset {
				var record DatasetRecord
				pool, record, _ = datasetOrphanCleanupFixture(t)
				protected = record.Object.Version
				inventory, versions, scans = "dataset_orphans", "dataset_orphan_versions", "dataset_orphan_cleanup_scans"
				cleanupMetric(t, pool, inventory, 0, 0)
				ageDatasetOrphanCleanupFixture(t, pool)
			} else {
				var request FinalizeUploadRequest
				pool, request, _ = orphanCleanupFixture(t, true)
				protected = request.Object.Version
				inventory, versions, scans = "artifact_orphans", "artifact_orphan_versions", "orphan_cleanup_scans"
			}
			cleanupMetric(t, pool, inventory, 0, 1)
			fail := true
			objects := orphanCleanupStorage{
				list: func(_ context.Context, key string, _ objectstore.VersionInventoryCursor, _ int) (objectstore.VersionInventoryPage, error) {
					return objectstore.VersionInventoryPage{Versions: []objectstore.ObjectVersion{{Key: key, Version: protected}, {Key: key, Version: "extra-version"}}}, nil
				},
				delete: func(_ context.Context, _, version string) error {
					if version == protected {
						t.Fatal("protected version became a cleanup target")
					}
					if fail {
						return errors.New("lost deletion reply")
					}
					return nil
				},
			}
			reconcile := ReconcileOrphanCleanup
			if dataset {
				reconcile = ReconcileDatasetOrphanCleanup
			}
			ctx := context.Background()
			if b, err := reconcile(ctx, pool, objects, "", 1); err != nil || b.Failed != 1 || b.Attempted != 1 {
				t.Fatal(b, err)
			}
			cleanupMetric(t, pool, versions, 1, 0)
			cleanupMetric(t, pool, inventory, 0, 0)
			if err := Migrate(ctx, pool); err != nil {
				t.Fatal(err)
			}
			cleanupMetric(t, pool, versions, 1, 0)
			fail = false
			if b, err := reconcile(ctx, pool, objects, "", 1); err != nil || b.Deleted != 1 || b.Scanned != 0 {
				t.Fatal(b, err)
			}
			cleanupMetric(t, pool, versions, 0, 0)
			if _, err := pool.Exec(ctx, "UPDATE "+scans+" SET next_scan_at=clock_timestamp()-interval '1 second'"); err != nil {
				t.Fatal(err)
			}
			cleanupMetric(t, pool, inventory, 0, 1)
		})
	}
}

func TestCleanupMetricsCountUnfinishedMetadataScopes(t *testing.T) {
	pool, _, completion, project := metadataCompactionFixture(t, 250)
	ctx := context.Background()
	queueAcquisitionJob(t, pool, nil)
	read := func(want int64) {
		t.Helper()
		s, err := ReadPlatformSnapshot(ctx, pool)
		if err != nil || s.MetadataCompactionsPending != want {
			t.Fatal("metadata compaction scope count", s, err)
		}
	}
	read(1)
	for range 10 {
		b, err := CompactJobMetadata(ctx, pool, project, completion.Authority.JobID)
		if err != nil {
			t.Fatal(err)
		}
		if b.ScopeDone {
			read(0)
			return
		}
		read(1)
	}
	t.Fatal("compaction did not finish")
}
