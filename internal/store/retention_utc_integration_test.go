//go:build integration

package store

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"
)

func TestRetentionClocksUseUTC(t *testing.T) {
	t.Run("orphan-upload-and-versions", func(t *testing.T) {
		pool, worker, request, upload := multipartRetentionFixture(t, false)
		finishMultipartRetentionAttempt(t, pool, worker, request, "OUTPUT_INVALID", "25 hours")
		local := nonUTCFixturePool(t, pool)
		ctx := context.Background()
		targets, err := TombstoneOrphanUploads(ctx, local, upload.ProjectID, 10)
		if err != nil || len(targets) != 1 || targets[0].UploadID != upload.UploadID || targets[0].ObjectKey != upload.ObjectKey {
			t.Fatal("orphan upload UTC fixture", targets, err)
		}
		var inactive, expires, created time.Time
		if err := pool.QueryRow(ctx, "SELECT inactive_at,expires_at,created_at FROM orphan_upload_tombstones WHERE upload_id=$1", upload.UploadID).Scan(&inactive, &expires, &created); err != nil {
			t.Fatal(err)
		}
		assertUTCInstant(t, "orphan.inactiveAt", targets[0].InactiveAt, inactive)
		assertUTCInstant(t, "orphan.expiresAt", targets[0].ExpiresAt, expires)
		assertUTCInstant(t, "orphan.createdAt", targets[0].CreatedAt, created)
		versions, err := TombstoneOrphanVersions(ctx, local, upload.UploadID, []string{"version-a", "version-b"})
		if err != nil || len(versions) != 2 {
			t.Fatal("orphan versions UTC fixture", versions, err)
		}
		for index, target := range versions {
			if target.UploadID != upload.UploadID || target.ObjectKey != upload.ObjectKey || target.Version != []string{"version-a", "version-b"}[index] {
				t.Fatal("orphan version identity changed")
			}
			if err := pool.QueryRow(ctx, "SELECT created_at FROM orphan_version_tombstones WHERE upload_id=$1 AND object_version=$2", target.UploadID, target.Version).Scan(&created); err != nil {
				t.Fatal(err)
			}
			assertUTCInstant(t, "orphan.version.createdAt", target.CreatedAt, created)
		}
		before := rollbackRows(t, pool)
		if repeated, err := TombstoneOrphanUploads(ctx, local, upload.ProjectID, 10); err != nil || len(repeated) != 0 {
			t.Fatal("orphan upload repeated", repeated, err)
		}
		if repeated, err := TombstoneOrphanVersions(ctx, local, upload.UploadID, []string{"version-b", "version-a"}); err != nil || len(repeated) != 0 || rollbackRows(t, pool) != before {
			t.Fatal("orphan versions repeated or changed frozen rows", repeated, err)
		}
	})
	for _, bound := range []bool{false, true} {
		t.Run(fmt.Sprintf("multipart-bound-%v", bound), func(t *testing.T) {
			pool, worker, request, upload := multipartRetentionFixture(t, bound)
			finishMultipartRetentionAttempt(t, pool, worker, request, "OUTPUT_INVALID", "25 hours")
			local := nonUTCFixturePool(t, pool)
			ctx := context.Background()
			targets, err := TombstoneAbandonedMultipartUploads(ctx, local, upload.ProjectID, 10)
			if err != nil || len(targets) != 1 || targets[0].UploadID != upload.UploadID || targets[0].ObjectKey != upload.ObjectKey {
				t.Fatal("multipart UTC fixture", targets, err)
			}
			var inactive, expires, created time.Time
			if err := pool.QueryRow(ctx, "SELECT inactive_at,expires_at,created_at FROM multipart_cleanup_tombstones WHERE upload_id=$1", upload.UploadID).Scan(&inactive, &expires, &created); err != nil {
				t.Fatal(err)
			}
			assertUTCInstant(t, "multipart.inactiveAt", targets[0].InactiveAt, inactive)
			assertUTCInstant(t, "multipart.expiresAt", targets[0].ExpiresAt, expires)
			assertUTCInstant(t, "multipart.createdAt", targets[0].CreatedAt, created)
			before := rollbackRows(t, pool)
			if repeated, err := TombstoneAbandonedMultipartUploads(ctx, local, upload.ProjectID, 10); err != nil || len(repeated) != 0 || rollbackRows(t, pool) != before {
				t.Fatal("multipart sealing changed frozen rows", repeated, err)
			}
		})
	}
	t.Run("dataset-upload", func(t *testing.T) {
		pool, principal, dataset, _, _ := datasetRemovalFixture(t)
		ageDatasetUploadFixture(t, pool)
		local := nonUTCFixturePool(t, pool)
		ctx := context.Background()
		targets, err := TombstoneDatasetOrphanUploads(ctx, local, principal.ProjectID, 10)
		if err != nil || len(targets) != 1 || targets[0].UploadID != dataset.UploadID || targets[0].ProtectedVersion != dataset.Object.Version {
			t.Fatal("dataset upload UTC fixture", targets, err)
		}
		var inactive, expires, created, cleanup time.Time
		if err := pool.QueryRow(ctx, "SELECT inactive_at,expires_at,created_at,cleanup_after FROM dataset_orphan_upload_tombstones WHERE upload_id=$1", dataset.UploadID).Scan(&inactive, &expires, &created, &cleanup); err != nil {
			t.Fatal(err)
		}
		assertUTCInstant(t, "dataset.upload.inactiveAt", targets[0].InactiveAt, inactive)
		assertUTCInstant(t, "dataset.upload.expiresAt", targets[0].ExpiresAt, expires)
		assertUTCInstant(t, "dataset.upload.createdAt", targets[0].CreatedAt, created)
		assertUTCInstant(t, "dataset.upload.cleanupAfter", targets[0].CleanupAfter, cleanup)
		before := rollbackRows(t, pool)
		if repeated, err := TombstoneDatasetOrphanUploads(ctx, local, principal.ProjectID, 10); err != nil || len(repeated) != 0 || rollbackRows(t, pool) != before {
			t.Fatal("dataset sealing changed frozen rows", repeated, err)
		}
	})
	t.Run("metadata-create-and-replay", func(t *testing.T) {
		pool, _, _ := readyAcquisitionWorker(t)
		job := queueAcquisitionJob(t, pool, nil)
		ctx := context.Background()
		if _, err := RequestCancellation(ctx, pool, job.ProjectID, job.ID); err != nil {
			t.Fatal(err)
		}
		ageMetadataJobs(t, pool, []string{job.ID}, "91 days")
		local := nonUTCFixturePool(t, pool)
		seal, err := SealJobMetadataExpiry(ctx, local, job.ProjectID, job.ID)
		if err != nil || seal.ScopeID != job.ID || seal.ScopeKind != "JOB" {
			t.Fatal("metadata UTC fixture", seal, err)
		}
		var expires, created time.Time
		if err := pool.QueryRow(ctx, "SELECT expires_at,created_at FROM metadata_retention_tombstones WHERE scope_id=$1 AND scope_kind='JOB'", job.ID).Scan(&expires, &created); err != nil {
			t.Fatal(err)
		}
		assertUTCInstant(t, "metadata.expiresAt", seal.ExpiresAt, expires)
		assertUTCInstant(t, "metadata.createdAt", seal.CreatedAt, created)
		before := rollbackRows(t, pool)
		for range 2 {
			replay, err := SealJobMetadataExpiry(ctx, local, job.ProjectID, job.ID)
			if err != nil || !reflect.DeepEqual(replay, seal) || rollbackRows(t, pool) != before {
				t.Fatal("metadata UTC replay changed frozen decision", replay, err)
			}
			assertUTCInstant(t, "metadata.replay.expiresAt", replay.ExpiresAt, expires)
			assertUTCInstant(t, "metadata.replay.createdAt", replay.CreatedAt, created)
		}
	})
}
