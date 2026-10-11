//go:build integration

package main

import (
	"context"
	"os"
	"testing"

	"dispatch.local/dispatch/internal/objectstore"
)

func TestRealServerMetadataRetentionWaitsForArtifactDeletionAndPreservesDataset(t *testing.T) {
	objects := publicationStorage(t, "metadata-retention", nil)
	configureServerTestDatabase(t)
	ctx := context.Background()
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	artifact, object := seedServerRetentionArtifact(t, pool, objects)
	_, dataset := seedServerRetentionDataset(t, pool, objects, "protected-metadata-input")
	var jobID string
	if err := pool.QueryRow(ctx, `SELECT u.job_id::text FROM artifacts a JOIN artifact_uploads u ON u.upload_id=a.upload_id WHERE a.id=$1`, artifact).Scan(&jobID); err != nil {
		t.Fatal(err)
	}
	ageServerMetadataJobs(t, pool, []string{jobID})
	t.Setenv("DISPATCH_S3_ACCESS_KEY", os.Getenv("DISPATCH_TEST_S3_ACCESS_KEY"))
	t.Setenv("DISPATCH_S3_SECRET_KEY", os.Getenv("DISPATCH_TEST_S3_SECRET_KEY"))
	t.Setenv("DISPATCH_S3_SESSION_TOKEN", "")
	args := []string{"--object-endpoint", os.Getenv("DISPATCH_TEST_S3_ENDPOINT"), "--object-region", "us-east-1", "--object-bucket", "dispatch-test", "--object-dev-loopback"}
	old := objectstore.Object{Key: object.Key, Version: object.Version, Size: object.SizeBytes, SHA256: object.SHA256}
	_, stop := startRetentionServer(t, args...)
	waitForRetention(t, func() bool {
		var count int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM artifact_tombstones WHERE artifact_id=$1", artifact).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count == 1
	})
	stop()
	var sealed bool
	if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM metadata_retention_tombstones WHERE job_id=$1)", jobID).Scan(&sealed); err != nil || sealed {
		t.Fatal("metadata expired before artifact deletion acknowledgement", sealed, err)
	}
	if err := objects.Verify(ctx, old); err != nil {
		t.Fatal("artifact grant grace lost real bytes", err)
	}
	ageServerRetentionFixture(t, pool)
	_, stopRestarted := startRetentionServer(t, args...)
	defer stopRestarted()
	waitForRetention(t, func() bool {
		var done bool
		if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM metadata_compactions WHERE scope_kind='JOB' AND scope_id=$1)", jobID).Scan(&done); err != nil {
			t.Fatal(err)
		}
		return done
	})
	stopRestarted()
	if err := objects.Verify(ctx, old); err == nil {
		t.Fatal("metadata compacted while its real artifact version remained readable")
	}
	if err := objects.Verify(ctx, dataset.Object); err != nil {
		t.Fatal("metadata maintenance deleted a registered dataset", err)
	}
	var intact bool
	if err := pool.QueryRow(ctx, `SELECT j.spec='{}' AND t.deleted_at IS NOT NULL
		FROM jobs j JOIN artifact_uploads u ON u.job_id=j.id JOIN artifacts a ON a.upload_id=u.upload_id
		JOIN artifact_tombstones t ON t.artifact_id=a.id WHERE j.id=$1`, jobID).Scan(&intact); err != nil || !intact {
		t.Fatal("compaction lost cleanup authority or retained payloads", intact, err)
	}
	t.Log("automatic metadata compaction followed acknowledged exact-version artifact deletion across restart and preserved registered dataset bytes")
}
