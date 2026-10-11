//go:build integration

package main

import (
	"context"
	"os"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
)

func TestRealServerArtifactRetentionResumesPendingDeletion(t *testing.T) {
	objects := publicationStorage(t, "retention", nil)
	configureServerTestDatabase(t)
	pool, err := openPool(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	id, object := seedServerRetentionArtifact(t, pool, objects)
	ctx := context.Background()
	t.Setenv("DISPATCH_S3_ACCESS_KEY", os.Getenv("DISPATCH_TEST_S3_ACCESS_KEY"))
	t.Setenv("DISPATCH_S3_SECRET_KEY", os.Getenv("DISPATCH_TEST_S3_SECRET_KEY"))
	t.Setenv("DISPATCH_S3_SESSION_TOKEN", "")
	args := []string{"--object-endpoint", os.Getenv("DISPATCH_TEST_S3_ENDPOINT"), "--object-region", "us-east-1", "--object-bucket", "dispatch-test", "--object-dev-loopback"}
	_, stopUnconfigured := startRetentionServer(t)
	defer stopUnconfigured()
	// Observe an entire configured interval with no storage adapter: retention
	// must not expire catalog entries that this process cannot physically clean.
	time.Sleep(1200 * time.Millisecond)
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM artifact_tombstones").Scan(&count); err != nil || count != 0 {
		t.Fatal("unconfigured storage enabled automatic retention", count, err)
	}
	stopUnconfigured()
	_, stop := startRetentionServer(t, args...)
	defer stop()
	waitForRetention(t, func() bool {
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM artifact_tombstones WHERE artifact_id=$1", id).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count == 1
	})
	old := objectstore.Object{Key: object.Key, Version: object.Version, Size: object.SizeBytes, SHA256: object.SHA256}
	if err := objects.Verify(ctx, old); err != nil {
		t.Fatal("running server deleted bytes before grant grace elapsed", err)
	}
	stop()
	ageServerRetentionFixture(t, pool)
	_, stopDisabled := startRetentionServer(t, append(append([]string{}, args...), "--retention-interval", "0s")...)
	defer stopDisabled()
	time.Sleep(1200 * time.Millisecond)
	if err := objects.Verify(ctx, old); err != nil {
		t.Fatal("disabled retention deleted pending bytes", err)
	}
	stopDisabled()
	_, stopRestarted := startRetentionServer(t, args...)
	defer stopRestarted()
	waitForRetention(t, func() bool {
		var deleted bool
		if err := pool.QueryRow(ctx, "SELECT deleted_at IS NOT NULL FROM artifact_tombstones WHERE artifact_id=$1", id).Scan(&deleted); err != nil {
			t.Fatal(err)
		}
		return deleted
	})
	if err := objects.Verify(ctx, old); err == nil {
		t.Fatal("restarted server acknowledged a version that remained readable")
	}
	t.Log("periodic executable-server cleanup resumed a durable tombstone and removed its exact real-storage version; unconfigured and disabled modes preserved bytes")
}
