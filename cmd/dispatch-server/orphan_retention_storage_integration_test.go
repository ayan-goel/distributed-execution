//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"dispatch.local/dispatch/internal/store"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

func TestRealServerOrphanRetentionResumesPendingAndLateVersions(t *testing.T) {
	objects := publicationStorage(t, "orphan-retention", nil)
	configureServerTestDatabase(t)
	ctx := context.Background()
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	id, protected := seedServerRetentionArtifact(t, pool, objects)
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '25 hours'"); err != nil {
		t.Fatal(err)
	}
	endpoint := os.Getenv("DISPATCH_TEST_S3_ENDPOINT")
	admin := s3.New(s3.Options{BaseEndpoint: aws.String(endpoint), Region: "us-east-1", UsePathStyle: true, Credentials: credentials.NewStaticCredentialsProvider(os.Getenv("DISPATCH_TEST_S3_ACCESS_KEY"), os.Getenv("DISPATCH_TEST_S3_SECRET_KEY"), ""), Retryer: aws.NopRetryer{}, HTTPClient: &http.Client{Timeout: 5 * time.Second}})
	put := func(key string, body []byte) objectstore.Object {
		t.Helper()
		r, err := admin.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("dispatch-test"), Key: aws.String(key), Body: bytes.NewReader(body), ContentLength: aws.Int64(int64(len(body)))})
		if err != nil || aws.ToString(r.VersionId) == "" || aws.ToString(r.VersionId) == "null" {
			t.Fatal("fixture failed immutable upload", err)
		}
		sum := sha256.Sum256(body)
		return objectstore.Object{Key: key, Version: aws.ToString(r.VersionId), Size: int64(len(body)), SHA256: hex.EncodeToString(sum[:])}
	}
	var orphans []objectstore.Object
	for i := range 18 {
		orphans = append(orphans, put(protected.Key, []byte{byte(i), 42}))
	}
	neighbor := put(protected.Key+"-neighbor", []byte("preserved neighbor"))
	verified := objectstore.Object{Key: protected.Key, Version: protected.Version, Size: protected.SizeBytes, SHA256: protected.SHA256}
	t.Setenv("DISPATCH_S3_ACCESS_KEY", os.Getenv("DISPATCH_TEST_S3_ACCESS_KEY"))
	t.Setenv("DISPATCH_S3_SECRET_KEY", os.Getenv("DISPATCH_TEST_S3_SECRET_KEY"))
	t.Setenv("DISPATCH_S3_SESSION_TOKEN", "")
	args := []string{"--object-endpoint", endpoint, "--object-region", "us-east-1", "--object-bucket", "dispatch-test", "--object-dev-loopback", "--retention-batch", "1"}
	assertUntouched := func() {
		t.Helper()
		var count int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM orphan_upload_tombstones").Scan(&count); err != nil || count != 0 {
			t.Fatal("disabled scheduling sealed completed uploads", count, err)
		}
		for _, o := range append([]objectstore.Object{verified, neighbor}, orphans...) {
			if err := objects.Verify(ctx, o); err != nil {
				t.Fatal("disabled scheduling changed real bytes", err)
			}
		}
	}
	_, stopUnconfigured := startRetentionServer(t)
	defer stopUnconfigured()
	time.Sleep(1200 * time.Millisecond)
	assertUntouched()
	stopUnconfigured()
	_, stopDisabled := startRetentionServer(t, append(append([]string{}, args...), "--retention-interval", "0s")...)
	defer stopDisabled()
	time.Sleep(1200 * time.Millisecond)
	assertUntouched()
	stopDisabled()
	target, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	var refused atomic.Int32
	faulty := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete && r.URL.Query().Has("versionId") {
			if r.URL.Path != "/dispatch-test/"+protected.Key || r.URL.Query().Get("versionId") == protected.Version {
				t.Error("server targeted protected bytes")
			}
			refused.Add(1)
			w.WriteHeader(503)
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	defer faulty.Close()
	faultyArgs := append([]string{}, args...)
	faultyArgs[1] = faulty.URL
	_, stopFaulty := startRetentionServer(t, faultyArgs...)
	defer stopFaulty()
	waitForRetention(t, func() bool { return refused.Load() > 0 })
	stopFaulty()
	var pending int
	var marker string
	if err := pool.QueryRow(ctx, `SELECT key_marker,(SELECT count(*) FROM orphan_version_tombstones WHERE deleted_at IS NULL)
        FROM orphan_cleanup_scans`).Scan(&marker, &pending); err != nil || pending < 1 || marker == "" {
		t.Fatal("real failure lost pending work or page continuation", pending, marker != "", err)
	}
	_, stopHealthy := startRetentionServer(t, args...)
	defer stopHealthy()
	waitForRetention(t, func() bool {
		var confirmed int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM orphan_version_tombstones WHERE deleted_at IS NOT NULL").Scan(&confirmed); err != nil {
			t.Fatal(err)
		}
		return confirmed == 18
	})
	stopHealthy()
	late := put(protected.Key, []byte("late completed upload"))
	orphans = append(orphans, late)
	// Age only the disposable scan deadline; production keeps the durable
	// one-minute delay before looking for writes completed after an earlier scan.
	if _, err := pool.Exec(ctx, "UPDATE orphan_cleanup_scans SET next_scan_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	_, stopRescan := startRetentionServer(t, args...)
	defer stopRescan()
	waitForRetention(t, func() bool {
		var confirmed int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM orphan_version_tombstones WHERE deleted_at IS NOT NULL").Scan(&confirmed); err != nil {
			t.Fatal(err)
		}
		return confirmed == 19
	})
	stopRescan()
	for _, o := range orphans {
		_, err := admin.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String("dispatch-test"), Key: aws.String(o.Key), VersionId: aws.String(o.Version)})
		var api smithy.APIError
		if !errors.As(err, &api) || api.ErrorCode() != "NotFound" {
			t.Fatal("server acknowledged a version that was not confirmed absent", err)
		}
	}
	for _, o := range []objectstore.Object{verified, neighbor} {
		if err := objects.Verify(ctx, o); err != nil {
			t.Fatal("server cleanup damaged verified or neighboring bytes", err)
		}
	}
	var project string
	if err := pool.QueryRow(ctx, `SELECT u.project_id::text FROM artifacts a
        JOIN artifact_uploads u USING(upload_id) WHERE a.id=$1`, id).Scan(&project); err != nil {
		t.Fatal(err)
	}
	if err := store.CheckArtifactAvailability(ctx, pool, project, []string{id}); err != nil {
		t.Fatal("server orphan cleanup expired verified artifact", err)
	}
}
