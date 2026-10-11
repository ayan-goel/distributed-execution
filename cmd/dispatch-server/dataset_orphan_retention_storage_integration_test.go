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
	"github.com/google/uuid"
)

func TestRealServerDatasetOrphanRetentionResumesPendingAndLateVersions(t *testing.T) {
	objects := publicationStorage(t, "dataset-orphan-retention", nil)
	configureServerTestDatabase(t)
	ctx := context.Background()
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	p, dataset := seedServerRetentionDataset(t, pool, objects, "orphan-real")
	protected := dataset.Object
	ageServerDatasetUploadFixture(t, pool)
	_, freshDataset := seedServerRetentionDataset(t, pool, objects, "fresh-real")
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
		// Real markers must survive version reclamation and pagination.
		if i%5 == 2 {
			if _, err := admin.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String("dispatch-test"), Key: aws.String(protected.Key)}); err != nil {
				t.Fatal(err)
			}
		}
	}
	neighbor := put(protected.Key+"-neighbor", []byte("preserved neighbor"))
	verified := protected
	sum := sha256.Sum256([]byte("abandoned"))
	abandonedUpload, err := store.CreateDatasetUpload(ctx, pool, store.DatasetUploadRequest{ProjectID: p.ProjectID, RequestID: uuid.NewString(), Name: "abandoned-real", SizeBytes: 9, SHA256: hex.EncodeToString(sum[:])})
	if err != nil {
		t.Fatal(err)
	}
	abandoned := put(abandonedUpload.ObjectKey, []byte("abandoned"))
	// Age only the abandoned declaration, leaving the newer registered key fresh.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "ALTER TABLE dataset_uploads DISABLE TRIGGER protect_dataset_upload"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE dataset_uploads SET created_at=clock_timestamp()-interval '25 hours' WHERE id=$1", abandonedUpload.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "ALTER TABLE dataset_uploads ENABLE TRIGGER protect_dataset_upload"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DISPATCH_S3_ACCESS_KEY", os.Getenv("DISPATCH_TEST_S3_ACCESS_KEY"))
	t.Setenv("DISPATCH_S3_SECRET_KEY", os.Getenv("DISPATCH_TEST_S3_SECRET_KEY"))
	t.Setenv("DISPATCH_S3_SESSION_TOKEN", "")
	args := []string{"--object-endpoint", endpoint, "--object-region", "us-east-1", "--object-bucket", "dispatch-test", "--object-dev-loopback", "--retention-batch", "1"}
	assertUntouched := func() {
		t.Helper()
		var count int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM dataset_orphan_upload_tombstones").Scan(&count); err != nil || count != 0 {
			t.Fatal("disabled scheduling sealed completed uploads", count, err)
		}
		for _, o := range append([]objectstore.Object{verified, neighbor, freshDataset.Object, abandoned}, orphans...) {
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
			if r.URL.Path != "/dispatch-test/"+protected.Key && r.URL.Path != "/dispatch-test/"+abandoned.Key || r.URL.Query().Get("versionId") == protected.Version {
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
	waitForRetention(t, func() bool {
		var seals int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM dataset_orphan_upload_tombstones").Scan(&seals); err != nil {
			t.Fatal(err)
		}
		return seals == 2
	})
	if refused.Load() != 0 {
		t.Fatal("server bypassed real post-seal grant grace")
	}
	ageServerDatasetOrphanSealFixture(t, pool)
	waitForRetention(t, func() bool {
		var marker string
		err := pool.QueryRow(ctx, "SELECT key_marker FROM dataset_orphan_cleanup_scans WHERE upload_id=$1", dataset.UploadID).Scan(&marker)
		return err == nil && marker != "" && refused.Load() > 0
	})
	stopFaulty()
	var pending int
	var marker string
	if err := pool.QueryRow(ctx, `SELECT key_marker,(SELECT count(*) FROM dataset_orphan_version_tombstones WHERE deleted_at IS NULL)
        FROM dataset_orphan_cleanup_scans WHERE upload_id=$1`, dataset.UploadID).Scan(&marker, &pending); err != nil || pending < 1 || marker == "" {
		t.Fatal("real failure lost pending work or page continuation", pending, marker != "", err)
	}
	// Disabling admission must not strand durable cleanup work.
	if _, err := pool.Exec(ctx, "UPDATE projects SET enabled=false WHERE id=$1", p.ProjectID); err != nil {
		t.Fatal(err)
	}
	_, stopHealthy := startRetentionServer(t, args...)
	defer stopHealthy()
	waitForRetention(t, func() bool {
		var confirmed int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM dataset_orphan_version_tombstones WHERE deleted_at IS NOT NULL").Scan(&confirmed); err != nil {
			t.Fatal(err)
		}
		return confirmed == 19
	})
	stopHealthy()
	late := put(protected.Key, []byte("late completed upload"))
	orphans = append(orphans, late)
	// Age only the disposable scan deadline; production keeps the durable
	// one-minute delay before looking for writes completed after an earlier scan.
	if _, err := pool.Exec(ctx, "UPDATE dataset_orphan_cleanup_scans SET next_scan_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	_, stopRescan := startRetentionServer(t, args...)
	defer stopRescan()
	waitForRetention(t, func() bool {
		var confirmed int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM dataset_orphan_version_tombstones WHERE deleted_at IS NOT NULL").Scan(&confirmed); err != nil {
			t.Fatal(err)
		}
		return confirmed == 20
	})
	stopRescan()
	for _, o := range append(orphans, abandoned) {
		_, err := admin.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String("dispatch-test"), Key: aws.String(o.Key), VersionId: aws.String(o.Version)})
		var api smithy.APIError
		if !errors.As(err, &api) || api.ErrorCode() != "NotFound" {
			t.Fatal("server acknowledged a version that was not confirmed absent", err)
		}
	}
	for _, o := range []objectstore.Object{verified, neighbor, freshDataset.Object} {
		if err := objects.Verify(ctx, o); err != nil {
			t.Fatal("server cleanup damaged verified or neighboring bytes", err)
		}
	}
	listed, err := admin.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String("dispatch-test"), Prefix: aws.String(protected.Key), MaxKeys: aws.Int32(100)})
	if err != nil || aws.ToBool(listed.IsTruncated) || len(listed.Versions) != 2 || len(listed.DeleteMarkers) != 4 {
		t.Fatal("server changed neighbors or delete markers", err)
	}
	if _, err := pool.Exec(ctx, "UPDATE projects SET enabled=true WHERE id=$1", p.ProjectID); err != nil {
		t.Fatal(err)
	}
	if bindings, err := store.ResolveDatasetNames(ctx, pool, p.ProjectID, []string{dataset.Name, freshDataset.Name}); err != nil || len(bindings) != 2 {
		t.Fatal("server orphan cleanup changed registered admission", bindings, err)
	}
	if err := store.CheckDatasetUploadAvailable(ctx, pool, p.ProjectID, dataset.UploadID); !errors.Is(err, store.ErrDatasetUploadExpired) {
		t.Fatal("cleanup revived sealed write grants", err)
	}
}
