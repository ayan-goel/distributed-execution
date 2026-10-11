//go:build integration

package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

func TestRealServerMultipartRetentionResumesPendingAndLateUploads(t *testing.T) {
	objects := publicationStorage(t, "multipart-retention", nil)
	configureServerTestDatabase(t)
	ctx := context.Background()
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	upload, backendUpload := seedServerMultipartRetention(t, pool, objects)
	endpoint := os.Getenv("DISPATCH_TEST_S3_ENDPOINT")
	admin := s3.New(s3.Options{BaseEndpoint: aws.String(endpoint), Region: "us-east-1", UsePathStyle: true, Credentials: credentials.NewStaticCredentialsProvider(os.Getenv("DISPATCH_TEST_S3_ACCESS_KEY"), os.Getenv("DISPATCH_TEST_S3_SECRET_KEY"), ""), Retryer: aws.NopRetryer{}, HTTPClient: &http.Client{Timeout: 5 * time.Second}})
	exists := func(backendID string) bool {
		t.Helper()
		_, err := admin.ListParts(ctx, &s3.ListPartsInput{Bucket: aws.String("dispatch-test"), Key: aws.String(upload.ObjectKey), UploadId: aws.String(backendID)})
		if err == nil {
			return true
		}
		var api smithy.APIError
		if errors.As(err, &api) && api.ErrorCode() == "NoSuchUpload" {
			return false
		}
		t.Fatal("storage existence check failed", err)
		return false
	}
	t.Setenv("DISPATCH_S3_ACCESS_KEY", os.Getenv("DISPATCH_TEST_S3_ACCESS_KEY"))
	t.Setenv("DISPATCH_S3_SECRET_KEY", os.Getenv("DISPATCH_TEST_S3_SECRET_KEY"))
	t.Setenv("DISPATCH_S3_SESSION_TOKEN", "")
	args := []string{"--object-endpoint", endpoint, "--object-region", "us-east-1", "--object-bucket", "dispatch-test", "--object-dev-loopback"}
	assertUntouched := func() {
		t.Helper()
		var count int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM multipart_cleanup_tombstones").Scan(&count); err != nil || count != 0 {
			t.Fatal("disabled scheduling sealed multipart uploads", count, err)
		}
		if !exists(backendUpload.UploadID) {
			t.Fatal("disabled scheduling aborted backend upload")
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
		if r.Method == http.MethodDelete && r.URL.Query().Has("uploadId") {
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
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM multipart_cleanup_aborts WHERE upload_id=$1 AND confirmed_at IS NULL", upload.UploadID).Scan(&pending); err != nil || pending != 1 {
		t.Fatal("real failed abort did not persist discovery", pending, err)
	}
	if !exists(backendUpload.UploadID) {
		t.Fatal("failed abort removed fixture unexpectedly")
	}
	_, stopHealthy := startRetentionServer(t, args...)
	defer stopHealthy()
	waitForRetention(t, func() bool {
		var confirmed bool
		if err := pool.QueryRow(ctx, "SELECT confirmed_at IS NOT NULL FROM multipart_cleanup_aborts WHERE upload_id=$1", upload.UploadID).Scan(&confirmed); err != nil {
			t.Fatal(err)
		}
		return confirmed
	})
	if exists(backendUpload.UploadID) {
		t.Fatal("restarted server acknowledged existing upload")
	}
	stopHealthy()
	late, err := objects.BeginIdentifiedMultipart(ctx, upload.ObjectKey, backendUpload.Size, backendUpload.PartSize, upload.InitializationID)
	if err != nil {
		t.Fatal(err)
	}
	// Age only the disposable rescan deadline to exercise late initialization
	// without waiting a minute. Production scans preserve their durable delay.
	if _, err := pool.Exec(ctx, "UPDATE multipart_cleanup_scans SET next_scan_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	_, stopRescan := startRetentionServer(t, args...)
	defer stopRescan()
	waitForRetention(t, func() bool { return !exists(late.UploadID) })
	t.Log("server scheduling discovered an unbound upload, retained failed abort progress across restart, reclaimed a late initialization, and preserved uploads in disabled/unconfigured modes")
}
