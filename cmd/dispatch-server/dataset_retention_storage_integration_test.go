//go:build integration

package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/store"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

func TestRealServerDatasetRetentionResumesPendingDeletion(t *testing.T) {
	objects := publicationStorage(t, "dataset-retention", nil)
	configureServerTestDatabase(t)
	ctx := context.Background()
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	p, dataset := seedServerRetentionDataset(t, pool, objects, "remove-real")
	_, retained := seedServerRetentionDataset(t, pool, objects, "keep-real")
	endpoint := os.Getenv("DISPATCH_TEST_S3_ENDPOINT")
	admin := s3.New(s3.Options{BaseEndpoint: aws.String(endpoint), Region: "us-east-1", UsePathStyle: true, Credentials: credentials.NewStaticCredentialsProvider(os.Getenv("DISPATCH_TEST_S3_ACCESS_KEY"), os.Getenv("DISPATCH_TEST_S3_SECRET_KEY"), ""), Retryer: aws.NopRetryer{}, HTTPClient: &http.Client{Timeout: 5 * time.Second}})
	replacementBytes := []byte("newer unregistered version")
	replacement, err := admin.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("dispatch-test"), Key: aws.String(dataset.Object.Key), Body: bytes.NewReader(replacementBytes), ContentLength: aws.Int64(int64(len(replacementBytes)))})
	if err != nil || aws.ToString(replacement.VersionId) == "" || aws.ToString(replacement.VersionId) == "null" {
		t.Fatal("fixture replacement failed", err)
	}
	if _, err := store.RequestDatasetRemoval(ctx, pool, p, dataset.ID); err != nil {
		t.Fatal(err)
	}
	ageServerDatasetRemovalFixture(t, pool)
	t.Setenv("DISPATCH_S3_ACCESS_KEY", os.Getenv("DISPATCH_TEST_S3_ACCESS_KEY"))
	t.Setenv("DISPATCH_S3_SECRET_KEY", os.Getenv("DISPATCH_TEST_S3_SECRET_KEY"))
	t.Setenv("DISPATCH_S3_SESSION_TOKEN", "")
	args := []string{"--object-endpoint", endpoint, "--object-region", "us-east-1", "--object-bucket", "dispatch-test", "--object-dev-loopback"}
	assertPending := func() {
		t.Helper()
		var pending bool
		if err := pool.QueryRow(ctx, "SELECT deleted_at IS NULL FROM dataset_tombstones WHERE dataset_id=$1", dataset.ID).Scan(&pending); err != nil || !pending {
			t.Fatal("disabled or failed cleanup acknowledged deletion", pending, err)
		}
		if err := objects.Verify(ctx, dataset.Object); err != nil {
			t.Fatal("disabled or failed cleanup changed registered bytes", err)
		}
	}
	_, stopUnconfigured := startRetentionServer(t)
	defer stopUnconfigured()
	// Observe a complete scheduling interval in each disabled mode. Metadata
	// intent alone must not authorize an unconfigured process to delete bytes.
	time.Sleep(1200 * time.Millisecond)
	assertPending()
	stopUnconfigured()
	_, stopDisabled := startRetentionServer(t, append(append([]string{}, args...), "--retention-interval", "0s")...)
	defer stopDisabled()
	time.Sleep(1200 * time.Millisecond)
	assertPending()
	stopDisabled()
	upstream, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	var refused atomic.Int32
	faulty := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			if r.URL.Path != "/dispatch-test/"+dataset.Object.Key || r.URL.Query().Get("versionId") != dataset.Object.Version {
				t.Error("server cleanup selected another object identity")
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
	logs, stopFaulty := startRetentionServer(t, faultyArgs...)
	defer stopFaulty()
	waitForRetention(t, func() bool { return refused.Load() > 0 && strings.Contains(logs.String(), "dataset_cleanup_pending") })
	stopFaulty()
	assertPending()
	// Disabling admission must not strand already committed removal authority.
	if _, err := pool.Exec(ctx, "UPDATE projects SET enabled=false WHERE id=$1", p.ProjectID); err != nil {
		t.Fatal(err)
	}
	_, stopHealthy := startRetentionServer(t, args...)
	defer stopHealthy()
	waitForRetention(t, func() bool {
		var deleted bool
		if err := pool.QueryRow(ctx, "SELECT deleted_at IS NOT NULL FROM dataset_tombstones WHERE dataset_id=$1", dataset.ID).Scan(&deleted); err != nil {
			t.Fatal(err)
		}
		return deleted
	})
	stopHealthy()
	_, err = admin.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String("dispatch-test"), Key: aws.String(dataset.Object.Key), VersionId: aws.String(dataset.Object.Version)})
	var api smithy.APIError
	if !errors.As(err, &api) || api.ErrorCode() != "NotFound" {
		t.Fatal("real removed version absence unproven", err)
	}
	if err := objects.Verify(ctx, retained.Object); err != nil {
		t.Fatal("server cleanup damaged unremoved registered dataset", err)
	}
	survivor, err := admin.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String("dispatch-test"), Key: aws.String(dataset.Object.Key), VersionId: replacement.VersionId})
	if err != nil {
		t.Fatal("server cleanup removed later version", err)
	}
	actual, readErr := io.ReadAll(survivor.Body)
	closeErr := survivor.Body.Close()
	if readErr != nil || closeErr != nil || !bytes.Equal(actual, replacementBytes) {
		t.Fatal("server cleanup changed later version bytes", readErr, closeErr)
	}
	listed, err := admin.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String("dispatch-test"), Prefix: aws.String(dataset.Object.Key)})
	if err != nil || aws.ToBool(listed.IsTruncated) || len(listed.DeleteMarkers) != 0 || len(listed.Versions) != 1 || aws.ToString(listed.Versions[0].VersionId) != aws.ToString(replacement.VersionId) {
		t.Fatal("server cleanup changed other versions or added delete marker", err)
	}
}
