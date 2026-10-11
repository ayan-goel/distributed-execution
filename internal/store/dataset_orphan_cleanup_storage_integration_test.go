//go:build integration

package store

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"os"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/google/uuid"
)

func TestRealDatasetOrphanCleanupRecoversLostRepliesAndPreservesRegisteredBytes(t *testing.T) {
	endpoint := os.Getenv("DISPATCH_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("requires combined disposable storage and PostgreSQL fixtures")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cfg := objectstore.Config{Endpoint: endpoint, Region: "us-east-1", Bucket: "dispatch-test", AccessKey: os.Getenv("DISPATCH_TEST_S3_ACCESS_KEY"), SecretKey: os.Getenv("DISPATCH_TEST_S3_SECRET_KEY"), AllowLoopbackHTTP: true}
	objects, err := objectstore.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	admin := s3.New(s3.Options{BaseEndpoint: aws.String(endpoint), Region: cfg.Region, UsePathStyle: true, Credentials: credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, ""), Retryer: aws.NopRetryer{}, HTTPClient: &http.Client{Timeout: 5 * time.Second}})
	ready := time.Now().Add(15 * time.Second)
	for {
		if _, err := admin.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: aws.String(cfg.Bucket), VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}}); err == nil {
			break
		}
		if time.Now().After(ready) {
			t.Fatal("disposable storage did not become ready")
		}
		time.Sleep(100 * time.Millisecond)
	}
	hash := func(body []byte) string { sum := sha256.Sum256(body); return hex.EncodeToString(sum[:]) }
	put := func(key string, body []byte) objectstore.Object {
		t.Helper()
		r, err := admin.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(cfg.Bucket), Key: aws.String(key), Body: bytes.NewReader(body), ContentLength: aws.Int64(int64(len(body)))})
		if err != nil || aws.ToString(r.VersionId) == "" || aws.ToString(r.VersionId) == "null" {
			t.Fatal("fixture failed immutable upload", err)
		}
		return objectstore.Object{Key: key, Version: aws.ToString(r.VersionId), Size: int64(len(body)), SHA256: hash(body)}
	}
	var archive bytes.Buffer
	tw := tar.NewWriter(&archive)
	if err := tw.WriteHeader(&tar.Header{Name: "data.txt", Mode: 0600, Size: 3}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var project string
	if err := pool.QueryRow(ctx, "INSERT INTO projects(name,cpu_quota,memory_quota_mib,concurrency_quota) VALUES('real-dataset-orphans',4000,8192,4) RETURNING id::text").Scan(&project); err != nil {
		t.Fatal(err)
	}
	declare := func(name string) DatasetUploadRecord {
		t.Helper()
		u, err := CreateDatasetUpload(ctx, pool, DatasetUploadRequest{ProjectID: project, RequestID: uuid.NewString(), Name: name, SizeBytes: int64(archive.Len()), SHA256: hash(archive.Bytes())})
		if err != nil {
			t.Fatal(err)
		}
		return u
	}
	upload := declare("registered")
	protected := put(upload.ObjectKey, archive.Bytes())
	dataset, err := RegisterDataset(ctx, pool, DatasetRegistrationRequest{ProjectID: project, UploadID: upload.ID, Version: protected.Version,
		Manifest: DatasetManifest{Format: "tar.v1", Files: []DatasetFile{{Path: "data.txt", SizeBytes: 3, SHA256: hash([]byte("abc"))}}}}, objects.Verify)
	if err != nil {
		t.Fatal(err)
	}
	orphans := make(map[string]objectstore.Object)
	for i := range 18 {
		o := put(upload.ObjectKey, []byte{byte(i), 42})
		orphans[o.Version] = o
		if i%5 == 2 {
			// Delete markers exercise backend continuation but never authorize
			// removal of the registered version or become data deletion targets.
			if _, err := admin.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(cfg.Bucket), Key: aws.String(upload.ObjectKey)}); err != nil {
				t.Fatal(err)
			}
		}
	}
	abandonedUpload := declare("abandoned")
	abandoned := put(abandonedUpload.ObjectKey, archive.Bytes())
	neighbor := put(upload.ObjectKey+"-neighbor", []byte("neighbor remains"))
	ageDatasetUploadFixture(t, pool)
	freshUpload := declare("fresh")
	freshObject := put(freshUpload.ObjectKey, archive.Bytes())
	if sealed, err := TombstoneDatasetOrphanUploads(ctx, pool, project, 100); err != nil || len(sealed) != 2 {
		t.Fatal("old dataset keys not sealed or fresh key included", sealed, err)
	}
	if batch, err := ReconcileDatasetOrphanCleanup(ctx, pool, objects, "", 100); err != nil || batch.Scanned != 0 || batch.Attempted != 0 {
		t.Fatal("real dataset cleanup bypassed grant grace", batch, err)
	}
	if err := objects.Verify(ctx, protected); err != nil {
		t.Fatal("registered bytes unavailable during grace", err)
	}
	ageDatasetOrphanCleanupFixture(t, pool)
	committed := 0
	wrapped := orphanCleanupStorage{
		list: objects.ListObjectVersionsForKey,
		delete: func(ctx context.Context, key, version string) error {
			if key == upload.ObjectKey && orphans[version].Version == "" || key != upload.ObjectKey && (key != abandoned.Key || version != abandoned.Version) {
				t.Fatal("dataset cleanup targeted protected bytes")
			}
			if err := objects.DeleteVersion(ctx, key, version); err != nil {
				return err
			}
			committed++
			return errors.New("injected reply loss after confirmed real deletion")
		},
	}
	first, err := ReconcileDatasetOrphanCleanup(ctx, pool, wrapped, "", 100)
	if err != nil || first.Scanned != 2 || first.Attempted < 2 || first.Attempted > 17 || first.Deleted != 0 || first.Failed != first.Attempted || committed != first.Attempted {
		t.Fatal("uncertain dataset deletion acknowledged", first, err, committed)
	}
	var pending int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM dataset_orphan_version_tombstones WHERE deleted_at IS NULL").Scan(&pending); err != nil || pending != committed {
		t.Fatal("lost dataset reply lost durable authority", pending, err)
	}
	// Reconstruct both adapter and caller position to prove durable pagination
	// survives a response loss after the backend has removed page versions.
	fresh, err := objectstore.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	after := first.After
	for range 10 {
		batch, err := ReconcileDatasetOrphanCleanup(ctx, pool, fresh, after, 1)
		if err != nil {
			t.Fatal("fresh dataset cleanup runner failed", err)
		}
		after = batch.After
	}
	var confirmed int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM dataset_orphan_version_tombstones WHERE deleted_at IS NOT NULL").Scan(&confirmed); err != nil || confirmed != 19 {
		t.Fatal("dataset pagination lost completed versions", confirmed, err)
	}
	late := put(upload.ObjectKey, []byte("late dataset upload"))
	orphans[late.Version] = late
	if _, err := pool.Exec(ctx, "UPDATE dataset_orphan_cleanup_scans SET next_scan_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		batch, err := ReconcileDatasetOrphanCleanup(ctx, pool, fresh, after, 1)
		if err != nil {
			t.Fatal(err)
		}
		after = batch.After
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM dataset_orphan_version_tombstones WHERE deleted_at IS NOT NULL").Scan(&confirmed); err != nil || confirmed != 20 {
		t.Fatal("late dataset upload not reclaimed", confirmed, err)
	}
	for _, o := range append([]objectstore.Object{abandoned}, mapOrphanObjects(orphans)...) {
		_, err := admin.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(cfg.Bucket), Key: aws.String(o.Key), VersionId: aws.String(o.Version)})
		var api smithy.APIError
		if !errors.As(err, &api) || api.ErrorCode() != "NotFound" {
			t.Fatal("dataset orphan absence not established", err)
		}
	}
	for _, o := range []objectstore.Object{protected, neighbor, freshObject} {
		if err := fresh.Verify(ctx, o); err != nil {
			t.Fatal("dataset cleanup damaged protected or neighboring bytes", err)
		}
	}
	if bindings, err := ResolveDatasetNames(ctx, pool, project, []string{dataset.Name}); err != nil || len(bindings) != 1 || bindings[0].Object.Version != protected.Version {
		t.Fatal("dataset cleanup changed registered admission", bindings, err)
	}
	listed, err := admin.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(cfg.Bucket), Prefix: aws.String(upload.ObjectKey), MaxKeys: aws.Int32(100)})
	if err != nil || aws.ToBool(listed.IsTruncated) || len(listed.DeleteMarkers) != 4 || len(listed.Versions) != 2 {
		t.Fatal("dataset cleanup changed neighbors or delete markers", err)
	}
}
