//go:build integration

package store

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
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

func TestRealOrphanCleanupRecoversLostRepliesAndPreservesReferencedBytes(t *testing.T) {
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
			t.Fatal("isolated storage fixture did not become ready")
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
	pool, worker, request := uploadFixture(t)
	body := []byte("verified diagnostic output")
	request.SizeBytes, request.SHA256 = int64(len(body)), hash(body)
	declared, err := CreateUpload(ctx, pool, worker, request)
	if err != nil || declared.Upload == nil {
		t.Fatal(declared, err)
	}
	upload := *declared.Upload
	protected := put(upload.ObjectKey, body)
	verified, err := FinalizeUpload(ctx, pool, worker, FinalizeUploadRequest{Authority: request.Authority, RequestID: uuid.NewString(), UploadID: upload.UploadID,
		Object: ArtifactObject{Key: protected.Key, Version: protected.Version, SizeBytes: protected.Size, SHA256: protected.SHA256}}, func(ctx context.Context, o ArtifactObject) error {
		return objects.Verify(ctx, objectstore.Object{Key: o.Key, Version: o.Version, Size: o.SizeBytes, SHA256: o.SHA256})
	})
	if err != nil || verified.Artifact == nil {
		t.Fatal(verified, err)
	}
	orphans := make(map[string]objectstore.Object)
	for i := range 18 {
		o := put(upload.ObjectKey, []byte{byte(i), 42})
		orphans[o.Version] = o
		if i%5 == 2 {
			// Real delete markers exercise continuation without becoming data
			// deletion targets; exact-version retrieval must preserve older bytes.
			if _, err := admin.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(cfg.Bucket), Key: aws.String(upload.ObjectKey)}); err != nil {
				t.Fatal(err)
			}
		}
	}
	neighbor := put(upload.ObjectKey+"-neighbor", []byte("neighbor remains"))
	partBodies := [][]byte{bytes.Repeat([]byte("m"), 5<<20), []byte("end")}
	multipart := request
	multipart.RequestID, multipart.PartCount, multipart.PartSizeBytes = uuid.NewString(), 2, 5<<20
	multipart.SizeBytes, multipart.SHA256 = (5<<20)+3, hash(bytes.Join(partBodies, nil))
	mp, err := CreateUpload(ctx, pool, worker, multipart)
	if err != nil || mp.Upload == nil {
		t.Fatal(mp, err)
	}
	backend, err := objects.BeginIdentifiedMultipart(ctx, mp.Upload.ObjectKey, multipart.SizeBytes, multipart.PartSizeBytes, mp.Upload.InitializationID)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := BindMultipartUpload(ctx, pool, worker, multipart, backend.UploadID); err != nil || result.Upload == nil {
		t.Fatal(result, err)
	}
	completion := MultipartCompletionRequest{Authority: multipart.Authority, RequestID: uuid.NewString(), UploadID: mp.Upload.UploadID}
	for i, body := range partBodies {
		checksum := sha256.Sum256(body)
		result, err := admin.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(cfg.Bucket), Key: aws.String(backend.Key), UploadId: aws.String(backend.UploadID), PartNumber: aws.Int32(int32(i + 1)), Body: bytes.NewReader(body), ContentLength: aws.Int64(int64(len(body))), ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(checksum[:]))})
		if err != nil {
			t.Fatal(err)
		}
		completion.Parts = append(completion.Parts, MultipartCompletionPart{Number: i + 1, ETag: aws.ToString(result.ETag), SHA256: hash(body)})
	}
	declareMultipartCompletionParts(t, pool, worker, completion)
	stored, err := CompleteMultipartUpload(ctx, pool, worker, completion, func(ctx context.Context, _ UploadRecord, parts []MultipartCompletionPart) (string, error) {
		completed := make([]objectstore.CompletedPart, 0, len(parts))
		for _, p := range parts {
			completed = append(completed, objectstore.CompletedPart{Number: int32(p.Number), ETag: p.ETag, SHA256: p.SHA256})
		}
		return objects.CompleteMultipart(ctx, backend, completed)
	})
	if err != nil || stored.Version == "" {
		t.Fatal("real multipart storage completion", stored, err)
	}
	mpObject := objectstore.Object{Key: backend.Key, Version: stored.Version, Size: multipart.SizeBytes, SHA256: multipart.SHA256}
	if err := objects.Verify(ctx, mpObject); err != nil {
		t.Fatal("completed multipart fixture bytes", err)
	}
	// Verification above checks the fixture only; no artifact is published for
	// this multipart version, so its durable completion remains an orphan target.
	finishMultipartRetentionAttempt(t, pool, worker, request, "TRANSFER_FAILED", "25 hours")
	if _, err := pool.Exec(ctx, "UPDATE jobs SET next_eligible_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	next, err := AcquireWork(ctx, pool, worker, AcquisitionRequest{SessionID: request.Authority.SessionID, RequestID: uuid.NewString()}, AcquisitionPolicy{})
	if err != nil || next.Assignment == nil {
		t.Fatal(next, err)
	}
	finalizeUploadFixture(t, pool, worker, next.Assignment.Authority)
	replacement := request
	replacement.Authority, replacement.RequestID = next.Assignment.Authority, uuid.NewString()
	active, err := CreateUpload(ctx, pool, worker, replacement)
	if err != nil || active.Upload == nil {
		t.Fatal(active, err)
	}
	activeObject := put(active.Upload.ObjectKey, body)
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
	datasetUpload, err := CreateDatasetUpload(ctx, pool, DatasetUploadRequest{ProjectID: upload.ProjectID, RequestID: uuid.NewString(), Name: "retained-input", SizeBytes: int64(archive.Len()), SHA256: hash(archive.Bytes())})
	if err != nil {
		t.Fatal(err)
	}
	datasetObject := put(datasetUpload.ObjectKey, archive.Bytes())
	if _, err := RegisterDataset(ctx, pool, DatasetRegistrationRequest{ProjectID: upload.ProjectID, UploadID: datasetUpload.ID, Version: datasetObject.Version,
		Manifest: DatasetManifest{Format: "tar.v1", Files: []DatasetFile{{Path: "data.txt", SizeBytes: 3, SHA256: hash([]byte("abc"))}}}}, objects.Verify); err != nil {
		t.Fatal(err)
	}
	if sealed, err := TombstoneOrphanUploads(ctx, pool, upload.ProjectID, 100); err != nil || len(sealed) != 2 {
		t.Fatal("live replacement or old uploads misclassified", sealed, err)
	}
	committed := 0
	wrapped := orphanCleanupStorage{
		list: objects.ListObjectVersionsForKey,
		delete: func(ctx context.Context, key, version string) error {
			if key == upload.ObjectKey && orphans[version].Version == "" || key != upload.ObjectKey && (key != mpObject.Key || version != mpObject.Version) {
				t.Fatal("cleanup targeted protected bytes")
			}
			if err := objects.DeleteVersion(ctx, key, version); err != nil {
				return err
			}
			committed++
			return errors.New("injected reply loss after confirmed real deletion")
		},
	}
	first, err := ReconcileOrphanCleanup(ctx, pool, wrapped, "", 100)
	if err != nil || first.Scanned != 2 || first.Attempted < 2 || first.Attempted > 17 || first.Deleted != 0 || first.Failed != first.Attempted || committed != first.Attempted {
		t.Fatal("uncertain real deletion was acknowledged", first, err, committed)
	}
	var pending int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM orphan_version_tombstones WHERE deleted_at IS NULL").Scan(&pending); err != nil || pending != committed {
		t.Fatal("lost reply lost durable authority", pending, err)
	}
	// A new adapter and caller cursor must resume persisted backend positions,
	// including positions referencing versions deleted before the lost response.
	fresh, err := objectstore.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	after := first.After
	for range 10 {
		batch, err := ReconcileOrphanCleanup(ctx, pool, fresh, after, 1)
		if err != nil {
			t.Fatal("fresh cleanup runner failed", err)
		}
		after = batch.After
	}
	var confirmed int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM orphan_version_tombstones WHERE deleted_at IS NOT NULL").Scan(&confirmed); err != nil || confirmed != 19 {
		t.Fatal("pagination lost completed versions", confirmed, err)
	}
	late := put(upload.ObjectKey, []byte("late completed upload"))
	if _, err := pool.Exec(ctx, "UPDATE orphan_cleanup_scans SET next_scan_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		batch, err := ReconcileOrphanCleanup(ctx, pool, fresh, after, 1)
		if err != nil {
			t.Fatal(err)
		}
		after = batch.After
	}
	orphans[late.Version] = late
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM orphan_version_tombstones WHERE deleted_at IS NOT NULL").Scan(&confirmed); err != nil || confirmed != 20 {
		t.Fatal("late upload was not durably reclaimed", confirmed, err)
	}
	for _, o := range append([]objectstore.Object{mpObject}, mapOrphanObjects(orphans)...) {
		_, err := admin.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(cfg.Bucket), Key: aws.String(o.Key), VersionId: aws.String(o.Version)})
		var api smithy.APIError
		if !errors.As(err, &api) || api.ErrorCode() != "NotFound" {
			t.Fatal("orphan version absence was not confirmed", err)
		}
	}
	for _, o := range []objectstore.Object{protected, neighbor, activeObject, datasetObject} {
		if err := fresh.Verify(ctx, o); err != nil {
			t.Fatal("cleanup damaged referenced or neighboring bytes", err)
		}
	}
	if err := CheckArtifactAvailability(ctx, pool, upload.ProjectID, []string{verified.Artifact.ArtifactID}); err != nil {
		t.Fatal("orphan cleanup expired verified artifact", err)
	}
	listed, err := admin.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(cfg.Bucket), Prefix: aws.String(upload.ObjectKey), MaxKeys: aws.Int32(100)})
	if err != nil || aws.ToBool(listed.IsTruncated) || len(listed.DeleteMarkers) != 4 || len(listed.Versions) != 2 {
		t.Fatal("cleanup changed neighboring versions/delete markers", err)
	}
}

func mapOrphanObjects(objects map[string]objectstore.Object) []objectstore.Object {
	result := make([]objectstore.Object, 0, len(objects))
	for _, o := range objects {
		result = append(result, o)
	}
	return result
}
