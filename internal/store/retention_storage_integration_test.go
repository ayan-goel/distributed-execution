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
	"github.com/google/uuid"
)

func TestRealArtifactCleanupPreservesOtherVersionsAndDatasets(t *testing.T) {
	endpoint := os.Getenv("DISPATCH_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("requires combined disposable storage and PostgreSQL fixtures")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cfg := objectstore.Config{Endpoint: endpoint, Region: "us-east-1", Bucket: "dispatch-test", AccessKey: os.Getenv("DISPATCH_TEST_S3_ACCESS_KEY"), SecretKey: os.Getenv("DISPATCH_TEST_S3_SECRET_KEY"), AllowLoopbackHTTP: true}
	objects, err := objectstore.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	admin := s3.New(s3.Options{BaseEndpoint: aws.String(endpoint), Region: cfg.Region, UsePathStyle: true, Credentials: credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, ""), Retryer: aws.NopRetryer{}, HTTPClient: &http.Client{Timeout: 5 * time.Second}})
	ready := time.Now().Add(15 * time.Second)
	for {
		_, err := admin.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: aws.String(cfg.Bucket), VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}})
		if err == nil {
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
		result, err := admin.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(cfg.Bucket), Key: aws.String(key), Body: bytes.NewReader(body), ContentLength: aws.Int64(int64(len(body)))})
		if err != nil || aws.ToString(result.VersionId) == "" || aws.ToString(result.VersionId) == "null" {
			t.Fatal("fixture did not upload an immutable version", err)
		}
		return objectstore.Object{Key: key, Version: aws.ToString(result.VersionId), Size: int64(len(body)), SHA256: hash(body)}
	}
	pool, worker, request := uploadFixture(t)
	body := []byte("accepted retention output")
	request.SizeBytes, request.SHA256 = int64(len(body)), hash(body)
	declaration, err := CreateUpload(ctx, pool, worker, request)
	if err != nil || declaration.Upload == nil {
		t.Fatal(declaration, err)
	}
	original := put(declaration.Upload.ObjectKey, body)
	replacement := put(original.Key, []byte("a different latest version"))
	verified, err := FinalizeUpload(ctx, pool, worker, FinalizeUploadRequest{Authority: request.Authority, RequestID: uuid.NewString(), UploadID: declaration.Upload.UploadID,
		Object: ArtifactObject{Key: original.Key, Version: original.Version, SizeBytes: original.Size, SHA256: original.SHA256}},
		func(ctx context.Context, o ArtifactObject) error {
			return objects.Verify(ctx, objectstore.Object{Key: o.Key, Version: o.Version, Size: o.SizeBytes, SHA256: o.SHA256})
		})
	if err != nil || verified.Artifact == nil {
		t.Fatal(verified, err)
	}
	completion := completionRequest()
	completion.Authority = request.Authority
	completion.Outputs = []CompletionOutput{{Name: "result", ArtifactID: verified.Artifact.ArtifactID}}
	signCompletion(t, &completion)
	if result, err := CompleteAttempt(ctx, pool, worker, completion); err != nil || result.State != "SUCCEEDED" {
		t.Fatal(result, err)
	}
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs WHERE id=$1", request.Authority.JobID).Scan(&project); err != nil {
		t.Fatal(err)
	}
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	if err := writer.WriteHeader(&tar.Header{Name: "data.txt", Mode: 0600, Size: 3}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	input, err := CreateDatasetUpload(ctx, pool, DatasetUploadRequest{ProjectID: project, RequestID: uuid.NewString(), Name: "retained-input", SizeBytes: int64(archive.Len()), SHA256: hash(archive.Bytes())})
	if err != nil {
		t.Fatal(err)
	}
	inputObject := put(input.ObjectKey, archive.Bytes())
	if _, err := RegisterDataset(ctx, pool, DatasetRegistrationRequest{ProjectID: project, UploadID: input.ID, Version: inputObject.Version,
		Manifest: DatasetManifest{Format: "tar.v1", Files: []DatasetFile{{Path: "data.txt", SizeBytes: 3, SHA256: hash([]byte("abc"))}}}}, objects.Verify); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '31 days' WHERE id=$1", request.Authority.AttemptID); err != nil {
		t.Fatal(err)
	}
	if targets, err := TombstoneExpiredArtifacts(ctx, pool, project, 10); err != nil || len(targets) != 1 || targets[0].Object.Version != original.Version {
		t.Fatal("cleanup chose a noncanonical version", targets, err)
	}
	if batch, err := DeleteTombstonedArtifacts(ctx, pool, objects, "", 10); err != nil || batch.Attempted != 0 {
		t.Fatal("real cleanup bypassed grant grace", batch, err)
	}
	if err := objects.Verify(ctx, original); err != nil {
		t.Fatal("grace window did not preserve accepted bytes", err)
	}
	ageCleanupFixture(t, pool)
	// Commit real deletion but suppress its acknowledgement. Reconstructing the
	// adapter and runner must resolve the same durable identity without latest reads.
	committed := false
	if batch, err := DeleteTombstonedArtifacts(ctx, pool, deletionFunc(func(ctx context.Context, key, version string) error {
		if err := objects.DeleteVersion(ctx, key, version); err != nil {
			return err
		}
		committed = true
		return errors.New("injected lost deletion acknowledgement")
	}), "", 10); err != nil || !committed || batch.Failed != 1 || batch.Deleted != 0 {
		t.Fatal("uncertain deletion acknowledged", batch, err)
	}
	fresh, err := objectstore.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if batch, err := DeleteTombstonedArtifacts(ctx, pool, fresh, "", 10); err != nil || batch.Deleted != 1 {
		t.Fatal("real cleanup replay did not finish", batch, err)
	}
	if err := fresh.Verify(ctx, original); err == nil {
		t.Fatal("expired exact version remained readable")
	}
	for _, survivor := range []objectstore.Object{replacement, inputObject} {
		if err := fresh.Verify(ctx, survivor); err != nil {
			t.Fatal("cleanup damaged another version or registered dataset", err)
		}
	}
	versions, err := admin.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(cfg.Bucket), Prefix: aws.String(original.Key)})
	if err != nil || aws.ToBool(versions.IsTruncated) || len(versions.DeleteMarkers) != 0 || len(versions.Versions) != 1 || aws.ToString(versions.Versions[0].VersionId) != replacement.Version {
		t.Fatal("cleanup changed unrelated versions or created a delete marker", err)
	}
	job, err := GetJob(ctx, pool, project, request.Authority.JobID)
	if err != nil || job.State != "SUCCEEDED" || len(job.AcceptedManifest) == 0 {
		t.Fatal("storage cleanup erased accepted history", job, err)
	}
	if err := CheckArtifactAvailability(ctx, pool, project, []string{verified.Artifact.ArtifactID}); !errors.Is(err, ErrArtifactExpired) {
		t.Fatal("completed cleanup revived download availability", err)
	}
	t.Log("real cleanup recovered lost acknowledgement, removed only the tombstoned version, and preserved registered dataset bytes and accepted history")
}
