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
	"dispatch.local/dispatch/internal/spec"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/google/uuid"
)

func TestRealDatasetCleanupRecoversLostReplyAndPreservesRetainedVersions(t *testing.T) {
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
	pool, p, _, _, _ := datasetRemovalFixture(t)
	register := func(name string) DatasetRecord {
		t.Helper()
		u, err := CreateDatasetUpload(ctx, pool, DatasetUploadRequest{ProjectID: p.ProjectID, RequestID: uuid.NewString(), Name: name, SizeBytes: int64(archive.Len()), SHA256: hash(archive.Bytes())})
		if err != nil {
			t.Fatal(err)
		}
		o := put(u.ObjectKey, archive.Bytes())
		d, err := RegisterDataset(ctx, pool, DatasetRegistrationRequest{ProjectID: p.ProjectID, UploadID: u.ID, Version: o.Version,
			Manifest: DatasetManifest{Format: "tar.v1", Files: []DatasetFile{{Path: "data.txt", SizeBytes: 3, SHA256: hash([]byte("abc"))}}}}, objects.Verify)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	target, retained, referenced := register("remove-real"), register("keep-unreferenced"), register("keep-referenced")
	replacement := put(target.Object.Key, []byte("later unregistered version"))
	neighbor := put(target.Object.Key+"-neighbor", []byte("neighbor remains"))
	bindings, err := ResolveDatasetNames(ctx, pool, p.ProjectID, []string{referenced.Name})
	if err != nil {
		t.Fatal(err)
	}
	job, requestHash := admittedExample(t)
	job.Metadata.Project = p.Project
	job.Spec.Inputs = []spec.Input{{Dataset: referenced.Name, MountPath: "/inputs/data"}}
	queued, err := SubmitJobResolved(ctx, pool, uuid.NewString(), requestHash, job, bindings)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := RequestDatasetRemoval(ctx, pool, p, referenced.ID); !errors.Is(err, ErrDatasetInUse) {
		t.Fatal("referenced real dataset removed", err)
	}
	if _, err := RequestDatasetRemoval(ctx, pool, p, target.ID); err != nil {
		t.Fatal(err)
	}
	if batch, err := DeleteRemovedDatasets(ctx, pool, objects, "", 10); err != nil || batch.Attempted != 0 {
		t.Fatal("real cleanup bypassed grant grace", batch, err)
	}
	if err := objects.Verify(ctx, target.Object); err != nil {
		t.Fatal("grace did not preserve registered bytes", err)
	}
	ageDatasetRemovalFixture(t, pool)
	committed := false
	batch, err := DeleteRemovedDatasets(ctx, pool, deletionFunc(func(ctx context.Context, key, version string) error {
		if key != target.Object.Key || version != target.Object.Version {
			t.Fatal("cleanup selected other bytes")
		}
		if err := objects.DeleteVersion(ctx, key, version); err != nil {
			return err
		}
		committed = true
		return errors.New("injected reply loss after confirmed deletion")
	}), "", 10)
	if err != nil || !committed || batch.Failed != 1 || batch.Deleted != 0 {
		t.Fatal("lost storage reply was acknowledged", batch, err)
	}
	if replay, err := RequestDatasetRemoval(ctx, pool, p, target.ID); err != nil || replay.DeletedAt != nil {
		t.Fatal("uncertain cleanup lost pending status", replay, err)
	}
	// Reconstruct the adapter and restart with no cursor. Exact-version absence
	// must complete pending authority even though the first DELETE already ran.
	fresh, err := objectstore.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if batch, err := DeleteRemovedDatasets(ctx, pool, fresh, "", 10); err != nil || batch.Deleted != 1 {
		t.Fatal("fresh cleanup did not resolve lost reply", batch, err)
	}
	_, err = admin.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(cfg.Bucket), Key: aws.String(target.Object.Key), VersionId: aws.String(target.Object.Version)})
	var api smithy.APIError
	if !errors.As(err, &api) || api.ErrorCode() != "NotFound" {
		t.Fatal("removed version absence was not established", err)
	}
	for _, o := range []objectstore.Object{retained.Object, referenced.Object, replacement, neighbor} {
		if err := fresh.Verify(ctx, o); err != nil {
			t.Fatal("cleanup damaged a retained dataset or neighboring version", err)
		}
	}
	listed, err := admin.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(cfg.Bucket), Prefix: aws.String(target.Object.Key)})
	if err != nil || aws.ToBool(listed.IsTruncated) || len(listed.DeleteMarkers) != 0 || len(listed.Versions) != 2 {
		t.Fatal("cleanup changed unrelated versions or added delete markers", err)
	}
	if replay, err := RequestDatasetRemoval(ctx, pool, p, target.ID); err != nil || replay.DeletedAt == nil {
		t.Fatal("confirmed real deletion not exposed on replay", replay, err)
	}
	if _, err := ResolveDatasetNames(ctx, pool, p.ProjectID, []string{target.Name}); !errors.Is(err, ErrDatasetRemoved) {
		t.Fatal("physical cleanup revived admission", err)
	}
	if inputs, err := LoadJobInputs(ctx, pool, p.ProjectID, queued.ID, job.Spec.Inputs); err != nil || len(inputs) != 1 || inputs[0].Dataset.ID != referenced.ID {
		t.Fatal("cleanup changed retained input history", inputs, err)
	}
}
