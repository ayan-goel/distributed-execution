//go:build integration

package store

import (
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

func TestRealMultipartCleanupRecoversUnknownAndLateUploads(t *testing.T) {
	endpoint := os.Getenv("DISPATCH_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("requires combined disposable storage and PostgreSQL fixtures")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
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
			t.Fatal("storage fixture did not become ready")
		}
		time.Sleep(100 * time.Millisecond)
	}
	pool, worker, request, upload := multipartRetentionFixture(t, false)
	begin := func(key, initializationID string) objectstore.MultipartUpload {
		t.Helper()
		u, err := objects.BeginIdentifiedMultipart(ctx, key, request.SizeBytes, request.PartSizeBytes, initializationID)
		if err != nil {
			t.Fatal(err)
		}
		// Materialize a real backend part so cleanup proves byte-bearing uploads
		// are reclaimed, not just empty initialization metadata.
		body := bytes.Repeat([]byte("x"), 5<<20)
		if _, err := admin.UploadPart(ctx, &s3.UploadPartInput{Bucket: aws.String(cfg.Bucket), Key: aws.String(key), UploadId: aws.String(u.UploadID), PartNumber: aws.Int32(1), Body: bytes.NewReader(body), ContentLength: aws.Int64(int64(len(body)))}); err != nil {
			t.Fatal(err)
		}
		return u
	}
	unknown := begin(upload.ObjectKey, upload.InitializationID)
	neighbor := begin(upload.ObjectKey+"-neighbor", uuid.NewString())
	abandoned := map[string]bool{unknown.UploadID: true}
	for range 17 {
		u, err := objects.BeginIdentifiedMultipart(ctx, upload.ObjectKey, request.SizeBytes, request.PartSizeBytes, upload.InitializationID)
		if err != nil {
			t.Fatal(err)
		}
		abandoned[u.UploadID] = true
	}
	put := func(body []byte) objectstore.Object {
		t.Helper()
		r, err := admin.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(cfg.Bucket), Key: aws.String(upload.ObjectKey), Body: bytes.NewReader(body), ContentLength: aws.Int64(int64(len(body)))})
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(body)
		return objectstore.Object{Key: upload.ObjectKey, Version: aws.ToString(r.VersionId), Size: int64(len(body)), SHA256: hex.EncodeToString(sum[:])}
	}
	versions := []objectstore.Object{put([]byte("first completed version")), put([]byte("second completed version"))}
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
	declared, err := CreateUpload(ctx, pool, worker, replacement)
	if err != nil || declared.Upload == nil {
		t.Fatal(declared, err)
	}
	active := begin(declared.Upload.ObjectKey, declared.Upload.InitializationID)
	if bound, err := BindMultipartUpload(ctx, pool, worker, replacement, active.UploadID); err != nil || bound.Upload == nil {
		t.Fatal(bound, err)
	}
	if created, err := TombstoneAbandonedMultipartUploads(ctx, pool, upload.ProjectID, 10); err != nil || len(created) != 1 || created[0].BackendUploadID != "" {
		t.Fatal("unknown or active identity classified incorrectly", created, err)
	}
	committedAborts := 0
	wrapped := multipartCleanupStorage{
		list: objects.ListMultipartUploadsForKey,
		abort: func(ctx context.Context, u objectstore.MultipartUpload) error {
			if u.Key != upload.ObjectKey || !abandoned[u.UploadID] {
				t.Fatal("cleanup targeted protected upload")
			}
			if err := objects.AbortMultipart(ctx, u); err != nil {
				return err
			}
			committedAborts++
			return errors.New("injected lost abort acknowledgement")
		},
	}
	if batch, err := ReconcileMultipartCleanup(ctx, pool, wrapped, "", 10); err != nil || batch.Scanned != 1 || batch.Attempted < 15 || batch.Attempted > 16 || batch.Aborted != 0 || batch.Failed != batch.Attempted || committedAborts != batch.Attempted {
		t.Fatal("uncertain real abort was acknowledged", batch, err)
	}
	fresh, err := objectstore.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// The saved continuation can point at an upload just aborted on the prior
	// page. Resume it unchanged and drain all durable candidates across pages.
	for range 4 {
		if _, err := ReconcileMultipartCleanup(ctx, pool, fresh, "", 10); err != nil {
			t.Fatal("restart failed exact abort replay", err)
		}
	}
	var confirmed int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM multipart_cleanup_aborts WHERE confirmed_at IS NOT NULL").Scan(&confirmed); err != nil || confirmed != len(abandoned) {
		t.Fatal("pagination lost an abandoned identity", confirmed, err)
	}
	late := begin(upload.ObjectKey, upload.InitializationID)
	if _, err := pool.Exec(ctx, "UPDATE multipart_cleanup_scans SET next_scan_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	if batch, err := ReconcileMultipartCleanup(ctx, pool, fresh, "", 10); err != nil || batch.Aborted != 1 {
		t.Fatal("late backend initialization escaped reconciliation", batch, err)
	}
	abandoned[late.UploadID] = true
	for backendID := range abandoned {
		_, err := admin.ListParts(ctx, &s3.ListPartsInput{Bucket: aws.String(cfg.Bucket), Key: aws.String(upload.ObjectKey), UploadId: aws.String(backendID)})
		var gone smithy.APIError
		if !errors.As(err, &gone) || gone.ErrorCode() != "NoSuchUpload" {
			t.Fatal("abandoned upload remained after confirmed abort", err)
		}
	}
	for _, u := range []objectstore.MultipartUpload{active, neighbor} {
		r, err := admin.ListParts(ctx, &s3.ListPartsInput{Bucket: aws.String(cfg.Bucket), Key: aws.String(u.Key), UploadId: aws.String(u.UploadID)})
		if err != nil || len(r.Parts) != 1 {
			t.Fatal("cleanup damaged active or neighboring parts", err)
		}
	}
	for _, v := range versions {
		if err := fresh.Verify(ctx, v); err != nil {
			t.Fatal("multipart abort damaged completed version bytes", err)
		}
	}
	t.Log("real cleanup reclaimed unknown and late byte-bearing uploads, recovered a lost abort reply, and preserved active/neighboring uploads and both completed versions")
}
