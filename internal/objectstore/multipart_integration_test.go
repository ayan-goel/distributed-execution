//go:build integration

package objectstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/google/uuid"
)

type lostMultipartReply struct{ base http.RoundTripper }

type lostMultipartInitializationReply struct {
	base http.RoundTripper
	lost *atomic.Int32
}

func (t lostMultipartInitializationReply) RoundTrip(r *http.Request) (*http.Response, error) {
	response, err := t.base.RoundTrip(r)
	if err == nil && response.StatusCode == http.StatusOK && r.Method == "POST" && r.URL.Query().Has("uploads") {
		// Lose only a committed initialization response, leaving a real backend
		// upload that has no returned identity in the coordinator.
		_, _ = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
		t.lost.Add(1)
		return nil, errors.New("injected initialization reply loss")
	}
	return response, err
}

func (t lostMultipartReply) RoundTrip(r *http.Request) (*http.Response, error) {
	response, err := t.base.RoundTrip(r)
	if err == nil && r.Method == "POST" && r.URL.Query().Get("uploadId") != "" {
		// Consume the completed response before losing it, so the fault is after
		// storage commits rather than an uncertain pre-request disconnect.
		_, _ = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
		return nil, errors.New("injected completion reply loss")
	}
	return response, err
}

func TestRealMultipartStorageVersionsIntegrityAndScopedAbort(t *testing.T) {
	endpoint := os.Getenv("DISPATCH_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("requires scripts/test-objectstore.sh")
	}
	cfg := config(endpoint)
	cfg.MaxObjectBytes = 16 << 20
	cfg.AccessKey, cfg.SecretKey = os.Getenv("DISPATCH_TEST_S3_ACCESS_KEY"), os.Getenv("DISPATCH_TEST_S3_SECRET_KEY")
	store, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	ready := time.Now().Add(15 * time.Second)
	for {
		if _, err := store.client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(cfg.Bucket)}); err == nil {
			break
		}
		if time.Now().After(ready) {
			t.Fatal("isolated backend not ready")
		}
		time.Sleep(100 * time.Millisecond)
	}
	// This test owns a fresh bucket; versioning changes never affect other tests.
	cfg.Bucket = "dispatch-multipart-" + uuid.NewString()
	if _, err := store.client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(cfg.Bucket)}); err != nil {
		t.Fatal("create isolated multipart bucket", err)
	}
	store, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: aws.String(cfg.Bucket), VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}}); err != nil {
		t.Fatal(err)
	}
	put := func(grant Grant, body []byte) (int, string) {
		t.Helper()
		r, err := http.NewRequestWithContext(ctx, grant.Method, grant.URL, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		r.Header = grant.Headers.Clone()
		response, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal("scoped part transfer failed")
		}
		defer response.Body.Close()
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 65536))
		return response.StatusCode, response.Header.Get("ETag")
	}
	hash := func(body []byte) string { sum := sha256.Sum256(body); return hex.EncodeToString(sum[:]) }
	key := "outputs/multipart-result"
	body := append(bytes.Repeat([]byte("a"), int(MinMultipartPartBytes)), []byte("last part")...)
	var originalUpload MultipartUpload
	var originalInitialization string
	uploadBody := func(body []byte) Object {
		t.Helper()
		initialization := uuid.NewString()
		upload, err := store.BeginIdentifiedMultipart(ctx, key, int64(len(body)), MinMultipartPartBytes, initialization)
		if err != nil {
			t.Fatal("begin multipart", err)
		}
		t.Cleanup(func() {
			if err := store.AbortMultipart(context.Background(), upload); err != nil {
				t.Error("scoped upload cleanup", err)
			}
		})
		var parts []CompletedPart
		for start, number := int64(0), int32(1); start < int64(len(body)); start, number = start+upload.PartSize, number+1 {
			part := body[start:min(start+upload.PartSize, int64(len(body)))]
			grant, err := store.PresignPart(ctx, upload, number, hash(part), time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			if number == 2 {
				tampered := bytes.Clone(part)
				tampered[0] ^= 1
				if status, _ := put(grant, tampered); status != 400 {
					t.Fatal("part checksum tampering was not rejected", status)
				}
			}
			status, etag := put(grant, part)
			if status != 200 || etag == "" {
				t.Fatalf("multipart part %d failed: %d", number, status)
			}
			parts = append(parts, CompletedPart{Number: number, ETag: etag, SHA256: hash(part)})
		}
		originalClient := store.client
		options := originalClient.Options()
		httpClient := *options.HTTPClient.(*http.Client)
		httpClient.Transport = lostMultipartReply{base: httpClient.Transport}
		options.HTTPClient = &httpClient
		store.client = s3.New(options)
		_, err = store.CompleteMultipart(ctx, upload, parts)
		store.client = originalClient
		if !errors.Is(err, ErrUnavailable) {
			t.Fatal("completion reply loss did not surface", err)
		}
		// Reconstruct the adapter to prove recovery uses storage identity rather
		// than a remembered completion response or an in-memory version cache.
		fresh, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		version, err := fresh.RecoverMultipartVersion(ctx, upload, initialization)
		if err != nil {
			t.Fatal("recover completed multipart version", err)
		}
		if originalInitialization == "" {
			originalUpload, originalInitialization = upload, initialization
		}
		object := Object{Key: key, Version: version, Size: int64(len(body)), SHA256: hash(body)}
		if err := store.Verify(ctx, object); err != nil {
			t.Fatal("verify full multipart content", err)
		}
		return object
	}
	original := uploadBody(body)
	body[0] = 'b'
	replacement := uploadBody(body)
	if original.Version == replacement.Version {
		t.Fatal("multipart overwrite reused version")
	}
	if recovered, err := store.RecoverMultipartVersion(ctx, originalUpload, originalInitialization); err != nil || recovered != original.Version {
		t.Fatal("recovery substituted the latest overwrite", err)
	}
	if err := store.Verify(ctx, original); err != nil {
		t.Fatal("multipart overwrite changed original", err)
	}
	wrong := original
	wrong.SHA256 = replacement.SHA256
	if err := store.Verify(ctx, wrong); !errors.Is(err, ErrIntegrity) {
		t.Fatal("multipart ETag bypassed SHA-256 verification", err)
	}
	abandoned, err := store.BeginMultipart(ctx, key, int64(len(body)), MinMultipartPartBytes)
	if err != nil {
		t.Fatal(err)
	}
	grant, err := store.PresignPart(ctx, abandoned, 1, hash(body[:MinMultipartPartBytes]), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if status, _ := put(grant, body[:MinMultipartPartBytes]); status != 200 {
		t.Fatal("abandoned part upload failed", status)
	}
	protected, err := store.BeginMultipart(ctx, key, int64(len(body)), MinMultipartPartBytes)
	if err != nil {
		t.Fatal(err)
	}
	neighbor, err := store.BeginMultipart(ctx, key+"-neighbor", int64(len(body)), MinMultipartPartBytes)
	if err != nil {
		t.Fatal(err)
	}
	for _, upload := range []MultipartUpload{protected, neighbor} {
		t.Cleanup(func() {
			if err := store.AbortMultipart(context.Background(), upload); err != nil {
				t.Error("protected fixture cleanup", err)
			}
		})
	}
	originalClient := store.client
	options := originalClient.Options()
	httpClient := *options.HTTPClient.(*http.Client)
	var lost atomic.Int32
	httpClient.Transport = lostMultipartInitializationReply{base: httpClient.Transport, lost: &lost}
	options.HTTPClient = &httpClient
	store.client = s3.New(options)
	_, err = store.BeginIdentifiedMultipart(ctx, key, int64(len(body)), MinMultipartPartBytes, uuid.NewString())
	store.client = originalClient
	if !errors.Is(err, ErrUnavailable) || lost.Load() != 1 {
		t.Fatal("committed initialization reply was not lost", err, lost.Load())
	}
	cfg.MaxObjectBytes = 1024
	reducedStore, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	inventory := func(key string) []MultipartUpload {
		t.Helper()
		var discovered []MultipartUpload
		after := MultipartInventoryCursor{}
		for pages := 0; ; pages++ {
			if pages == 4 {
				t.Fatal("inventory did not terminate within fixture bound")
			}
			// Reconstruct between pages to prove markers do not depend on an
			// in-memory SDK paginator or an initialization response cache.
			fresh, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			page, err := fresh.ListMultipartUploadsForKey(ctx, key, after, 2)
			if err != nil {
				t.Fatal("exact-key multipart discovery", err)
			}
			discovered = append(discovered, page.Uploads...)
			after = page.Next
			if after.UploadIDMarker == "" {
				return discovered
			}
		}
	}
	discovered := inventory(key)
	seen := map[string]bool{}
	var unknown MultipartUpload
	for _, upload := range discovered {
		if upload.Key != key || seen[upload.UploadID] || upload.UploadID == neighbor.UploadID {
			t.Fatal("inventory crossed key scope or duplicated identity")
		}
		seen[upload.UploadID] = true
		if upload.UploadID != protected.UploadID && upload.UploadID != abandoned.UploadID {
			unknown = upload
		}
	}
	if len(discovered) != 3 || !seen[protected.UploadID] || !seen[abandoned.UploadID] || unknown.UploadID == "" {
		t.Fatal("inventory lost an ambiguous initialization or included completed objects")
	}
	if err := reducedStore.AbortMultipart(ctx, unknown); err != nil {
		t.Fatal("abort discovered unbound fixture", err)
	}
	for range 2 {
		if err := reducedStore.AbortMultipart(ctx, abandoned); err != nil {
			t.Fatal("replayed scoped abort", err)
		}
	}
	if status, _ := put(grant, body[:MinMultipartPartBytes]); status != 404 {
		t.Fatal("aborted part capability still accepted", status)
	}
	if err := store.Verify(ctx, original); err != nil {
		t.Fatal("abort deleted completed version", err)
	}
	if err := store.Verify(ctx, replacement); err != nil {
		t.Fatal("abort deleted replacement version", err)
	}
	remaining := inventory(key)
	if len(remaining) != 1 || remaining[0].UploadID != protected.UploadID {
		t.Fatal("scoped cleanup changed protected same-key upload")
	}
	other := inventory(neighbor.Key)
	if len(other) != 1 || other[0].UploadID != neighbor.UploadID {
		t.Fatal("scoped cleanup changed neighboring upload")
	}
	t.Log("two completed versions and protected uploads survive paged discovery and scoped abort of a lost initialization")
}
