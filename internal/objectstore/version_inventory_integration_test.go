//go:build integration

package objectstore

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/google/uuid"
)

func TestRealVersionInventoryTraversesDataAndDeleteMarkers(t *testing.T) {
	endpoint := os.Getenv("DISPATCH_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("requires scripts/test-objectstore.sh")
	}
	cfg := config(endpoint)
	cfg.AccessKey, cfg.SecretKey = os.Getenv("DISPATCH_TEST_S3_ACCESS_KEY"), os.Getenv("DISPATCH_TEST_S3_SECRET_KEY")
	store, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	ready := time.Now().Add(15 * time.Second)
	for {
		if _, err := store.client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(cfg.Bucket)}); err == nil {
			break
		}
		if time.Now().After(ready) {
			t.Fatal("isolated backend did not become ready")
		}
		time.Sleep(100 * time.Millisecond)
	}
	// Own an isolated bucket so the version/delete-marker fixture cannot change
	// another integration test's versioning settings or object history.
	cfg.Bucket = "dispatch-versions-" + uuid.NewString()
	if _, err := store.client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(cfg.Bucket)}); err != nil {
		t.Fatal(err)
	}
	store, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: aws.String(cfg.Bucket), VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}}); err != nil {
		t.Fatal(err)
	}
	put := func(key, body string) Object {
		t.Helper()
		result, err := store.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(cfg.Bucket), Key: aws.String(key), Body: strings.NewReader(body)})
		if err != nil || !validOpaque(aws.ToString(result.VersionId)) || aws.ToString(result.VersionId) == "null" {
			t.Fatal("fixture did not create an immutable data version", err)
		}
		return Object{Key: key, Version: aws.ToString(result.VersionId), Size: int64(len(body)), SHA256: checksum(body)}
	}
	const key = "outputs/result"
	want := make(map[string]Object)
	markers := make(map[string]bool)
	for i := range 18 {
		object := put(key, fmt.Sprintf("immutable data version %d", i))
		want[object.Version] = object
		if i%5 == 2 {
			result, err := store.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(cfg.Bucket), Key: aws.String(key)})
			if err != nil || !aws.ToBool(result.DeleteMarker) || !validOpaque(aws.ToString(result.VersionId)) {
				t.Fatal("fixture did not create a delete marker", err)
			}
			markers[aws.ToString(result.VersionId)] = true
		}
	}
	neighbor := put(key+"-neighbor", "neighbor bytes must survive discovery")
	if len(want) != 18 || len(markers) != 4 {
		t.Fatal("fixture version identity collision")
	}
	cfg.MaxObjectBytes = 1
	inventory, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]bool)
	after := VersionInventoryCursor{}
	pages := 0
	for {
		page, err := inventory.ListObjectVersionsForKey(ctx, key, after, 4)
		if err != nil {
			t.Fatal("bounded real inventory", err)
		}
		pages++
		for _, version := range page.Versions {
			if version.Key != key || want[version.Version].Version == "" || markers[version.Version] || seen[version.Version] {
				t.Fatal("inventory included a neighbor/marker, or repeated data")
			}
			seen[version.Version] = true
		}
		if page.Next == (VersionInventoryCursor{}) {
			break
		}
		if page.Next == after || pages >= 16 {
			t.Fatal("real continuation did not terminate")
		}
		after = page.Next
	}
	if len(seen) != len(want) || pages < 6 {
		t.Fatal("inventory lost data or ignored combined page bounds", len(seen), pages)
	}
	for _, object := range want {
		if err := store.Verify(ctx, object); err != nil {
			t.Fatal("discovery changed existing data bytes", err)
		}
	}
	if err := store.Verify(ctx, neighbor); err != nil {
		t.Fatal("discovery changed neighboring data", err)
	}
	remaining, err := store.client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(cfg.Bucket), Prefix: aws.String(key), MaxKeys: aws.Int32(100)})
	if err != nil || aws.ToBool(remaining.IsTruncated) || len(remaining.Versions) != 19 || len(remaining.DeleteMarkers) != 4 {
		t.Fatal("read-only discovery changed version/marker history", err)
	}
}
