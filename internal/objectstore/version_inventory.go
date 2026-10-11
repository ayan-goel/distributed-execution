package objectstore

import (
	"context"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Count data versions and delete markers together to bound XML decoding and
// leave further pages to the reconciler's durable progress and time budget.
const MaxVersionInventoryPage = 16

type ObjectVersion struct {
	Key, Version string
}

func (ObjectVersion) String() string { return "object version (redacted)" }

type VersionInventoryCursor struct {
	KeyMarker, VersionIDMarker string
}

func (VersionInventoryCursor) String() string { return "version inventory cursor (redacted)" }

type VersionInventoryPage struct {
	Versions []ObjectVersion
	Next     VersionInventoryCursor
}

func (VersionInventoryPage) String() string { return "version inventory (redacted)" }

func validVersionInventoryCursor(key string, cursor VersionInventoryCursor) bool {
	if cursor.KeyMarker == "" {
		return cursor.VersionIDMarker == ""
	}
	return validKey(cursor.KeyMarker) && strings.HasPrefix(cursor.KeyMarker, key) &&
		(cursor.VersionIDMarker == "" || validOpaque(cursor.VersionIDMarker))
}

// ListObjectVersionsForKey discovers exact-key data versions, including versions
// whose upload reply was lost. INVARIANT: inventory alone never authorizes
// deletion; database references and lifecycle retention must be checked separately.
func (s *Store) ListObjectVersionsForKey(ctx context.Context, key string, after VersionInventoryCursor, limit int) (VersionInventoryPage, error) {
	if !validKey(key) || !validVersionInventoryCursor(key, after) || limit < 1 || limit > MaxVersionInventoryPage {
		return VersionInventoryPage{}, ErrInvalid
	}
	ctx, release, err := s.slot(ctx)
	if err != nil {
		return VersionInventoryPage{}, err
	}
	defer release()
	request := &s3.ListObjectVersionsInput{Bucket: aws.String(s.bucket), Prefix: aws.String(key), MaxKeys: aws.Int32(int32(limit))}
	if after.KeyMarker != "" {
		request.KeyMarker = aws.String(after.KeyMarker)
		if after.VersionIDMarker != "" {
			request.VersionIdMarker = aws.String(after.VersionIDMarker)
		}
	}
	listed, err := s.client.ListObjectVersions(ctx, request)
	if err != nil {
		return VersionInventoryPage{}, storageError(err)
	}
	count := len(listed.Versions) + len(listed.DeleteMarkers)
	if listed.IsTruncated == nil || count > limit || len(listed.CommonPrefixes) != 0 {
		return VersionInventoryPage{}, ErrIntegrity
	}
	seen := make(map[string]bool, count)
	validEntry := func(candidateKey, version string) bool {
		identity := candidateKey + "\n" + version
		if !validKey(candidateKey) || !strings.HasPrefix(candidateKey, key) || !validOpaque(version) || seen[identity] {
			return false
		}
		seen[identity] = true
		return true
	}
	page := VersionInventoryPage{Versions: []ObjectVersion{}}
	for _, candidate := range listed.Versions {
		candidateKey, version := aws.ToString(candidate.Key), aws.ToString(candidate.VersionId)
		if !validEntry(candidateKey, version) || version == "null" {
			return VersionInventoryPage{}, ErrIntegrity
		}
		// Prefix results can include neighboring keys. Their versions never become
		// candidates for this declaration's exact immutable upload key.
		if candidateKey == key {
			page.Versions = append(page.Versions, ObjectVersion{Key: key, Version: version})
		}
	}
	for _, marker := range listed.DeleteMarkers {
		if !validEntry(aws.ToString(marker.Key), aws.ToString(marker.VersionId)) {
			return VersionInventoryPage{}, ErrIntegrity
		}
	}
	if aws.ToBool(listed.IsTruncated) {
		page.Next = VersionInventoryCursor{KeyMarker: aws.ToString(listed.NextKeyMarker), VersionIDMarker: aws.ToString(listed.NextVersionIdMarker)}
		if count == 0 || page.Next.KeyMarker == "" || !validVersionInventoryCursor(key, page.Next) || page.Next == after {
			return VersionInventoryPage{}, ErrIntegrity
		}
		// Replay opaque service positions unchanged, even on marker/neighbor-only
		// pages. A position can be the first unreturned entry, so matching it on the
		// next page is valid; only an unchanged continuation fails progress checks.
	}
	return page, nil
}
