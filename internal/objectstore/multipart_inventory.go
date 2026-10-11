package objectstore

import (
	"context"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Keep one inventory response within the existing bounded XML transport and
// leave subsequent pages to the reconciler's own durable progress/budget.
const MaxMultipartInventoryPage = 16

type MultipartInventoryPage struct {
	Uploads []MultipartUpload
	Next    MultipartInventoryCursor
}

func (MultipartInventoryPage) String() string { return "multipart inventory (redacted)" }

type MultipartInventoryCursor struct {
	KeyMarker, UploadIDMarker string
}

func (MultipartInventoryCursor) String() string { return "multipart inventory cursor (redacted)" }

// ListMultipartUploadsForKey discovers backend identities after ambiguous
// initialization replies. Only database lifecycle evidence can authorize aborts;
// this inventory is neither an ownership check nor evidence of job absence.
func (s *Store) ListMultipartUploadsForKey(ctx context.Context, key string, after MultipartInventoryCursor, limit int) (MultipartInventoryPage, error) {
	if !validKey(key) || after.KeyMarker != "" && (!validKey(after.KeyMarker) || !strings.HasPrefix(after.KeyMarker, key)) ||
		after.UploadIDMarker != "" && !validOpaque(after.UploadIDMarker) || after.KeyMarker != "" && after.UploadIDMarker == "" ||
		limit < 1 || limit > MaxMultipartInventoryPage {
		return MultipartInventoryPage{}, ErrInvalid
	}
	ctx, release, err := s.slot(ctx)
	if err != nil {
		return MultipartInventoryPage{}, err
	}
	defer release()
	request := &s3.ListMultipartUploadsInput{Bucket: aws.String(s.bucket), Prefix: aws.String(key), MaxUploads: aws.Int32(int32(limit))}
	if after.UploadIDMarker != "" {
		// Replay service markers unchanged. AWS returns both; SeaweedFS 4.47
		// returns only the upload marker. Neither changes the fixed key prefix.
		request.UploadIdMarker = aws.String(after.UploadIDMarker)
		if after.KeyMarker != "" {
			request.KeyMarker = aws.String(after.KeyMarker)
		}
	}
	listed, err := s.client.ListMultipartUploads(ctx, request)
	if err != nil {
		return MultipartInventoryPage{}, storageError(err)
	}
	if listed.IsTruncated == nil || len(listed.Uploads) > limit || len(listed.CommonPrefixes) != 0 {
		return MultipartInventoryPage{}, ErrIntegrity
	}
	page := MultipartInventoryPage{Uploads: []MultipartUpload{}}
	seen := make(map[string]bool, len(listed.Uploads))
	for _, upload := range listed.Uploads {
		candidateKey, id := aws.ToString(upload.Key), aws.ToString(upload.UploadId)
		identity := candidateKey + "\n" + id
		if !validKey(candidateKey) || !strings.HasPrefix(candidateKey, key) || !validOpaque(id) || seen[identity] ||
			id == after.UploadIDMarker && (after.KeyMarker == "" || candidateKey == after.KeyMarker) {
			return MultipartInventoryPage{}, ErrIntegrity
		}
		seen[identity] = true
		// S3 prefix filtering includes neighboring keys. Never return them as
		// abort candidates for this declaration's exact immutable key.
		if candidateKey == key {
			page.Uploads = append(page.Uploads, MultipartUpload{Key: key, UploadID: id})
		}
	}
	if aws.ToBool(listed.IsTruncated) {
		if len(listed.Uploads) == 0 {
			return MultipartInventoryPage{}, ErrIntegrity
		}
		last := listed.Uploads[len(listed.Uploads)-1]
		nextKey, nextID := aws.ToString(listed.NextKeyMarker), aws.ToString(listed.NextUploadIdMarker)
		if nextKey != "" && nextKey != aws.ToString(last.Key) || nextID != aws.ToString(last.UploadId) {
			return MultipartInventoryPage{}, ErrIntegrity
		}
		page.Next = MultipartInventoryCursor{KeyMarker: nextKey, UploadIDMarker: nextID}
		if page.Next == after {
			return MultipartInventoryPage{}, ErrIntegrity
		}
		// Keep scanning prefix pages even if they contain only neighboring keys.
		// Compatible backends need not share AWS's key-based ordering.
	}
	return page, nil
}
