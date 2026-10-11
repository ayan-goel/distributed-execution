package objectstore

import (
	"context"
	"errors"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

// DeleteVersion removes only a tombstoned immutable version. The caller must
// establish retention eligibility and exclude new references before calling it.
func (s *Store) DeleteVersion(ctx context.Context, key, version string) error {
	// INVARIANT: never turn an absent or null version into a key-only deletion.
	// Size admission limits do not apply to cleanup of previously stored versions.
	if !validKey(key) || !validOpaque(version) || version == "null" {
		return ErrInvalid
	}
	ctx, release, err := s.slot(ctx)
	if err != nil {
		return err
	}
	defer release()
	result, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(s.bucket), Key: aws.String(key), VersionId: aws.String(version),
	})
	if err != nil {
		if !versionAbsent(err, false) {
			return storageError(err)
		}
	} else if aws.ToBool(result.DeleteMarker) || result.VersionId != nil && aws.ToString(result.VersionId) != version {
		return ErrIntegrity
	}
	// A successful DELETE reply alone cannot seal a cleanup tombstone. Confirm
	// absence using the same exact version; outages and forbidden reads stay pending.
	_, err = s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(s.bucket), Key: aws.String(key), VersionId: aws.String(version),
	})
	if versionAbsent(err, true) {
		return nil
	}
	if err != nil {
		return storageError(err)
	}
	return ErrUnavailable
}

func versionAbsent(err error, head bool) bool {
	var api smithy.APIError
	if !errors.As(err, &api) {
		return false
	}
	// HEAD does not carry an XML error body, so the SDK names its 404 NotFound.
	// Generic DELETE errors must not hide a missing bucket or permission failure.
	return api.ErrorCode() == "NoSuchVersion" || api.ErrorCode() == "NoSuchKey" || head && api.ErrorCode() == "NotFound"
}
