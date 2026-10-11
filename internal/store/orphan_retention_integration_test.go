//go:build integration

package store

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestOrphanRetentionSealsSingleAndMultipartTerminalAttempts(t *testing.T) {
	for _, multipart := range []bool{false, true} {
		for _, state := range []string{"FINALIZING", "FAILED", "LOST", "CANCELLED", "SUCCEEDED"} {
			t.Run(fmt.Sprintf("%s-multipart-%v", state, multipart), func(t *testing.T) {
				pool, id, r := uploadFixture(t)
				ctx := context.Background()
				if multipart {
					r.SizeBytes, r.PartSizeBytes, r.PartCount = (5<<20)+3, 5<<20, 2
				}
				declared, err := CreateUpload(ctx, pool, id, r)
				if err != nil || declared.Upload == nil {
					t.Fatal(declared, err)
				}
				upload := *declared.Upload
				switch state {
				case "FAILED":
					finishMultipartRetentionAttempt(t, pool, id, r, "OUTPUT_INVALID", "25 hours")
				case "LOST":
					if _, err := pool.Exec(ctx, "UPDATE attempts SET lease_expires_at=clock_timestamp()-interval '1 second'"); err != nil {
						t.Fatal(err)
					}
					if n, err := ReapExpiredAttempts(ctx, pool, 1); err != nil || n != 1 {
						t.Fatal(n, err)
					}
				case "CANCELLED", "SUCCEEDED":
					completion := completionRequest()
					completion.Authority = r.Authority
					if state == "CANCELLED" {
						if _, err := RequestCancellation(ctx, pool, upload.ProjectID, r.Authority.JobID); err != nil {
							t.Fatal(err)
						}
						completion.Reason, completion.Outputs = "USER_CANCELLED", nil
					} else {
						single := r
						single.RequestID, single.PartCount, single.PartSizeBytes, single.SizeBytes = uuid.NewString(), 1, 0, 3
						output, err := CreateUpload(ctx, pool, id, single)
						if err != nil || output.Upload == nil {
							t.Fatal(output, err)
						}
						verified, err := FinalizeUpload(ctx, pool, id, FinalizeUploadRequest{Authority: r.Authority, RequestID: uuid.NewString(), UploadID: output.Upload.UploadID,
							Object: ArtifactObject{Key: output.Upload.ObjectKey, Version: "verified", SizeBytes: single.SizeBytes, SHA256: single.SHA256}}, verifiedFixtureObject)
						if err != nil || verified.Artifact == nil {
							t.Fatal(verified, err)
						}
						completion.Outputs = []CompletionOutput{{Name: "result", ArtifactID: verified.Artifact.ArtifactID}}
					}
					signCompletion(t, &completion)
					if got, err := CompleteAttempt(ctx, pool, id, completion); err != nil || got.State != state {
						t.Fatal(got, err)
					}
				}
				// Age clock evidence without rewriting immutable terminal outcomes.
				if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '25 hours'"); err != nil {
					t.Fatal(err)
				}
				created, err := TombstoneOrphanUploads(ctx, pool, upload.ProjectID, 100)
				if err != nil {
					t.Fatal(err)
				}
				if state == "FINALIZING" {
					if len(created) != 0 {
						t.Fatal("active upload was sealed", created)
					}
					if _, err := pool.Exec(ctx, "INSERT INTO orphan_upload_tombstones(upload_id) VALUES($1)", upload.UploadID); err == nil {
						t.Fatal("SQL bypassed active-work protection")
					}
					return
				}
				want := 1
				if state == "SUCCEEDED" {
					want = 2
				}
				if len(created) != want {
					t.Fatal("terminal uploads were missed", created)
				}
				for _, sealed := range created {
					if sealed.RetentionSeconds != 86400 || !sealed.ExpiresAt.Equal(sealed.InactiveAt.Add(24*time.Hour)) || sealed.ExpiresAt.After(sealed.CreatedAt) {
						t.Fatal("invalid policy evidence", sealed)
					}
					versions, err := TombstoneOrphanVersions(ctx, pool, sealed.UploadID, []string{"orphan+/version=", "verified", "orphan+/version="})
					count := 2
					if sealed.ProtectedVersion == "verified" {
						count = 1
					}
					if err != nil || len(versions) != count {
						t.Fatal("unsafe per-version eligibility", versions, err)
					}
					for _, v := range versions {
						if v.ObjectKey != sealed.ObjectKey || v.Version == sealed.ProtectedVersion {
							t.Fatal("cleanup lost its immutable key/version", v)
						}
					}
					if replay, err := TombstoneOrphanVersions(ctx, pool, sealed.UploadID, []string{"orphan+/version="}); err != nil || len(replay) != 0 {
						t.Fatal("duplicate version decision", replay, err)
					}
				}
				if replay, err := TombstoneOrphanUploads(ctx, pool, upload.ProjectID, 100); err != nil || len(replay) != 0 {
					t.Fatal("duplicate upload seal", replay, err)
				}
			})
		}
	}
}

func TestOrphanRetentionProtectsVerifiedVersionAndFreezesDecisions(t *testing.T) {
	pool, id, request := artifactFixture(t)
	ctx := context.Background()
	verified, err := FinalizeUpload(ctx, pool, id, request, verifiedFixtureObject)
	if err != nil || verified.Artifact == nil {
		t.Fatal(verified, err)
	}
	completion := completionRequest()
	completion.Authority, completion.Reason, completion.Outputs = request.Authority, "OUTPUT_INVALID", nil
	signCompletion(t, &completion)
	if _, err := CompleteAttempt(ctx, pool, id, completion); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '25 hours'"); err != nil {
		t.Fatal(err)
	}
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs").Scan(&project); err != nil {
		t.Fatal(err)
	}
	sealed, err := TombstoneOrphanUploads(ctx, pool, project, 1)
	if err != nil || len(sealed) != 1 || sealed[0].ProtectedVersion != request.Object.Version {
		t.Fatal(sealed, err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO orphan_version_tombstones(upload_id,object_version) VALUES($1,$2)", request.UploadID, request.Object.Version); err == nil {
		t.Fatal("verified bytes entered orphan cleanup")
	}
	if err := CheckArtifactAvailability(ctx, pool, project, []string{verified.Artifact.ArtifactID}); err != nil {
		t.Fatal("orphan sealing expired verified artifact", err)
	}
	versions, err := TombstoneOrphanVersions(ctx, pool, request.UploadID, []string{"extra-version"})
	if err != nil || len(versions) != 1 {
		t.Fatal(versions, err)
	}
	for _, query := range []string{
		"UPDATE orphan_upload_tombstones SET protected_version='extra-version'",
		"UPDATE orphan_upload_tombstones SET retention_seconds=1",
		"DELETE FROM orphan_upload_tombstones",
		"UPDATE orphan_version_tombstones SET object_version='retargeted'",
		"UPDATE orphan_version_tombstones SET created_at=created_at-interval '1 day'",
		"DELETE FROM orphan_version_tombstones",
	} {
		if _, err := pool.Exec(ctx, query); err == nil {
			t.Fatal("cleanup authority was changed", query)
		}
	}
	policy := DefaultRetentionPolicy()
	policy.OrphanUploadSeconds = 72 * 3600
	if err := SetRetentionPolicy(ctx, pool, project, policy); err != nil {
		t.Fatal(err)
	}
	var seconds int64
	if err := pool.QueryRow(ctx, "SELECT retention_seconds FROM orphan_upload_tombstones").Scan(&seconds); err != nil || seconds != 86400 {
		t.Fatal("policy extension rewrote a sealed decision", seconds, err)
	}
	if _, err := TombstoneOrphanVersions(ctx, pool, uuid.NewString(), []string{"unknown"}); !errors.Is(err, ErrNotFound) {
		t.Fatal("unknown seal response", err)
	}
	// Even future removal of normal artifact metadata cannot reclassify its
	// verified version as an orphan; the seal retains the original exclusion.
	if _, err := pool.Exec(ctx, "DELETE FROM artifacts WHERE id=$1", verified.Artifact.ArtifactID); err != nil {
		t.Fatal(err)
	}
	if removed, err := TombstoneOrphanVersions(ctx, pool, request.UploadID, []string{request.Object.Version}); err != nil || len(removed) != 0 {
		t.Fatal("lost metadata turned verified bytes into orphan data", removed, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE orphan_version_tombstones SET deleted_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE orphan_version_tombstones SET deleted_at=NULL"); err == nil {
		t.Fatal("confirmed deletion authority regressed")
	}
}
