//go:build integration

package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func multipartRetentionFixture(t *testing.T, bound bool) (*pgxpool.Pool, WorkerIdentity, UploadRequest, UploadRecord) {
	t.Helper()
	pool, id, request := uploadFixture(t)
	request.SizeBytes, request.PartSizeBytes, request.PartCount = (5<<20)+3, 5<<20, 2
	var result UploadResult
	var err error
	if bound {
		result, err = BindMultipartUpload(context.Background(), pool, id, request, "bound-backend")
	} else {
		result, err = CreateUpload(context.Background(), pool, id, request)
	}
	if err != nil || result.Upload == nil {
		t.Fatal(result, err)
	}
	return pool, id, request, *result.Upload
}

func finishMultipartRetentionAttempt(t *testing.T, pool *pgxpool.Pool, id WorkerIdentity, request UploadRequest, reason, age string) {
	t.Helper()
	completion := completionRequest()
	completion.Authority, completion.Reason, completion.Outputs = request.Authority, reason, nil
	signCompletion(t, &completion)
	if result, err := CompleteAttempt(context.Background(), pool, id, completion); err != nil || result.State != "FAILED" {
		t.Fatal(result, err)
	}
	if _, err := pool.Exec(context.Background(), "UPDATE attempts SET finished_at=clock_timestamp()-$1::interval WHERE id=$2", age, request.Authority.AttemptID); err != nil {
		t.Fatal(err)
	}
}

func TestMultipartRetentionEligibilityAndImmutableIdentity(t *testing.T) {
	for _, test := range []struct {
		state, age string
		bound      bool
		eligible   bool
	}{
		{"FINALIZING", "100 days", true, false},
		{"FAILED", "23 hours", true, false},
		{"FAILED", "25 hours", true, true},
		{"FAILED", "25 hours", false, true},
		{"LOST", "25 hours", true, true},
		{"CANCELLED", "25 hours", true, true},
		{"SUCCEEDED", "25 hours", true, true},
	} {
		t.Run(fmt.Sprintf("%s-%s-bound-%v", test.state, test.age, test.bound), func(t *testing.T) {
			pool, id, request, upload := multipartRetentionFixture(t, test.bound)
			ctx := context.Background()
			var retainedArtifact string
			switch test.state {
			case "FAILED":
				finishMultipartRetentionAttempt(t, pool, id, request, "OUTPUT_INVALID", test.age)
			case "LOST":
				if _, err := pool.Exec(ctx, "UPDATE attempts SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", request.Authority.AttemptID); err != nil {
					t.Fatal(err)
				}
				if count, err := ReapExpiredAttempts(ctx, pool, 1); err != nil || count != 1 {
					t.Fatal(count, err)
				}
			case "CANCELLED", "SUCCEEDED":
				completion := completionRequest()
				completion.Authority = request.Authority
				if test.state == "CANCELLED" {
					if _, err := RequestCancellation(ctx, pool, upload.ProjectID, request.Authority.JobID); err != nil {
						t.Fatal(err)
					}
					completion.Reason, completion.Outputs = "USER_CANCELLED", nil
				} else {
					single := request
					single.RequestID, single.PartCount, single.PartSizeBytes, single.SizeBytes = uuid.NewString(), 1, 0, 3
					declared, err := CreateUpload(ctx, pool, id, single)
					if err != nil || declared.Upload == nil {
						t.Fatal(declared, err)
					}
					verified, err := FinalizeUpload(ctx, pool, id, FinalizeUploadRequest{
						Authority: single.Authority, RequestID: uuid.NewString(), UploadID: declared.Upload.UploadID,
						Object: ArtifactObject{Key: declared.Upload.ObjectKey, Version: "retained-version", SizeBytes: single.SizeBytes, SHA256: single.SHA256},
					}, verifiedFixtureObject)
					if err != nil || verified.Artifact == nil {
						t.Fatal(verified, err)
					}
					retainedArtifact = verified.Artifact.ArtifactID
					completion.Outputs = []CompletionOutput{{Name: "result", ArtifactID: retainedArtifact}}
				}
				signCompletion(t, &completion)
				if result, err := CompleteAttempt(ctx, pool, id, completion); err != nil || result.State != test.state {
					t.Fatal(result, err)
				}
			}
			// Age only the test clock evidence; terminal outcomes must be reached
			// through lifecycle APIs because the database forbids rewriting them.
			if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-$1::interval WHERE id=$2", test.age, request.Authority.AttemptID); err != nil {
				t.Fatal(err)
			}
			created, err := TombstoneAbandonedMultipartUploads(ctx, pool, upload.ProjectID, 10)
			want := 0
			if test.eligible {
				want = 1
			}
			if err != nil || len(created) != want {
				t.Fatal("unsafe multipart eligibility", created, err)
			}
			if !test.eligible {
				if _, err := pool.Exec(ctx, "INSERT INTO multipart_cleanup_tombstones(upload_id) VALUES($1)", upload.UploadID); err == nil {
					t.Fatal("direct SQL bypassed eligibility")
				}
				return
			}
			saved := created[0]
			if retainedArtifact != "" {
				if err := CheckArtifactAvailability(ctx, pool, upload.ProjectID, []string{retainedArtifact}); err != nil {
					t.Fatal("abort eligibility expired an accepted artifact", err)
				}
			}
			if saved.UploadID != upload.UploadID || saved.ObjectKey != upload.ObjectKey || saved.InitializationID != upload.InitializationID || saved.BackendUploadID != upload.BackendUploadID || saved.RetentionSeconds != 86400 || saved.ExpiresAt.After(saved.CreatedAt) || !saved.ExpiresAt.Equal(saved.InactiveAt.Add(24*time.Hour)) {
				t.Fatal("cleanup identity was not frozen", saved)
			}
			if again, err := TombstoneAbandonedMultipartUploads(ctx, pool, upload.ProjectID, 10); err != nil || len(again) != 0 {
				t.Fatal("cleanup decision was duplicated", again, err)
			}
			for _, query := range []string{
				"UPDATE multipart_cleanup_tombstones SET expires_at=expires_at-interval '1 day'",
				"UPDATE multipart_cleanup_tombstones SET backend_upload_id='replacement'",
				"DELETE FROM multipart_cleanup_tombstones",
			} {
				if _, err := pool.Exec(ctx, query); err == nil {
					t.Fatal("durable cleanup identity changed", query)
				}
			}
			if !test.bound {
				if _, err := pool.Exec(ctx, "UPDATE artifact_multipart_uploads SET backend_upload_id='late-binding' WHERE upload_id=$1", upload.UploadID); err == nil {
					t.Fatal("cleanup declaration acquired a late winning binding")
				}
			}
			if replay, err := BindMultipartUpload(ctx, pool, id, request, "late-binding"); err != nil || replay.Decision != "ALREADY_TERMINAL" || replay.Upload != nil {
				t.Fatal("late worker obtained upload authority", replay, err)
			}
		})
	}
}

func TestMultipartRetentionProtectsReplacementWorkAndSinglePartUploads(t *testing.T) {
	pool, id, request, upload := multipartRetentionFixture(t, false)
	ctx := context.Background()
	finishMultipartRetentionAttempt(t, pool, id, request, "TRANSFER_FAILED", "25 hours")
	if _, err := pool.Exec(ctx, "UPDATE jobs SET next_eligible_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	next, err := AcquireWork(ctx, pool, id, AcquisitionRequest{SessionID: request.Authority.SessionID, RequestID: uuid.NewString()}, AcquisitionPolicy{})
	if err != nil || next.Assignment == nil {
		t.Fatal(next, err)
	}
	finalizeUploadFixture(t, pool, id, next.Assignment.Authority)
	replacement := request
	replacement.Authority, replacement.RequestID = next.Assignment.Authority, uuid.NewString()
	active, err := BindMultipartUpload(ctx, pool, id, replacement, "replacement-backend")
	if err != nil || active.Upload == nil {
		t.Fatal(active, err)
	}
	single := replacement
	single.RequestID, single.PartCount, single.PartSizeBytes = uuid.NewString(), 1, 0
	singleResult, err := CreateUpload(ctx, pool, id, single)
	if err != nil || singleResult.Upload == nil {
		t.Fatal(singleResult, err)
	}
	created, err := TombstoneAbandonedMultipartUploads(ctx, pool, upload.ProjectID, 100)
	if err != nil || len(created) != 1 || created[0].UploadID != upload.UploadID {
		t.Fatal("replacement work or old cleanup was lost", created, err)
	}
	for _, protected := range []string{active.Upload.UploadID, singleResult.Upload.UploadID} {
		if _, err := pool.Exec(ctx, "INSERT INTO multipart_cleanup_tombstones(upload_id) VALUES($1)", protected); err == nil {
			t.Fatal("protected upload became an abort target")
		}
	}
}

func TestMultipartRetentionBatchBoundsConcurrencyAndProjectIsolation(t *testing.T) {
	pool, id, request, upload := multipartRetentionFixture(t, true)
	ctx := context.Background()
	for range 2 {
		next := request
		next.RequestID = uuid.NewString()
		if result, err := CreateUpload(ctx, pool, id, next); err != nil || result.Upload == nil {
			t.Fatal(result, err)
		}
	}
	finishMultipartRetentionAttempt(t, pool, id, request, "OUTPUT_INVALID", "25 hours")
	var foreign string
	if err := pool.QueryRow(ctx, "INSERT INTO projects(name,cpu_quota,memory_quota_mib,concurrency_quota) VALUES('foreign',1000,1024,1) RETURNING id::text").Scan(&foreign); err != nil {
		t.Fatal(err)
	}
	if created, err := TombstoneAbandonedMultipartUploads(ctx, pool, foreign, 100); err != nil || len(created) != 0 {
		t.Fatal("cleanup crossed project scope", created, err)
	}
	if _, err := TombstoneAbandonedMultipartUploads(ctx, pool, uuid.NewString(), 1); !errors.Is(err, ErrNotFound) {
		t.Fatal("unknown project response", err)
	}
	var wg sync.WaitGroup
	failures := make(chan error, 8)
	counts := make(chan int, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			created, err := TombstoneAbandonedMultipartUploads(ctx, pool, upload.ProjectID, 1)
			counts <- len(created)
			failures <- err
		}()
	}
	wg.Wait()
	close(counts)
	close(failures)
	total := 0
	for count := range counts {
		if count > 1 {
			t.Fatal("batch limit exceeded", count)
		}
		total += count
	}
	for err := range failures {
		if err != nil {
			t.Fatal(err)
		}
	}
	if total != 3 {
		t.Fatal("concurrent cleanup duplicated or lost decisions", total)
	}
}
