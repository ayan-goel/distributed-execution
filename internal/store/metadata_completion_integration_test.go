//go:build integration

package store

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMetadataExpiredCompletionReplayRetainsOutcomeAndCleanupAuthority(t *testing.T) {
	for _, tc := range []struct {
		name, reason, state, reservation string
		stopped                          bool
	}{
		{"success", "", "SUCCEEDED", "released", true},
		{"failure with pending cleanup", "OUTPUT_INVALID", "FAILED", "quarantined", false},
		{"cancellation", "USER_CANCELLED", "CANCELLED", "released", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool, worker, request := completedOutputFixture(t)
			ctx := context.Background()
			var project, acquisitionID string
			if err := pool.QueryRow(ctx, `SELECT j.project_id::text,r.request_id::text FROM jobs j
				JOIN worker_requests r ON r.attempt_id=j.current_attempt_id WHERE j.id=$1`, request.Authority.JobID).Scan(&project, &acquisitionID); err != nil {
				t.Fatal(err)
			}
			request.Reason, request.Stopped = tc.reason, tc.stopped
			if tc.reason != "" {
				request.Outputs = nil
			}
			if tc.reason == "USER_CANCELLED" {
				if _, err := RequestCancellation(ctx, pool, project, request.Authority.JobID); err != nil {
					t.Fatal(err)
				}
			}
			signCompletion(t, &request)
			first, err := CompleteAttempt(ctx, pool, worker, request)
			if err != nil || first.Decision != "ACCEPTED" || first.State != tc.state {
				t.Fatal("fixture did not accept completion", first, err)
			}
			ageMetadataJobs(t, pool, []string{request.Authority.JobID}, "91 days")
			if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '91 days' WHERE id=$1", request.Authority.AttemptID); err != nil {
				t.Fatal(err)
			}
			if _, err := TombstoneExpiredArtifacts(ctx, pool, project, 100); err != nil {
				t.Fatal(err)
			}
			// Acknowledge deletion only in this disposable catalog fixture; real
			// object deletion is covered by the storage retention integration gates.
			if _, err := pool.Exec(ctx, "UPDATE artifact_tombstones SET deleted_at=clock_timestamp()"); err != nil {
				t.Fatal(err)
			}
			if _, err := SealJobMetadataExpiry(ctx, pool, project, request.Authority.JobID); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				replay, err := CompleteAttempt(ctx, pool, worker, request)
				if err != nil || replay.Decision != "ALREADY_TERMINAL" || replay.State != tc.state || len(replay.Manifest) != 0 {
					t.Fatal("expired replay returned retained payload or changed outcome", replay, err)
				}
			}
			for _, change := range []func(*CompletionRequest){
				func(r *CompletionRequest) { r.CompletionID = uuid.NewString() },
				func(r *CompletionRequest) { r.LogsComplete = !r.LogsComplete; signCompletion(t, r) },
			} {
				changed := request
				change(&changed)
				if _, err := CompleteAttempt(ctx, pool, worker, changed); !errors.Is(err, ErrConflict) {
					t.Fatal("expiry erased completion identity/digest conflict", err)
				}
			}
			spoofed := request
			spoofed.Authority.Generation++
			signCompletion(t, &spoofed)
			if result, err := CompleteAttempt(ctx, pool, worker, spoofed); err != nil || result.Decision != "FENCED" || len(result.Manifest) != 0 {
				t.Fatal("expiry bypassed authority binding", result, err)
			}
			assignment, err := AcquireWork(ctx, pool, worker, AcquisitionRequest{SessionID: request.Authority.SessionID, RequestID: acquisitionID}, AcquisitionPolicy{})
			if err != nil || assignment.Assignment != nil || assignment.Decision != "ALREADY_TERMINAL" {
				t.Fatal("expired acquisition replay revived execution", assignment, err)
			}
			var state, reservation, savedID, savedDigest string
			var cleanup bool
			var count, events int
			if err := pool.QueryRow(ctx, `SELECT a.state,a.cleanup_pending,r.state,c.completion_id::text,c.payload_digest,
				(SELECT count(*) FROM attempt_completions),(SELECT count(*) FROM job_events WHERE type='ATTEMPT_COMPLETED')
				FROM attempts a JOIN reservations r ON r.attempt_id=a.id JOIN attempt_completions c ON c.attempt_id=a.id
				WHERE a.id=$1`, request.Authority.AttemptID).Scan(&state, &cleanup, &reservation, &savedID, &savedDigest, &count, &events); err != nil ||
				state != tc.state || cleanup != !tc.stopped || reservation != tc.reservation || savedID != request.CompletionID || savedDigest != request.PayloadSHA256 || count != 1 || events != 1 {
				t.Fatal("expired replay changed durable outcome or physical cleanup", state, cleanup, reservation, savedID, savedDigest, count, events, err)
			}
			if err := RevokeWorkerCredential(ctx, pool, worker.WorkerID, worker.CredentialID); err != nil {
				t.Fatal(err)
			}
			if _, err := CompleteAttempt(ctx, pool, worker, request); !errors.Is(err, ErrUnauthorized) {
				t.Fatal("expiry bypassed credential revocation", err)
			}
		})
	}
}

func TestMetadataCompletionReplayObservesSealCommittedDuringLockWait(t *testing.T) {
	pool, worker, request := completedOutputFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if _, err := CompleteAttempt(ctx, pool, worker, request); err != nil {
		t.Fatal(err)
	}
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs WHERE id=$1", request.Authority.JobID).Scan(&project); err != nil {
		t.Fatal(err)
	}
	ageMetadataJobs(t, pool, []string{request.Authority.JobID}, "91 days")
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '91 days' WHERE id=$1", request.Authority.AttemptID); err != nil {
		t.Fatal(err)
	}
	if _, err := TombstoneExpiredArtifacts(ctx, pool, project, 100); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE artifact_tombstones SET deleted_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	sealing, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(sealing)
	// Hold the actual eligibility transaction open, so replay must wait for a
	// committed seal rather than relying on goroutine timing or a stale snapshot.
	if _, err := sealing.Exec(ctx, `INSERT INTO metadata_retention_tombstones(scope_id,project_id,job_id)
		VALUES($1,$2,$1)`, request.Authority.JobID, project); err != nil {
		t.Fatal(err)
	}
	config := pool.Config()
	app := "metadata_completion_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	config.ConnConfig.RuntimeParams["application_name"] = app
	waiting, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer waiting.Close()
	type outcome struct {
		result CompletionResult
		err    error
	}
	done := make(chan outcome, 1)
	go func() { result, err := CompleteAttempt(ctx, waiting, worker, request); done <- outcome{result, err} }()
	until := time.Now().Add(time.Second)
	for {
		var blocked bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity
			WHERE application_name=$1 AND wait_event_type='Lock' AND wait_event='advisory')`, app).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		if time.Now().After(until) {
			t.Fatal("replay did not wait for the eligibility transaction")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := sealing.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-done:
		if got.err != nil || got.result.Decision != "ALREADY_TERMINAL" || got.result.State != "SUCCEEDED" || len(got.result.Manifest) != 0 {
			t.Fatal("replay missed a seal committed while waiting", got)
		}
	case <-ctx.Done():
		t.Fatal("replay did not finish after seal commit", ctx.Err())
	}
}
