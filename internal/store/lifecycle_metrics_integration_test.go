//go:build integration

package store

import (
	"context"
	"sync"
	"testing"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func lifecycleCounts(t *testing.T, pool *pgxpool.Pool) PlatformSnapshot {
	t.Helper()
	s, err := ReadPlatformSnapshot(context.Background(), pool)
	if err != nil || s.LifecycleSince.IsZero() {
		t.Fatal("missing lifecycle snapshot", s, err)
	}
	return s
}

func TestLifecycleCountersCompletionReplayAndRetry(t *testing.T) {
	for _, reason := range []string{"", "TRANSFER_FAILED", "OUTPUT_INVALID"} {
		t.Run(reason, func(t *testing.T) {
			pool, worker, request := completedOutputFixture(t)
			request.Reason = reason
			if reason != "" {
				request.Outputs = nil
			}
			signCompletion(t, &request)
			var wg sync.WaitGroup
			failures := make(chan error, 16)
			for range 16 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					_, err := CompleteAttempt(context.Background(), pool, worker, request)
					failures <- err
				}()
			}
			wg.Wait()
			close(failures)
			for err := range failures {
				if err != nil {
					t.Fatal(err)
				}
			}
			label := reason
			if label == "" {
				label = "NONE"
			}
			s := lifecycleCounts(t, pool)
			wantRetry := int64(0)
			if reason == "TRANSFER_FAILED" {
				wantRetry = 1
			}
			if s.Finished[label] != 1 || s.Retries[reason] != wantRetry || len(s.LeaseExpirations) != 0 {
				t.Fatal("replay duplicated or misclassified transition", s)
			}
			if err := Migrate(context.Background(), pool); err != nil {
				t.Fatal(err)
			}
			if after := lifecycleCounts(t, pool); after.Finished[label] != 1 || after.Retries[reason] != wantRetry || !after.LifecycleSince.Equal(s.LifecycleSince) {
				t.Fatal("restart migration reset counters", after)
			}
		})
	}
}

func TestLifecycleCountersReaperReasonsAndConcurrentReplay(t *testing.T) {
	for _, tc := range []struct {
		name, sql, reason         string
		cancelled, retry, expired bool
	}{
		{"lease", "UPDATE attempts SET lease_expires_at=clock_timestamp()-interval '1 second'", "WORKER_LOST", false, true, true},
		{"phase", "UPDATE attempts SET phase_deadline=clock_timestamp()-interval '1 second'", "STARTUP_TIMEOUT", false, false, false},
		{"both phase first", "UPDATE attempts SET phase_deadline=clock_timestamp()-interval '2 seconds',lease_expires_at=clock_timestamp()-interval '1 second'", "STARTUP_TIMEOUT", false, false, true},
		{"cancelled lease", "UPDATE attempts SET lease_expires_at=clock_timestamp()-interval '1 second'", "USER_CANCELLED", true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool, worker, registration := sessionFixture(t)
			job, _ := assignedForRecovery(t, pool, worker, registration, nil)
			ctx := context.Background()
			if tc.cancelled {
				if _, err := pool.Exec(ctx, "UPDATE jobs SET state='CANCELLING',cancel_requested=true WHERE id=$1", job); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := pool.Exec(ctx, tc.sql); err != nil {
				t.Fatal(err)
			}
			var wg sync.WaitGroup
			results := make(chan int, 8)
			failures := make(chan error, 8)
			for range 8 {
				wg.Add(1)
				go func() { defer wg.Done(); n, err := ReapExpiredAttempts(ctx, pool, 64); results <- n; failures <- err }()
			}
			wg.Wait()
			close(results)
			close(failures)
			for err := range failures {
				if err != nil {
					t.Fatal(err)
				}
			}
			total := 0
			for n := range results {
				total += n
			}
			if total != 1 {
				t.Fatal("reaper repeated transition", total)
			}
			s := lifecycleCounts(t, pool)
			retry, expired := int64(0), int64(0)
			if tc.retry {
				retry = 1
			}
			if tc.expired {
				expired = 1
			}
			if s.Finished[tc.reason] != 1 || s.Retries[tc.reason] != retry || s.LeaseExpirations[tc.reason] != expired {
				t.Fatal("lost deadline/retry classification", s)
			}
		})
	}
}

func TestLifecycleCountersRecoveryOfLiveLeaseAndRetryExhaustion(t *testing.T) {
	for _, attempts := range []int{1, 2} {
		pool, worker, registration := sessionFixture(t)
		_, _ = assignedForRecovery(t, pool, worker, registration, func(j *spec.Job) { j.Spec.Retry.MaxAttempts = attempts })
		ctx := context.Background()
		next := registration
		next.SessionID, next.RequestID = uuid.NewString(), uuid.NewString()
		if err := ApproveSessionTakeover(ctx, pool, worker.WorkerID, registration.SessionID, next.SessionID); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if _, err := RegisterSession(ctx, pool, worker, next); err != nil {
				t.Fatal(err)
			}
		}
		s := lifecycleCounts(t, pool)
		if s.Finished["WORKER_LOST"] != 1 || s.Retries["WORKER_LOST"] != int64(attempts-1) || len(s.LeaseExpirations) != 0 {
			t.Fatal("takeover was confused with lease expiry or replay", s)
		}
	}
}

func TestLifecycleCountersRollbackFailedCompletionAndReaping(t *testing.T) {
	for _, completion := range []bool{false, true} {
		pool, worker, request := completedOutputFixture(t)
		ctx := context.Background()
		if !completion {
			if _, err := pool.Exec(ctx, "UPDATE attempts SET lease_expires_at=clock_timestamp()-interval '1 second'"); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := pool.Exec(ctx, `CREATE FUNCTION reject_lifecycle_event() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected event failure'; END $$;
            CREATE TRIGGER reject_lifecycle_event BEFORE INSERT ON job_events FOR EACH ROW EXECUTE FUNCTION reject_lifecycle_event()`); err != nil {
			t.Fatal(err)
		}
		var err error
		if completion {
			_, err = CompleteAttempt(ctx, pool, worker, request)
		} else {
			_, err = ReapExpiredAttempts(ctx, pool, 64)
		}
		if err == nil {
			t.Fatal("injected transition unexpectedly committed")
		}
		s := lifecycleCounts(t, pool)
		if len(s.Finished)+len(s.Retries)+len(s.LeaseExpirations) != 0 {
			t.Fatal("rolled-back transaction inflated counts", s)
		}
		if _, err := pool.Exec(ctx, "DROP TRIGGER reject_lifecycle_event ON job_events"); err != nil {
			t.Fatal(err)
		}
		if completion {
			_, err = CompleteAttempt(ctx, pool, worker, request)
		} else {
			_, err = ReapExpiredAttempts(ctx, pool, 64)
		}
		if err != nil {
			t.Fatal(err)
		}
		reason := "WORKER_LOST"
		if completion {
			reason = "NONE"
		}
		if s := lifecycleCounts(t, pool); s.Finished[reason] != 1 {
			t.Fatal("retry did not count original transition once", s)
		}
	}
}

func TestLifecycleCountersSurviveMetadataCompaction(t *testing.T) {
	pool, worker, completion, project := metadataCompactionFixture(t, 0)
	ctx := context.Background()
	before := lifecycleCounts(t, pool)
	if before.Finished["NONE"] != 1 {
		t.Fatal(before)
	}
	if result, err := CompactJobMetadata(ctx, pool, project, completion.Authority.JobID); err != nil || !result.ScopeDone {
		t.Fatal(result, err)
	}
	if _, err := CompleteAttempt(ctx, pool, worker, completion); err != nil {
		t.Fatal(err)
	}
	if after := lifecycleCounts(t, pool); after.Finished["NONE"] != 1 || !after.LifecycleSince.Equal(before.LifecycleSince) {
		t.Fatal("history reclamation lost or duplicated count", after)
	}
}
