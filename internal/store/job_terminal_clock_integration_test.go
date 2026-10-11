//go:build integration

package store

import (
	"context"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func jobTerminalClock(t *testing.T, pool *pgxpool.Pool, job string) *time.Time {
	t.Helper()
	var finished *time.Time
	if err := pool.QueryRow(context.Background(), "SELECT terminal_at FROM jobs WHERE id=$1", job).Scan(&finished); err != nil {
		t.Fatal(err)
	}
	return finished
}

func TestJobTerminalClockStartsAtCancellationAndSurvivesReplay(t *testing.T) {
	pool, _, _ := readyAcquisitionWorker(t)
	ctx := context.Background()
	job, requestHash := admittedExample(t)
	queued, err := SubmitJob(ctx, pool, uuid.NewString(), requestHash, job)
	if err != nil {
		t.Fatal(err)
	}
	// Old admission time must not spend the terminal retention period while
	// a job waits in the queue.
	if _, err := pool.Exec(ctx, "UPDATE jobs SET created_at=clock_timestamp()-interval '100 days' WHERE id=$1", queued.ID); err != nil {
		t.Fatal(err)
	}
	if jobTerminalClock(t, pool, queued.ID) != nil {
		t.Fatal("queued job acquired a terminal clock")
	}
	var before time.Time
	if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&before); err != nil {
		t.Fatal(err)
	}
	if _, err := RequestCancellation(ctx, pool, queued.ProjectID, queued.ID); err != nil {
		t.Fatal(err)
	}
	finished := jobTerminalClock(t, pool, queued.ID)
	if finished == nil || finished.Before(before) {
		t.Fatal("cancellation reused admission age", finished)
	}
	if _, err := RequestCancellation(ctx, pool, queued.ProjectID, queued.ID); err != nil {
		t.Fatal(err)
	}
	replay := jobTerminalClock(t, pool, queued.ID)
	if replay == nil || !replay.Equal(*finished) {
		t.Fatal("cancellation replay changed retention clock", replay)
	}
	for _, value := range []string{"NULL", "'infinity'", "clock_timestamp()-interval '90 days'", "clock_timestamp()+interval '1 day'"} {
		// Fixed SQL literals exercise direct-writer corruption, not user input.
		if _, err := pool.Exec(ctx, "UPDATE jobs SET terminal_at="+value+" WHERE id=$1", queued.ID); err == nil {
			t.Fatal("terminal clock rewrite accepted", value)
		}
	}
}

func TestJobTerminalClockExcludesRetryWaitAndStaysFixedAfterCompletionReplay(t *testing.T) {
	for _, retry := range []bool{false, true} {
		name := "terminal"
		if retry {
			name = "retry-wait"
		}
		t.Run(name, func(t *testing.T) {
			pool, id, r := completedOutputFixture(t)
			ctx := context.Background()
			if jobTerminalClock(t, pool, r.Authority.JobID) != nil {
				t.Fatal("active job acquired terminal clock")
			}
			r.Outputs = nil
			r.Reason = "OUTPUT_INVALID"
			if retry {
				r.Reason = "TRANSFER_FAILED"
			}
			signCompletion(t, &r)
			if _, err := CompleteAttempt(ctx, pool, id, r); err != nil {
				t.Fatal(err)
			}
			finished := jobTerminalClock(t, pool, r.Authority.JobID)
			if retry && finished != nil || !retry && finished == nil {
				t.Fatal("attempt outcome confused with terminal job", retry, finished)
			}
			if _, err := CompleteAttempt(ctx, pool, id, r); err != nil {
				t.Fatal(err)
			}
			replay := jobTerminalClock(t, pool, r.Authority.JobID)
			if finished == nil && replay != nil || finished != nil && (replay == nil || !finished.Equal(*replay)) {
				t.Fatal("completion replay changed terminal clock")
			}
			if retry {
				var project string
				if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs WHERE id=$1", r.Authority.JobID).Scan(&project); err != nil {
					t.Fatal(err)
				}
				if _, err := RequestCancellation(ctx, pool, project, r.Authority.JobID); err != nil {
					t.Fatal(err)
				}
				if jobTerminalClock(t, pool, r.Authority.JobID) == nil {
					t.Fatal("retry-wait cancellation missed terminal clock")
				}
			}
		})
	}
}

func TestJobTerminalClockIgnoresForgedFirstTransitionAndRejectsLiveClock(t *testing.T) {
	pool, _, _ := readyAcquisitionWorker(t)
	ctx := context.Background()
	job, hash := admittedExample(t)
	queued, err := SubmitJob(ctx, pool, uuid.NewString(), hash, job)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE jobs SET terminal_at=clock_timestamp() WHERE id=$1", queued.ID); err == nil {
		t.Fatal("live job accepted terminal clock")
	}
	var before time.Time
	if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&before); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE jobs SET state='CANCELLED',cancel_requested=true,terminal_at=clock_timestamp()-interval '90 days' WHERE id=$1", queued.ID); err != nil {
		t.Fatal(err)
	}
	if finished := jobTerminalClock(t, pool, queued.ID); finished == nil || finished.Before(before) {
		t.Fatal("caller forged terminal eligibility", finished)
	}
	var inserted string
	if err := pool.QueryRow(ctx, `INSERT INTO jobs(project_id,spec,spec_hash,cpu_millis,memory_mib,scratch_mib,state,cancel_requested,terminal_at)
  SELECT project_id,spec,spec_hash,cpu_millis,memory_mib,scratch_mib,'CANCELLED',true,'-infinity'::timestamptz
  FROM jobs WHERE id=$1 RETURNING id::text`, queued.ID).Scan(&inserted); err != nil {
		t.Fatal(err)
	}
	if finished := jobTerminalClock(t, pool, inserted); finished == nil || finished.Before(before) {
		t.Fatal("terminal insertion accepted caller clock", finished)
	}
	// Newly admitted retry children start their own lifecycle; source age must
	// never flow into a QUEUED replacement's retention clock.
	next := queueAcquisitionJob(t, pool, func(job *spec.Job) { job.Metadata.Name = "fresh-child" })
	if jobTerminalClock(t, pool, next.ID) != nil {
		t.Fatal("new job inherited old terminal time")
	}
}

func TestJobTerminalClockUsesTimeAfterActualRowLockWait(t *testing.T) {
	pool, _, _ := readyAcquisitionWorker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	queued := queueAcquisitionJob(t, pool, nil)
	lock, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(lock)
	if _, err := lock.Exec(ctx, "SELECT id FROM jobs WHERE id=$1 FOR UPDATE", queued.ID); err != nil {
		t.Fatal(err)
	}
	cfg := pool.Config()
	app := "terminal_clock_" + uuid.NewString()
	cfg.ConnConfig.RuntimeParams["application_name"] = app
	waiting, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer waiting.Close()
	done := make(chan error, 1)
	go func() {
		_, err := waiting.Exec(ctx, "UPDATE jobs SET state='CANCELLED',cancel_requested=true WHERE id=$1", queued.ID)
		done <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var blocked bool
		if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name=$1 AND wait_event_type='Lock' AND query LIKE 'UPDATE jobs SET state=%')", app).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("terminal transition did not wait for actual job lock")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// The transition statement has started and is provably blocked. A timestamp
	// read now distinguishes fresh lock-time evaluation from transaction time.
	var releaseTime time.Time
	if err := lock.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&releaseTime); err != nil {
		t.Fatal(err)
	}
	if err := lock.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	finished := jobTerminalClock(t, pool, queued.ID)
	if finished == nil || finished.Before(releaseTime) {
		t.Fatal("terminal clock predates completed lock wait", finished, releaseTime)
	}
}
