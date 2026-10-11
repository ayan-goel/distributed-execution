//go:build integration

package store

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
)

func TestQueueWaitOnlyMarksOneCommittedConcurrentAssignment(t *testing.T) {
	pool, worker, session := readyAcquisitionWorker(t)
	ctx := context.Background()
	job := queueAcquisitionJob(t, pool, nil)
	var eligible time.Time
	if err := pool.QueryRow(ctx, "UPDATE jobs SET next_eligible_at=clock_timestamp()-interval '2 minutes' WHERE id=$1 RETURNING next_eligible_at", job.ID).Scan(&eligible); err != nil {
		t.Fatal(err)
	}
	request := AcquisitionRequest{SessionID: session.SessionID, RequestID: uuid.NewString()}
	results := make(chan AcquisitionResult, 16)
	failures := make(chan error, 16)
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := AcquireWork(ctx, pool, worker, request, AcquisitionPolicy{})
			results <- r
			failures <- err
		}()
	}
	wg.Wait()
	close(results)
	close(failures)
	for err := range failures {
		if err != nil {
			t.Fatal(err)
		}
	}
	observed := 0
	for r := range results {
		if r.Assignment == nil || r.Assignment.Authority.JobID != job.ID {
			t.Fatal(r)
		}
		if r.NewAssignment {
			observed++
			want := r.Assignment.ServerTime.Sub(eligible).Seconds()
			if math.Abs(r.QueueWaitSeconds-want) > 0.000001 || r.QueueWaitSeconds < 120 {
				t.Fatal("wait did not use the assignment clock", r.QueueWaitSeconds, want)
			}
		} else if r.QueueWaitSeconds != 0 {
			t.Fatal("replay retained an observation", r)
		}
	}
	if observed != 1 {
		t.Fatal("concurrent replay duplicated wait", observed)
	}
	r, err := AcquireWork(ctx, pool, worker, AcquisitionRequest{SessionID: session.SessionID, RequestID: uuid.NewString()}, AcquisitionPolicy{})
	if err != nil || r.NoWorkReason != "QUEUE_EMPTY" || r.NewAssignment || r.QueueWaitSeconds != 0 {
		t.Fatal("empty queue produced an observation", r, err)
	}
}

func TestQueueWaitRetryExcludesPreviousExecutionAndBackoff(t *testing.T) {
	pool, worker, session := readyAcquisitionWorker(t)
	ctx := context.Background()
	job := queueAcquisitionJob(t, pool, func(j *spec.Job) { j.Spec.Retry.MaxAttempts = 2; j.Spec.Retry.On = []string{"WORKER_LOST"} })
	first, err := AcquireWork(ctx, pool, worker, AcquisitionRequest{SessionID: session.SessionID, RequestID: uuid.NewString()}, AcquisitionPolicy{})
	if err != nil || first.Assignment == nil || !first.NewAssignment {
		t.Fatal(first, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE attempts SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", first.Assignment.Authority.AttemptID); err != nil {
		t.Fatal(err)
	}
	if n, err := ReapExpiredAttempts(ctx, pool, 64); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	p := workerProvision()
	p.CertificateSHA256 = [32]byte{9}
	other, err := ProvisionWorker(ctx, pool, p)
	if err != nil {
		t.Fatal(err)
	}
	next := session
	next.SessionID = uuid.NewString()
	next.RequestID = uuid.NewString()
	if _, err := RegisterSession(ctx, pool, other, next); err != nil {
		t.Fatal(err)
	}
	if _, err := RecordHeartbeat(ctx, pool, other, HeartbeatReport{SessionID: next.SessionID, RequestID: uuid.NewString(), Sequence: 1, RuntimeHealthy: true, ReconciliationComplete: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE jobs SET next_eligible_at=clock_timestamp()+interval '1 hour' WHERE id=$1", job.ID); err != nil {
		t.Fatal(err)
	}
	r, err := AcquireWork(ctx, pool, other, AcquisitionRequest{SessionID: next.SessionID, RequestID: uuid.NewString()}, AcquisitionPolicy{})
	if err != nil || r.Assignment != nil || r.NewAssignment || r.QueueWaitSeconds != 0 {
		t.Fatal("future backoff was observed", r, err)
	}
	var eligible time.Time
	if err := pool.QueryRow(ctx, "UPDATE jobs SET next_eligible_at=clock_timestamp()-interval '3 seconds' WHERE id=$1 RETURNING next_eligible_at", job.ID).Scan(&eligible); err != nil {
		t.Fatal(err)
	}
	r, err = AcquireWork(ctx, pool, other, AcquisitionRequest{SessionID: next.SessionID, RequestID: uuid.NewString()}, AcquisitionPolicy{})
	if err != nil || r.Assignment == nil || !r.NewAssignment || r.Assignment.Authority.Generation != 2 {
		t.Fatal(r, err)
	}
	if want := r.Assignment.ServerTime.Sub(eligible).Seconds(); math.Abs(r.QueueWaitSeconds-want) > 0.000001 || r.QueueWaitSeconds < 3 {
		t.Fatal("retry used original job age", r.QueueWaitSeconds, want)
	}
}

func TestQueueWaitRollbackAndVeryOldFiniteEligibility(t *testing.T) {
	pool, worker, session := readyAcquisitionWorker(t)
	ctx := context.Background()
	job := queueAcquisitionJob(t, pool, nil)
	if _, err := pool.Exec(ctx, `UPDATE jobs SET next_eligible_at='1000-01-01' WHERE id=$1`, job.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `CREATE FUNCTION reject_queue_assignment() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected assignment failure'; END $$;
		CREATE TRIGGER reject_queue_assignment BEFORE INSERT ON job_events FOR EACH ROW EXECUTE FUNCTION reject_queue_assignment()`); err != nil {
		t.Fatal(err)
	}
	request := AcquisitionRequest{SessionID: session.SessionID, RequestID: uuid.NewString()}
	r, err := AcquireWork(ctx, pool, worker, request, AcquisitionPolicy{})
	if err == nil || r.NewAssignment || r.QueueWaitSeconds != 0 || r.Assignment != nil {
		t.Fatal("rollback published a wait", r, err)
	}
	if _, err := pool.Exec(ctx, "DROP TRIGGER reject_queue_assignment ON job_events"); err != nil {
		t.Fatal(err)
	}
	r, err = AcquireWork(ctx, pool, worker, request, AcquisitionPolicy{})
	if err != nil || r.Assignment == nil || !r.NewAssignment || r.QueueWaitSeconds < 3e10 || math.IsInf(r.QueueWaitSeconds, 0) || math.IsNaN(r.QueueWaitSeconds) {
		t.Fatal("old finite wait overflowed or retry was mistaken for replay", r, err)
	}
}
