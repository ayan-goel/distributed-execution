//go:build integration

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type sweepFailureRollbackFixture struct {
	pool      *pgxpool.Pool
	worker    WorkerIdentity
	work      *WorkAssignment
	request   CompletionRequest
	sweep     string
	siblings  []string
	cancelRun bool
}

func newSweepFailureRollbackFixture(t *testing.T, reaper, cancelRunning bool) sweepFailureRollbackFixture {
	t.Helper()
	pool, id, registration := readyAcquisitionWorker(t)
	ctx := context.Background()
	prior := queueAcquisitionJob(t, pool, func(job *spec.Job) { job.Spec.Outputs = nil })
	previous := acquireSchedulerJob(t, pool, id, registration.SessionID, prior.ID)
	finalizeUploadFixture(t, pool, id, previous.Authority)
	old := completionRequest()
	old.Authority, old.Outputs = previous.Authority, nil
	signCompletion(t, &old)
	if result, err := CompleteAttempt(ctx, pool, id, old); err != nil || result.State != "SUCCEEDED" {
		t.Fatal("prior sweep-failure canonical result", result, err)
	}
	job, _ := admittedExample(t)
	job.Spec.Placement.Labels["architecture"] = "arm64"
	job.Spec.Outputs = nil
	job.Spec.Retry.MaxAttempts = 3
	job.Spec.Retry.On = []string{"TRANSFER_FAILED", "WORKER_LOST"}
	// A long admitted backoff keeps the retry sibling out of acquisition while
	// the remaining children are assigned, without artificial state mutation.
	job.Spec.Retry.InitialBackoffSeconds, job.Spec.Retry.MaxBackoffSeconds = 60, 60
	sweep := spec.Sweep{APIVersion: spec.APIVersion, Kind: "Sweep", Metadata: spec.Metadata{Name: "rollback-failure-grid", Project: "research"}, Spec: spec.SweepSpec{JobTemplate: job, Matrix: map[string][]string{"SEED": {"1", "2", "3", "4"}}, MaxConcurrent: 3, FailFast: true, CancelRunningOnFailure: cancelRunning}}
	created, err := SubmitSweepResolved(ctx, pool, uuid.NewString(), strings.Repeat("f", 64), sweep, nil)
	if err != nil || len(created.ChildIDs) != 4 {
		t.Fatal("failure sweep fixture", created, err)
	}
	work := acquireSchedulerJob(t, pool, id, registration.SessionID, created.ChildIDs[0])
	finalizeUploadFixture(t, pool, id, work.Authority)
	retrying := acquireSchedulerJob(t, pool, id, registration.SessionID, created.ChildIDs[1])
	finalizeUploadFixture(t, pool, id, retrying.Authority)
	retry := completionRequest()
	retry.Authority, retry.Outputs, retry.Reason = retrying.Authority, nil, "TRANSFER_FAILED"
	signCompletion(t, &retry)
	if result, err := CompleteAttempt(ctx, pool, id, retry); err != nil || result.State != "FAILED" {
		t.Fatal("retry sibling fixture", result, err)
	}
	var retryState string
	if err := pool.QueryRow(ctx, "SELECT state FROM jobs WHERE id=$1", retrying.Authority.JobID).Scan(&retryState); err != nil || retryState != "RETRY_WAIT" {
		t.Fatal("retry sibling did not retain retry budget", retryState, err)
	}
	acquireSchedulerJob(t, pool, id, registration.SessionID, created.ChildIDs[2])
	queueAcquisitionJob(t, pool, nil)
	other := sweep
	other.Metadata.Name, other.Spec.Matrix = "unrelated-grid", map[string][]string{"SEED": {"9"}}
	if _, err := SubmitSweepResolved(ctx, pool, uuid.NewString(), strings.Repeat("e", 64), other, nil); err != nil {
		t.Fatal("unrelated sweep fixture", err)
	}
	request := completionRequest()
	request.Authority, request.Outputs, request.Reason = work.Authority, nil, "OUTPUT_INVALID"
	signCompletion(t, &request)
	if reaper {
		if _, err := pool.Exec(ctx, "INSERT INTO platform_lifecycle_counters(kind,reason,value) VALUES('attempt_finished','FINALIZATION_TIMEOUT',11)"); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, "UPDATE attempts SET phase_deadline=clock_timestamp()-interval '1 second' WHERE id=$1", work.Authority.AttemptID); err != nil {
			t.Fatal(err)
		}
	}
	return sweepFailureRollbackFixture{pool, id, work, request, created.ID, created.ChildIDs[1:], cancelRunning}
}

func extendSweepFailureRows(t *testing.T, f sweepFailureRollbackFixture, expected, actual fencingRollbackRows, started, finished time.Time) {
	t.Helper()
	for index, id := range f.siblings {
		previous := []string{"RETRY_WAIT", "ACTIVE", "QUEUED"}[index]
		if previous == "ACTIVE" && !f.cancelRun {
			continue
		}
		state := "CANCELLED"
		var terminal any
		changed := fencingIDRow(t, actual, "jobs", "id", id)
		if previous == "ACTIVE" {
			state = "CANCELLING"
		} else {
			fencingTime(t, changed["terminal_at"], started, finished)
			terminal = changed["terminal_at"]
		}
		job := fencingIDRow(t, expected, "jobs", "id", id)
		if job["state"] != previous || job["sweep_id"] != f.sweep {
			t.Fatal("sibling fixture lost its original state or sweep", id, job["state"], job["sweep_id"])
		}
		setFencingFields(job, map[string]any{"state": state, "cancel_requested": true, "event_sequence": json.Number(fmt.Sprint(fencingInt(t, job["event_sequence"]) + 1)), "terminal_at": terminal})
		event := fencingRow(t, actual, "job_events", func(row map[string]any) bool { return row["job_id"] == id && row["type"] == "SWEEP_FAIL_FAST" })
		fencingTime(t, event["created_at"], started, finished)
		expected["job_events"] = append(expected["job_events"], map[string]any{"job_id": id, "sequence": job["event_sequence"], "attempt_id": nil, "type": "SWEEP_FAIL_FAST", "created_at": event["created_at"], "payload": map[string]any{"sweepId": f.sweep, "failedJobId": f.work.Authority.JobID, "previousState": previous, "state": state}})
	}
}

func assertSweepFailurePrefix(t *testing.T, f sweepFailureRollbackFixture, before string, rows fencingRollbackRows, reaper, committed bool, started, finished time.Time) {
	t.Helper()
	extend := func(expected fencingRollbackRows) { extendSweepFailureRows(t, f, expected, rows, started, finished) }
	// Sibling jobs and events share one data-modifying CTE. AFTER faults observe
	// its complete statement; reaping's later worker update appears only at Commit.
	if reaper {
		step := 4
		if committed {
			step = 6
		}
		outcome := reaperRollbackOutcome{reason: "FINALIZATION_TIMEOUT", attempt: "FAILED", job: "FAILED", event: "ATTEMPT_TIMED_OUT", counters: []string{"attempt_finished"}}
		assertReaperRollbackPrefix(t, before, rows, f.work, outcome, step, started, finished, extend)
	} else {
		outcome := failedCompletionOutcome{reason: "OUTPUT_INVALID", state: "FAILED", job: "FAILED", reservation: "released", stopped: true, counters: []string{"attempt_finished"}}
		assertFailedCompletionPrefix(t, before, rows, f.request, nil, outcome, 5, started, finished, extend)
	}
}

func TestSweepFailFastRollsBackEachSiblingWriteAndDeferredCommit(t *testing.T) {
	for _, reaper := range []bool{false, true} {
		for _, cancelRunning := range []bool{false, true} {
			for _, name := range []string{"retry_job", "retry_event", "active_job", "active_event", "queued_job", "queued_event", "commit"} {
				if !cancelRunning && strings.HasPrefix(name, "active_") {
					continue
				}
				t.Run(fmt.Sprintf("reaper_%t/cancel_running_%t/%s", reaper, cancelRunning, name), func(t *testing.T) {
					f := newSweepFailureRollbackFixture(t, reaper, cancelRunning)
					ctx := context.Background()
					boundary := uploadRollbackBoundary{name: name, table: "jobs", operation: "UPDATE", deferred: name == "commit"}
					index := 0
					if strings.HasPrefix(name, "active_") {
						index = 1
					} else if strings.HasPrefix(name, "queued_") {
						index = 2
					}
					boundary.predicate = fmt.Sprintf("NEW.id='%s'::uuid", f.siblings[index])
					if strings.HasSuffix(name, "_event") {
						boundary.table, boundary.operation = "job_events", "INSERT"
						boundary.predicate = fmt.Sprintf("NEW.job_id='%s'::uuid AND NEW.type='SWEEP_FAIL_FAST'", f.siblings[index])
					}
					if name == "commit" {
						boundary.table, boundary.predicate = "attempts", fmt.Sprintf("NEW.id='%s'::uuid", f.work.Authority.AttemptID)
					}
					remove := installUploadRollbackFault(t, f.pool, boundary)
					before := rollbackRows(t, f.pool)
					clock := func() time.Time {
						var now time.Time
						if err := f.pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
							t.Fatal(err)
						}
						return now
					}
					invoke := func() (CompletionResult, int, error) {
						if reaper {
							n, err := ReapExpiredAttempts(ctx, f.pool, 1)
							return CompletionResult{}, n, err
						}
						result, err := CompleteAttempt(ctx, f.pool, f.worker, f.request)
						return result, 0, err
					}
					started := clock()
					result, count, err := invoke()
					finished := clock()
					var failure *pgconn.PgError
					if !errors.As(err, &failure) || failure.Code != "PZ011" || failure.Message != "fixture upload rollback" || count != 0 || result.Decision != "" || result.State != "" || len(result.Manifest) != 0 {
						t.Fatal("fail-fast missed fault or exposed uncommitted result", result.Decision, result.State, count, err)
					}
					var pending struct {
						Table, Operation string
						Pending          json.RawMessage
					}
					if err := json.Unmarshal([]byte(failure.Detail), &pending); err != nil {
						t.Fatal(err)
					}
					if pending.Table != boundary.table || pending.Operation != boundary.operation {
						t.Fatal("wrong fail-fast boundary", pending.Table, pending.Operation, boundary)
					}
					assertSweepFailurePrefix(t, f, before, decodeFencingRows(t, pending.Pending), reaper, name == "commit", started, finished)
					if rollbackRows(t, f.pool) != before {
						t.Fatal("sibling failure partially committed source, capacity or cancellation")
					}
					remove()
					started = clock()
					result, count, err = invoke()
					finished = clock()
					if err != nil || (reaper && count != 1) || (!reaper && (result.Decision != "ACCEPTED" || result.State != "FAILED" || len(result.Manifest) != 0)) {
						t.Fatal("fail-fast recovery", result.Decision, result.State, count, err)
					}
					committed := rollbackRows(t, f.pool)
					assertSweepFailurePrefix(t, f, before, decodeFencingRows(t, []byte(committed)), reaper, true, started, finished)
					result, count, err = invoke()
					if err != nil || count != 0 || (!reaper && (result.Decision != "ACCEPTED" || result.State != "FAILED" || len(result.Manifest) != 0)) || rollbackRows(t, f.pool) != committed {
						t.Fatal("fail-fast replay repeated cancellation or changed outcome", result.Decision, result.State, count, err)
					}
				})
			}
		}
	}
}
