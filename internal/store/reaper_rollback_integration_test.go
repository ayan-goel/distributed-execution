//go:build integration

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type reaperRollbackOutcome struct {
	name, phase, reason, attempt, job, event string
	leaseExpired, exhausted, cancelled       bool
	counters                                 []string
}

func reaperRollbackOutcomes() []reaperRollbackOutcome {
	return []reaperRollbackOutcome{
		{"lease_retry", "ASSIGNED", "WORKER_LOST", "LOST", "RETRY_WAIT", "ATTEMPT_LOST", true, false, false, []string{"attempt_finished", "lease_expired", "retry_scheduled"}},
		{"lease_exhausted", "ASSIGNED", "WORKER_LOST", "LOST", "FAILED", "ATTEMPT_LOST", true, true, false, []string{"attempt_finished", "lease_expired"}},
		{"cancelled", "RUNNING", "USER_CANCELLED", "CANCELLED", "CANCELLED", "ATTEMPT_CANCELLED", true, false, true, []string{"attempt_finished", "lease_expired"}},
		{"startup_timeout", "STARTING", "STARTUP_TIMEOUT", "FAILED", "FAILED", "ATTEMPT_TIMED_OUT", false, false, false, []string{"attempt_finished"}},
		{"execution_timeout", "RUNNING", "EXECUTION_TIMEOUT", "FAILED", "FAILED", "ATTEMPT_TIMED_OUT", false, false, false, []string{"attempt_finished"}},
		{"finalization_timeout", "FINALIZING", "FINALIZATION_TIMEOUT", "FAILED", "FAILED", "ATTEMPT_TIMED_OUT", false, false, false, []string{"attempt_finished"}},
	}
}

func reaperRollbackFixture(t *testing.T, outcome reaperRollbackOutcome) (*pgxpool.Pool, WorkerIdentity, *WorkAssignment) {
	t.Helper()
	pool, id, registration := readyAcquisitionWorker(t)
	ctx := context.Background()
	prior := queueAcquisitionJob(t, pool, func(job *spec.Job) { job.Spec.Outputs = nil })
	old := acquireSchedulerJob(t, pool, id, registration.SessionID, prior.ID)
	finalizeUploadFixture(t, pool, id, old.Authority)
	request := completionRequest()
	request.Authority, request.Outputs = old.Authority, nil
	signCompletion(t, &request)
	if result, err := CompleteAttempt(ctx, pool, id, request); err != nil || result.State != "SUCCEEDED" {
		t.Fatal("prior canonical result fixture", result, err)
	}
	job := queueAcquisitionJob(t, pool, func(job *spec.Job) {
		job.Spec.Outputs = nil
		job.Spec.Retry.InitialBackoffSeconds, job.Spec.Retry.MaxBackoffSeconds = 7, 19
		if outcome.exhausted {
			job.Spec.Retry.MaxAttempts = 1
		}
	})
	work := acquireSchedulerJob(t, pool, id, registration.SessionID, job.ID)
	if work.Authority.Generation != 1 {
		t.Fatal("reaper fixture requires first-attempt authority")
	}
	code := int32(17)
	for _, phase := range []string{"STARTING", "RUNNING", "FINALIZING"} {
		if outcome.phase == "ASSIGNED" {
			break
		}
		report := PhaseReport{Authority: work.Authority, EventID: uuid.NewString(), Phase: phase}
		if phase != "STARTING" {
			report.ContainerID = strings.Repeat("a", 64)
		}
		if phase == "FINALIZING" {
			report.ExitCode = &code
		}
		if result, err := ReportPhase(ctx, pool, id, report); err != nil || result.Decision != "ACCEPTED" || result.State != phase {
			t.Fatal("reaper phase fixture", result, err)
		}
		if phase == outcome.phase {
			break
		}
	}
	if outcome.cancelled {
		if result, err := RequestCancellation(ctx, pool, job.ProjectID, job.ID); err != nil || result.State != "CANCELLING" {
			t.Fatal("reaper cancellation fixture", result, err)
		}
	}
	active := queueAcquisitionJob(t, pool, nil)
	acquireSchedulerJob(t, pool, id, registration.SessionID, active.ID)
	queueAcquisitionJob(t, pool, nil)
	// Existing nonzero totals exercise UPSERT updates and protect prior accounting.
	// The successful historical job contributes a different counter and manifest.
	for i, kind := range outcome.counters {
		if _, err := pool.Exec(ctx, "INSERT INTO platform_lifecycle_counters(kind,reason,value) VALUES($1,$2,$3)", kind, outcome.reason, 11+i); err != nil {
			t.Fatal(err)
		}
	}
	expire := "UPDATE attempts SET phase_deadline=clock_timestamp()-interval '1 second' WHERE id=$1"
	if outcome.leaseExpired {
		expire = "UPDATE attempts SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1"
	}
	// Move only this deadline to avoid wall-clock sleeps and leave other authority live.
	if _, err := pool.Exec(ctx, expire, work.Authority.AttemptID); err != nil {
		t.Fatal(err)
	}
	return pool, id, work
}

func assertReaperRollbackPrefix(t *testing.T, before string, actual fencingRollbackRows, work *WorkAssignment, outcome reaperRollbackOutcome, step int, started, finished time.Time, extend ...func(fencingRollbackRows)) time.Duration {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	a := work.Authority
	// All enabled counters belong to one statement; AFTER row faults see the full
	// statement's updates even when the selected row is the first counter.
	for _, kind := range outcome.counters {
		row := fencingRow(t, expected, "platform_lifecycle_counters", func(r map[string]any) bool { return r["kind"] == kind && r["reason"] == outcome.reason })
		row["value"] = json.Number(fmt.Sprint(fencingInt(t, row["value"]) + 1))
	}
	attemptStep := len(outcome.counters)
	var ended time.Time
	if step >= attemptStep {
		changed := fencingIDRow(t, actual, "attempts", "id", a.AttemptID)
		ended = fencingTime(t, changed["finished_at"], started, finished)
		setFencingFields(fencingIDRow(t, expected, "attempts", "id", a.AttemptID), map[string]any{"state": outcome.attempt, "reason": outcome.reason, "cleanup_pending": true, "finished_at": changed["finished_at"]})
	}
	if step >= attemptStep+1 {
		fencingIDRow(t, expected, "reservations", "attempt_id", a.AttemptID)["state"] = "quarantined"
	}
	var delay time.Duration
	var eligible time.Time
	job := fencingIDRow(t, expected, "jobs", "id", a.JobID)
	if step >= attemptStep+2 {
		changed := fencingIDRow(t, actual, "jobs", "id", a.JobID)
		var terminal any
		if outcome.job == "RETRY_WAIT" {
			// PostgreSQL truncates persisted timestamps to microseconds. Permit one
			// microsecond at the configured equal-jitter limits, not timing noise.
			eligible = fencingTime(t, changed["next_eligible_at"], ended.Add(3500*time.Millisecond-time.Microsecond), ended.Add(7*time.Second+time.Microsecond))
			delay = eligible.Sub(ended)
		} else {
			eligible = fencingTime(t, changed["next_eligible_at"], started, finished)
			if !eligible.Equal(ended) {
				t.Fatal("terminal reaper clocks disagree", eligible, ended)
			}
			fencingTime(t, changed["terminal_at"], started, finished)
			terminal = changed["terminal_at"]
		}
		setFencingFields(job, map[string]any{"state": outcome.job, "current_attempt_id": nil, "next_eligible_at": changed["next_eligible_at"], "event_sequence": json.Number(fmt.Sprint(fencingInt(t, job["event_sequence"]) + 1)), "terminal_at": terminal})
	}
	if step >= attemptStep+3 {
		row := fencingRow(t, actual, "job_events", func(r map[string]any) bool { return r["job_id"] == a.JobID && r["type"] == outcome.event })
		payload := row["payload"].(map[string]any)
		low, high := started, finished
		if outcome.job == "RETRY_WAIT" {
			low, high = ended.Add(3500*time.Millisecond-time.Microsecond), ended.Add(7*time.Second+time.Microsecond)
		}
		next := fencingTime(t, payload["nextEligibleAt"], low, high)
		if !next.Truncate(time.Microsecond).Equal(eligible) {
			t.Fatal("reaper event and persisted eligibility disagree", next, eligible)
		}
		fencingTime(t, row["created_at"], started, finished)
		expected["job_events"] = append(expected["job_events"], map[string]any{"job_id": a.JobID, "attempt_id": a.AttemptID, "sequence": job["event_sequence"], "type": outcome.event, "created_at": row["created_at"], "payload": map[string]any{"reason": outcome.reason, "nextState": outcome.job, "cleanupPending": true, "nextEligibleAt": payload["nextEligibleAt"]}})
	}
	if step >= attemptStep+4 {
		setFencingFields(fencingIDRow(t, expected, "workers", "id", a.WorkerID), map[string]any{"state": "REGISTERING", "reconciliation_complete": false})
	}
	for _, apply := range extend {
		apply(expected)
	}
	assertUploadRowsEqual(t, expected, actual)
	return delay
}

func TestReaperRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for _, outcome := range reaperRollbackOutcomes() {
		steps := append(slices.Clone(outcome.counters), "attempt", "reservation", "job", "event", "worker", "commit")
		for index, name := range steps {
			t.Run(outcome.name+"/"+name, func(t *testing.T) {
				pool, id, work := reaperRollbackFixture(t, outcome)
				ctx := context.Background()
				a := work.Authority
				boundary := uploadRollbackBoundary{name: name, table: "attempts", operation: "UPDATE", predicate: fmt.Sprintf("NEW.id='%s'::uuid", a.AttemptID), deferred: name == "commit"}
				observedOperation := "UPDATE"
				switch {
				case slices.Contains(outcome.counters, name):
					boundary.table, boundary.operation = "platform_lifecycle_counters", "INSERT OR UPDATE"
					boundary.predicate = fmt.Sprintf("NEW.kind='%s' AND NEW.reason='%s'", name, outcome.reason)
				case name == "reservation":
					boundary.table, boundary.predicate = "reservations", fmt.Sprintf("NEW.attempt_id='%s'::uuid", a.AttemptID)
				case name == "job":
					boundary.table, boundary.predicate = "jobs", fmt.Sprintf("NEW.id='%s'::uuid", a.JobID)
				case name == "event":
					boundary.table, boundary.operation = "job_events", "INSERT"
					boundary.predicate = fmt.Sprintf("NEW.attempt_id='%s'::uuid AND NEW.type='%s'", a.AttemptID, outcome.event)
					observedOperation = "INSERT"
				case name == "worker":
					boundary.table, boundary.predicate = "workers", fmt.Sprintf("NEW.id='%s'::uuid", a.WorkerID)
				}
				remove := installUploadRollbackFault(t, pool, boundary)
				before := rollbackRows(t, pool)
				clock := func() time.Time {
					var now time.Time
					if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
						t.Fatal(err)
					}
					return now
				}
				started := clock()
				count, err := ReapExpiredAttempts(ctx, pool, 1)
				finished := clock()
				var failure *pgconn.PgError
				if !errors.As(err, &failure) || failure.Code != "PZ011" || failure.Message != "fixture upload rollback" || count != 0 {
					t.Fatal("reaper missed fault or counted uncommitted work", count, err)
				}
				var pending struct {
					Table, Operation string
					Pending          json.RawMessage
				}
				if err := json.Unmarshal([]byte(failure.Detail), &pending); err != nil {
					t.Fatal(err)
				}
				if pending.Table != boundary.table || pending.Operation != observedOperation {
					t.Fatal("wrong reaper boundary", pending.Table, pending.Operation, boundary)
				}
				pendingDelay := assertReaperRollbackPrefix(t, before, decodeFencingRows(t, pending.Pending), work, outcome, index, started, finished)
				if rollbackRows(t, pool) != before {
					t.Fatal("reaper failure changed authority, capacity, cancellation or history")
				}
				remove()
				started = clock()
				count, err = ReapExpiredAttempts(ctx, pool, 1)
				finished = clock()
				if err != nil || count != 1 {
					t.Fatal("reaper recovery did not process exactly one attempt", count, err)
				}
				committed := rollbackRows(t, pool)
				delay := assertReaperRollbackPrefix(t, before, decodeFencingRows(t, []byte(committed)), work, outcome, len(steps)-1, started, finished)
				if pendingDelay != 0 && (delay-pendingDelay > time.Microsecond || pendingDelay-delay > time.Microsecond) {
					t.Fatal("reaper retry jitter changed across rollback/recovery", pendingDelay, delay)
				}
				if count, err := ReapExpiredAttempts(ctx, pool, 1); err != nil || count != 0 || rollbackRows(t, pool) != committed {
					t.Fatal("repeated reaping changed committed outcome", count, err)
				}
				late := completionRequest()
				late.Authority, late.Outputs = a, nil
				signCompletion(t, &late)
				if result, err := CompleteAttempt(ctx, pool, id, late); err != nil || result.Decision != "ALREADY_TERMINAL" || result.State != outcome.attempt || len(result.Manifest) != 0 || rollbackRows(t, pool) != committed {
					t.Fatal("late completion revived reaped authority or published a result", result.Decision, result.State, len(result.Manifest), err)
				}
			})
		}
	}
}
