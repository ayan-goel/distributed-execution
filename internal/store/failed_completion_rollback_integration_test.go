//go:build integration

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

type failedCompletionOutcome struct {
	name, reason, state, job, reservation string
	stopped, exhausted                    bool
	counters                              []string
}

func failedCompletionOutcomes() []failedCompletionOutcome {
	return []failedCompletionOutcome{
		{"retry_stopped", "TRANSFER_FAILED", "FAILED", "RETRY_WAIT", "released", true, false, []string{"attempt_finished", "retry_scheduled"}},
		{"retry_uncertain", "TRANSFER_FAILED", "FAILED", "RETRY_WAIT", "quarantined", false, false, []string{"attempt_finished", "retry_scheduled"}},
		{"permanent_stopped", "OUTPUT_INVALID", "FAILED", "FAILED", "released", true, false, []string{"attempt_finished"}},
		{"permanent_uncertain", "OUTPUT_INVALID", "FAILED", "FAILED", "quarantined", false, false, []string{"attempt_finished"}},
		{"cancelled", "USER_CANCELLED", "CANCELLED", "CANCELLED", "released", true, false, []string{"attempt_finished"}},
		{"exhausted", "TRANSFER_FAILED", "FAILED", "FAILED", "released", true, true, []string{"attempt_finished"}},
	}
}

func failedCompletionSteps(outcome failedCompletionOutcome) []string {
	names := []string{"completion", "alpha_reference", "omega_reference", "stderr_reference", "stdout_reference"}
	names = append(names, outcome.counters...)
	return append(names, "attempt", "reservation", "job", "event", "commit")
}

func assertFailedCompletionPrefix(t *testing.T, before string, actual fencingRollbackRows, r CompletionRequest, refs []string, outcome failedCompletionOutcome, step int, started, finished time.Time, extend ...func(fencingRollbackRows)) {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	completion := fencingIDRow(t, actual, "attempt_completions", "attempt_id", r.Authority.AttemptID)
	body := completionRollbackBytes(t, completion)
	_, completed := completionRollbackManifest(t, expected, r, refs, outcome.state, body, started, finished)
	fencingTime(t, completion["created_at"], started, finished)
	expected["attempt_completions"] = append(expected["attempt_completions"], map[string]any{"attempt_id": r.Authority.AttemptID, "job_id": r.Authority.JobID, "worker_id": r.Authority.WorkerID, "session_id": r.Authority.SessionID, "generation": json.Number(fmt.Sprint(r.Authority.Generation)), "completion_id": r.CompletionID, "payload_digest": completionRollbackDigest(t, r), "state": outcome.state, "manifest_json": completion["manifest_json"], "created_at": completion["created_at"]})
	for _, id := range refs[:min(step, len(refs))] {
		artifact := fencingIDRow(t, expected, "artifacts", "id", id)
		upload := fencingIDRow(t, expected, "artifact_uploads", "upload_id", artifact["upload_id"].(string))
		expected["completion_artifacts"] = append(expected["completion_artifacts"], map[string]any{"attempt_id": r.Authority.AttemptID, "artifact_id": id, "upload_id": artifact["upload_id"], "logical_name": upload["logical_name"], "kind": upload["kind"]})
	}
	counterStep := len(refs) + 1
	// Counter rows share one SQL statement; AFTER faults see every enabled row,
	// including the retry row when the first inserted outcome counter is rejected.
	if step >= counterStep {
		for _, kind := range outcome.counters {
			expected["platform_lifecycle_counters"] = append(expected["platform_lifecycle_counters"], map[string]any{"kind": kind, "reason": outcome.reason, "value": json.Number("1")})
		}
	}
	attemptStep := counterStep + len(outcome.counters)
	if step >= attemptStep {
		attempt := fencingIDRow(t, expected, "attempts", "id", r.Authority.AttemptID)
		changed := fencingIDRow(t, actual, "attempts", "id", r.Authority.AttemptID)
		finish := fencingTime(t, changed["finished_at"], started, finished)
		if !finish.Equal(completed.Truncate(time.Microsecond)) {
			t.Fatal("failed attempt finish disagrees with diagnostic manifest", finish, completed)
		}
		setFencingFields(attempt, map[string]any{"state": outcome.state, "exit_code": json.Number("0"), "reason": outcome.reason, "completion_id": r.CompletionID, "completion_digest": completionRollbackDigest(t, r), "cleanup_pending": !outcome.stopped, "finished_at": changed["finished_at"]})
	}
	if step >= attemptStep+1 {
		fencingIDRow(t, expected, "reservations", "attempt_id", r.Authority.AttemptID)["state"] = outcome.reservation
	}
	job := fencingIDRow(t, expected, "jobs", "id", r.Authority.JobID)
	var eligibility time.Time
	if step >= attemptStep+2 {
		changed := fencingIDRow(t, actual, "jobs", "id", r.Authority.JobID)
		var terminal any
		if outcome.job == "RETRY_WAIT" {
			// The final authority clock follows counter waits. Bound jitter against the
			// DB request window, not the earlier manifest/finished-at sample.
			eligibility = fencingTime(t, changed["next_eligible_at"], started.Add(3500*time.Millisecond), finished.Add(7*time.Second))
		} else {
			eligibility = fencingTime(t, changed["next_eligible_at"], started, finished)
			if !eligibility.Equal(completed.Truncate(time.Microsecond)) {
				t.Fatal("terminal failure changed completion eligibility clock", eligibility, completed)
			}
			fencingTime(t, changed["terminal_at"], started, finished)
			terminal = changed["terminal_at"]
		}
		setFencingFields(job, map[string]any{"state": outcome.job, "current_attempt_id": nil, "accepted_attempt_id": nil, "accepted_manifest": nil, "next_eligible_at": changed["next_eligible_at"], "terminal_at": terminal, "event_sequence": json.Number(fmt.Sprint(fencingInt(t, job["event_sequence"]) + 1))})
	}
	if step >= attemptStep+3 {
		event := fencingRow(t, actual, "job_events", func(row map[string]any) bool {
			return row["job_id"] == r.Authority.JobID && row["type"] == "ATTEMPT_COMPLETED"
		})
		fencingTime(t, event["created_at"], started, finished)
		next := any(completed.UTC().Format(time.RFC3339Nano))
		if outcome.job == "RETRY_WAIT" {
			payload := event["payload"].(map[string]any)
			nextTime := fencingTime(t, payload["nextEligibleAt"], started.Add(3500*time.Millisecond), finished.Add(7*time.Second))
			if !nextTime.Truncate(time.Microsecond).Equal(eligibility) {
				t.Fatal("retry event and persisted eligibility disagree", nextTime, eligibility)
			}
			next = payload["nextEligibleAt"]
		}
		expected["job_events"] = append(expected["job_events"], map[string]any{"job_id": r.Authority.JobID, "sequence": job["event_sequence"], "attempt_id": r.Authority.AttemptID, "type": "ATTEMPT_COMPLETED", "payload": map[string]any{"completionId": r.CompletionID, "state": outcome.state, "nextState": outcome.job, "reason": outcome.reason, "cleanupPending": !outcome.stopped, "nextEligibleAt": next}, "created_at": event["created_at"]})
	}
	for _, apply := range extend {
		apply(expected)
	}
	assertUploadRowsEqual(t, expected, actual)
}

func TestFailedAndCancelledCompletionRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for _, outcome := range failedCompletionOutcomes() {
		steps := failedCompletionSteps(outcome)
		for index, name := range steps {
			t.Run(outcome.name+"/"+name, func(t *testing.T) {
				pool, id, request, refs := completionRollbackFixture(t, func(job *spec.Job) {
					job.Spec.Retry.InitialBackoffSeconds, job.Spec.Retry.MaxBackoffSeconds = 7, 19
					if outcome.exhausted {
						job.Spec.Retry.MaxAttempts = 1
					}
				})
				ctx := context.Background()
				request.Reason, request.Stopped = outcome.reason, outcome.stopped
				signCompletion(t, &request)
				if request.Authority.Generation != 1 || request.PayloadSHA256 != completionRollbackDigest(t, request) {
					t.Fatal("outcome fixture lost first-attempt/digest contract")
				}
				if outcome.state == "CANCELLED" {
					var project string
					if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs WHERE id=$1", request.Authority.JobID).Scan(&project); err != nil {
						t.Fatal(err)
					}
					if result, err := RequestCancellation(ctx, pool, project, request.Authority.JobID); err != nil || result.State != "CANCELLING" {
						t.Fatal("real cancellation fixture", result, err)
					}
				}
				target := fmt.Sprintf("NEW.attempt_id='%s'::uuid", request.Authority.AttemptID)
				boundary := uploadRollbackBoundary{name: name, table: "attempt_completions", operation: "INSERT", predicate: target, deferred: name == "commit"}
				switch {
				case index >= 1 && index <= 4:
					boundary.table = "completion_artifacts"
					boundary.predicate = target + fmt.Sprintf(" AND NEW.artifact_id='%s'::uuid", refs[index-1])
				case slices.Contains(outcome.counters, name):
					boundary.table = "platform_lifecycle_counters"
					boundary.predicate = fmt.Sprintf("NEW.kind='%s' AND NEW.reason='%s' AND NEW.value=1", name, outcome.reason)
				case name == "attempt":
					boundary.table, boundary.operation, boundary.predicate = "attempts", "UPDATE", fmt.Sprintf("NEW.id='%s'::uuid", request.Authority.AttemptID)
				case name == "reservation":
					boundary.table, boundary.operation = "reservations", "UPDATE"
				case name == "job":
					boundary.table, boundary.operation, boundary.predicate = "jobs", "UPDATE", fmt.Sprintf("NEW.id='%s'::uuid", request.Authority.JobID)
				case name == "event":
					boundary.table = "job_events"
					boundary.predicate = target + " AND NEW.type='ATTEMPT_COMPLETED'"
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
				result, err := CompleteAttempt(ctx, pool, id, request)
				finished := clock()
				var failure *pgconn.PgError
				if !errors.As(err, &failure) || failure.Code != "PZ011" || failure.Message != "fixture upload rollback" || result.Decision != "" || result.State != "" || len(result.Manifest) != 0 {
					t.Fatal("failed completion missed fault or exposed a result", result.Decision, result.State, len(result.Manifest), err)
				}
				var pending struct {
					Table, Operation string
					Pending          json.RawMessage
				}
				if err := json.Unmarshal([]byte(failure.Detail), &pending); err != nil {
					t.Fatal(err)
				}
				if pending.Table != boundary.table || pending.Operation != boundary.operation {
					t.Fatal("wrong failed completion boundary", pending.Table, pending.Operation, boundary)
				}
				assertFailedCompletionPrefix(t, before, decodeFencingRows(t, pending.Pending), request, refs, outcome, index, started, finished)
				if rollbackRows(t, pool) != before {
					t.Fatal("failed transaction changed canonical results, cancellation, authority or history")
				}
				remove()
				started = clock()
				result, err = CompleteAttempt(ctx, pool, id, request)
				finished = clock()
				if err != nil || result.Decision != "ACCEPTED" || result.State != outcome.state || len(result.Manifest) != 0 {
					t.Fatal("failed/cancelled completion recovery exposed a canonical result", result.Decision, result.State, len(result.Manifest), err)
				}
				committed := rollbackRows(t, pool)
				assertFailedCompletionPrefix(t, before, decodeFencingRows(t, []byte(committed)), request, refs, outcome, len(steps)-1, started, finished)
				replayRequest := request
				replayRequest.Outputs = slices.Clone(request.Outputs)
				slices.Reverse(replayRequest.Outputs)
				if replay, err := CompleteAttempt(ctx, pool, id, replayRequest); err != nil || replay.Decision != "ACCEPTED" || replay.State != outcome.state || len(replay.Manifest) != 0 || rollbackRows(t, pool) != committed {
					t.Fatal("failed/cancelled replay changed metadata or published outputs", replay.Decision, replay.State, len(replay.Manifest), err)
				}
				changed := request
				changed.CompletionID = uuid.NewString()
				rejected, err := CompleteAttempt(ctx, pool, id, changed)
				if !errors.Is(err, ErrConflict) || rejected.Decision != "" || rejected.State != "" || len(rejected.Manifest) != 0 || rollbackRows(t, pool) != committed {
					t.Fatal("conflicting failure replay exposed result or changed rows", rejected.Decision, rejected.State, len(rejected.Manifest), err)
				}
			})
		}
	}
}
