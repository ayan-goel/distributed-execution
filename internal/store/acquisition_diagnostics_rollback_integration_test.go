//go:build integration

package store

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

type blockerRollbackChange struct {
	job  string
	slot int
}

func blockerRollbackRows(t *testing.T, body []byte) map[string]map[string]json.RawMessage {
	t.Helper()
	var rows []map[string]json.RawMessage
	if err := json.Unmarshal(body, &rows); err != nil {
		t.Fatal(err)
	}
	keyed := map[string]map[string]json.RawMessage{}
	for _, row := range rows {
		var job string
		var slot int
		if err := json.Unmarshal(row["job_id"], &job); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(row["slot"], &slot); err != nil {
			t.Fatal(err)
		}
		key := fmt.Sprintf("%s/%d", job, slot)
		if keyed[key] != nil {
			t.Fatal("duplicate diagnostic slot", key)
		}
		keyed[key] = row
	}
	return keyed
}

func assertBlockerRollbackChanges(t *testing.T, before, after []byte, changes []blockerRollbackChange, worker string, r AcquisitionRequest, started, finished time.Time) {
	t.Helper()
	expected, actual := blockerRollbackRows(t, before), blockerRollbackRows(t, after)
	var maxID int64
	for _, row := range expected {
		var id int64
		if err := json.Unmarshal(row["id"], &id); err != nil {
			t.Fatal(err)
		}
		if id > maxID {
			maxID = id
		}
	}
	var sharedTime time.Time
	for _, change := range changes {
		key := fmt.Sprintf("%s/%d", change.job, change.slot)
		body, err := json.Marshal(actual[key])
		if err != nil {
			t.Fatal(err)
		}
		var row map[string]json.RawMessage
		if err := json.Unmarshal(body, &row); err != nil {
			t.Fatal(err)
		}
		var id int64
		var observed time.Time
		if err := json.Unmarshal(row["id"], &id); err != nil {
			t.Fatal("missing new diagnostic", key, err)
		}
		if err := json.Unmarshal(row["observed_at"], &observed); err != nil {
			t.Fatal(err)
		}
		// Sequence gaps are allowed after rollback. New observations must still
		// follow prior IDs and share the selection's captured database timestamp.
		if id <= maxID || observed.Before(started) || observed.After(finished) || !sharedTime.IsZero() && !observed.Equal(sharedTime) {
			t.Fatal("diagnostic identity/time does not follow prior history and request", key, id, observed)
		}
		sharedTime = observed
		delete(row, "id")
		delete(row, "observed_at")
		want, err := json.Marshal(map[string]any{"job_id": change.job, "slot": change.slot, "worker_id": worker, "session_id": r.SessionID, "request_id": r.RequestID, "attempt_counter": 0, "reason": "PLACEMENT_MISMATCH"})
		if err != nil {
			t.Fatal(err)
		}
		var wantRow map[string]json.RawMessage
		if err := json.Unmarshal(want, &wantRow); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(row, wantRow) {
			t.Fatal("diagnostic changed submitted provenance, reason, slot or counter", row, wantRow)
		}
		expected[key] = actual[key]
	}
	if !reflect.DeepEqual(expected, actual) {
		t.Fatal("diagnostic writes changed retained or unrelated slots")
	}
}

func snapshotBlockers(t *testing.T, snapshot string) []byte {
	t.Helper()
	var tables map[string]json.RawMessage
	if err := json.Unmarshal([]byte(snapshot), &tables); err != nil {
		t.Fatal(err)
	}
	return tables["job_queue_blockers"]
}

func TestAcquisitionDiagnosticsRollBackEachWriteAndDeferredCommit(t *testing.T) {
	for _, assignment := range []bool{false, true} {
		stages := []string{"blocker_insert", "blocker_update", "response", "commit"}
		if assignment {
			stages = []string{"blocker_insert", "blocker_update", "attempt", "reservation", "job", "event", "cursor", "response", "commit"}
		}
		for _, stage := range stages {
			t.Run(fmt.Sprintf("assignment_%t/%s", assignment, stage), func(t *testing.T) {
				pool, worker, session := readyAcquisitionWorker(t)
				ctx := context.Background()
				addSchedulerProject(t, pool, worker)
				live := queueAcquisitionJob(t, pool, func(j *spec.Job) {
					j.Metadata.Project = "second"
					j.Spec.Resources = spec.Resources{CPUMillis: 500, MemoryMiB: 512, ScratchMiB: 1024}
				})
				acquireSchedulerJob(t, pool, worker, session.SessionID, live.ID)
				var blocked []JobRecord
				for _, count := range []int{1, 16, 1} {
					job := queueAcquisitionJob(t, pool, func(j *spec.Job) { j.Spec.Placement.Labels["architecture"] = "amd64" })
					blocked = append(blocked, job)
					for range count {
						if err := saveQueueBlocker(ctx, pool, job.ID, worker.WorkerID, AcquisitionRequest{SessionID: session.SessionID, RequestID: uuid.NewString()}, "PLACEMENT_MISMATCH"); err != nil {
							t.Fatal(err)
						}
					}
				}
				// Age only the two target histories to bypass the resampling cooldown
				// without a real wait. The third job's fresh history must stay untouched.
				if _, err := pool.Exec(ctx, "UPDATE job_queue_blockers SET observed_at=clock_timestamp()-interval '31 seconds' WHERE job_id=ANY($1::uuid[])", []string{blocked[0].ID, blocked[1].ID}); err != nil {
					t.Fatal(err)
				}
				target := live
				if assignment {
					target = queueAcquisitionJob(t, pool, func(j *spec.Job) {
						j.Spec.Resources = spec.Resources{CPUMillis: 1234, MemoryMiB: 1536, ScratchMiB: 3072}
						j.Spec.Timeouts.StartupSeconds = 137
					})
				}
				r := AcquisitionRequest{SessionID: session.SessionID, RequestID: uuid.NewString()}
				changes := []blockerRollbackChange{{blocked[0].ID, 1}, {blocked[1].ID, 0}}
				slices.SortFunc(changes, func(a, b blockerRollbackChange) int { return strings.Compare(a.job, b.job) })
				faultJob, prefix := target.ID, len(changes)
				if stage == "blocker_insert" || stage == "blocker_update" {
					faultJob = blocked[0].ID
					if stage == "blocker_update" {
						faultJob = blocked[1].ID
					}
					prefix = slices.IndexFunc(changes, func(c blockerRollbackChange) bool { return c.job == faultJob }) + 1
				}
				before := rollbackRows(t, pool)
				remove := installAcquisitionRollbackFault(t, pool, faultJob, r, stage)
				var started, finished time.Time
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started); err != nil {
					t.Fatal(err)
				}
				result, err := AcquireWork(ctx, pool, worker, r, AcquisitionPolicy{})
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&finished); err != nil {
					t.Fatal(err)
				}
				var pgerr *pgconn.PgError
				if !errors.As(err, &pgerr) || pgerr.Code != "PZ006" || pgerr.Message != "fixture assignment rollback" || result != (AcquisitionResult{}) {
					t.Fatal("diagnostic transaction missed fault or exposed authority/no-work", result, err)
				}
				var pending struct {
					Observations json.RawMessage
					Requests     int
				}
				if err := json.Unmarshal([]byte(pgerr.Detail), &pending); err != nil {
					t.Fatal(err)
				}
				assertBlockerRollbackChanges(t, snapshotBlockers(t, before), pending.Observations, changes[:prefix], worker.WorkerID, r, started, finished)
				wantRequests := 0
				if stage == "response" || stage == "commit" {
					wantRequests = 1
				}
				if pending.Requests != wantRequests || rollbackRows(t, pool) != before {
					t.Fatal("failure changed diagnostic ring, assignment, history, capacity or rotation", pending.Requests)
				}
				remove()
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started); err != nil {
					t.Fatal(err)
				}
				accepted, err := AcquireWork(ctx, pool, worker, r, AcquisitionPolicy{})
				if err != nil {
					t.Fatal(err)
				}
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&finished); err != nil {
					t.Fatal(err)
				}
				if assignment {
					if accepted.Assignment == nil || !accepted.NewAssignment || accepted.NoWorkReason != "" || accepted.Decision != "" || accepted.Assignment.Authority.JobID != target.ID {
						t.Fatal("same-request diagnostic/assignment recovery", accepted)
					}
					a := accepted.Assignment
					if a.Authority.WorkerID != worker.WorkerID || a.Authority.SessionID != session.SessionID || a.Authority.Generation != 1 || a.SpecHash != target.SpecHash || a.ServerTime.Before(started) || a.ServerTime.After(finished) || !a.LeaseExpiresAt.Equal(a.ServerTime.Add(30*time.Second)) || !a.PhaseDeadline.Equal(a.ServerTime.Add(137*time.Second)) {
						t.Fatal("diagnostics changed assignment authority or budgets", a)
					}
				} else if accepted != (AcquisitionResult{NoWorkReason: "PLACEMENT_MISMATCH"}) {
					t.Fatal("same-request diagnostic/no-work recovery", accepted)
				}
				committed := rollbackRows(t, pool)
				assertBlockerRollbackChanges(t, snapshotBlockers(t, before), snapshotBlockers(t, committed), changes, worker.WorkerID, r, started, finished)
				expectedHash := fmt.Sprintf("%x", sha256.Sum256([]byte("dispatch.worker.v1.AcquireWork")))
				var valid bool
				var attemptID any
				reason := "PLACEMENT_MISMATCH"
				if assignment {
					attemptID, reason = accepted.Assignment.Authority.AttemptID, ""
					a := accepted.Assignment
					if err := pool.QueryRow(ctx, `SELECT j.state='ACTIVE' AND j.current_attempt_id=a.id AND j.attempt_counter=1 AND j.event_sequence=2
 AND a.state='ASSIGNED' AND a.generation=1 AND a.attempt_number=1 AND a.worker_id=$3::uuid AND a.session_id=$4::uuid
 AND a.lease_expires_at=$5 AND a.phase_deadline=$6 AND a.created_at BETWEEN $7 AND $8
 AND a.container_id IS NULL AND a.exit_code IS NULL AND a.reason IS NULL AND a.completion_id IS NULL AND a.completion_digest IS NULL AND NOT a.cleanup_pending AND a.finished_at IS NULL
 AND EXISTS(SELECT 1 FROM reservations WHERE attempt_id=a.id AND worker_id=$3::uuid AND cpu_millis=1234 AND memory_mib=1536 AND scratch_mib=3072 AND state='active')
 AND EXISTS(SELECT 1 FROM job_events WHERE job_id=j.id AND attempt_id=a.id AND sequence=2 AND type='ASSIGNED' AND created_at BETWEEN $7 AND $8
 AND payload=jsonb_build_object('workerId',$3::text,'sessionId',$4::text,'generation',1::bigint))
 AND (SELECT count(*)=1 AND bool_and(singleton AND project_cursor=j.project_id AND updated_at=$9) FROM scheduler_state)
 FROM jobs j JOIN attempts a ON a.job_id=j.id WHERE j.id=$1 AND a.id=$2`, target.ID, a.Authority.AttemptID, worker.WorkerID, session.SessionID, a.LeaseExpiresAt, a.PhaseDeadline, started, finished, a.ServerTime).Scan(&valid); err != nil || !valid {
						t.Fatal("diagnostic recovery lost exact assignment, capacity or rotation", valid, err)
					}
				}
				if err := pool.QueryRow(ctx, `SELECT worker_id=$2::uuid AND session_id=$3::uuid AND request_hash=$4
 AND attempt_id IS NOT DISTINCT FROM $5::uuid AND COALESCE(no_work_reason,'')=$6 AND created_at BETWEEN $7 AND $8
 FROM worker_requests WHERE request_id=$1`, r.RequestID, worker.WorkerID, session.SessionID, expectedHash, attemptID, reason, started, finished).Scan(&valid); err != nil || !valid {
					t.Fatal("diagnostic recovery response identity/time", valid, err)
				}
				assertHistoryRowAppended(t, before, committed, "worker_requests")
				var oldRows, newRows map[string]json.RawMessage
				if assignment {
					oldRows, newRows = acquisitionRowsOutsideGrant(t, before, target.ID), acquisitionRowsOutsideGrant(t, committed, target.ID)
				} else {
					if err := json.Unmarshal([]byte(before), &oldRows); err != nil {
						t.Fatal(err)
					}
					if err := json.Unmarshal([]byte(committed), &newRows); err != nil {
						t.Fatal(err)
					}
					delete(oldRows, "worker_requests")
					delete(newRows, "worker_requests")
				}
				delete(oldRows, "job_queue_blockers")
				delete(newRows, "job_queue_blockers")
				if !reflect.DeepEqual(oldRows, newRows) {
					t.Fatal("diagnostics mutated unrelated or immutable rows")
				}
				for _, table := range []string{"attempts", "reservations", "job_events"} {
					if assignment {
						assertHistoryRowAppended(t, before, committed, table)
					}
				}
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started); err != nil {
					t.Fatal(err)
				}
				replay, err := AcquireWork(ctx, pool, worker, r, AcquisitionPolicy{})
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&finished); err != nil {
					t.Fatal(err)
				}
				if err != nil || rollbackRows(t, pool) != committed {
					t.Fatal("replay resampled diagnostics or mutated assignment/history", replay, err)
				}
				if assignment {
					if replay.Assignment == nil || replay.NewAssignment || replay.QueueWaitSeconds != 0 || replay.NoWorkReason != "" || replay.Decision != "" || replay.Assignment.ServerTime.Before(started) || replay.Assignment.ServerTime.After(finished) {
						t.Fatal("diagnostic replay changed assignment grant", replay)
					}
					replay.Assignment.ServerTime = accepted.Assignment.ServerTime
					if !reflect.DeepEqual(replay.Assignment, accepted.Assignment) {
						t.Fatal("diagnostic replay changed assignment identity, spec or deadlines", replay)
					}
				} else if replay != accepted {
					t.Fatal("diagnostic replay changed no-work response", replay)
				}
			})
		}
	}
}
