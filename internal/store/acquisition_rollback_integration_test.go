//go:build integration

package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func installAcquisitionRollbackFault(t *testing.T, pool *pgxpool.Pool, jobID string, r AcquisitionRequest, stage string) func() {
	t.Helper()
	ctx := context.Background()
	var schema string
	if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	// INVARIANT: intentional transaction faults belong only to the isolated fixture.
	if !strings.HasPrefix(schema, "test_") || schema != pool.Config().ConnConfig.RuntimeParams["search_path"] {
		t.Fatal("refusing assignment fault outside isolated fixture")
	}
	table, operation, predicate := "attempts", "INSERT", "NEW.job_id='"+jobID+"'::uuid"
	switch stage {
	case "reservation":
		table, predicate = "reservations", "EXISTS(SELECT 1 FROM attempts WHERE id=NEW.attempt_id AND job_id='"+jobID+"'::uuid)"
	case "job":
		table, operation, predicate = "jobs", "UPDATE", "NEW.id='"+jobID+"'::uuid"
	case "event":
		table, predicate = "job_events", "NEW.job_id='"+jobID+"'::uuid AND NEW.type='ASSIGNED'"
	case "cursor":
		table, operation, predicate = "scheduler_state", "UPDATE", "true"
	case "response", "commit":
		table, predicate = "worker_requests", "NEW.request_id='"+r.RequestID+"'::uuid"
	case "blocker_insert", "blocker_update":
		table, predicate = "job_queue_blockers", "NEW.job_id='"+jobID+"'::uuid AND NEW.request_id='"+r.RequestID+"'::uuid"
		if stage == "blocker_update" {
			operation = "UPDATE"
		}
	}
	// AFTER observes the written row; deferred INSERT observes the entire pending
	// transaction at Commit. Static fixture UUIDs identify the exact write prefix.
	body := fmt.Sprintf(`CREATE FUNCTION fixture_assignment_rollback() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF %s THEN
 RAISE EXCEPTION 'fixture assignment rollback' USING ERRCODE='PZ006',DETAIL=(SELECT json_build_object(
 'attempts',(SELECT count(*) FROM attempts WHERE job_id=j.id),
 'reservations',(SELECT count(*) FROM reservations r JOIN attempts a ON a.id=r.attempt_id WHERE a.job_id=j.id),
 'state',j.state,'counter',j.attempt_counter,'current',j.current_attempt_id,'sequence',j.event_sequence,
 'events',(SELECT count(*) FROM job_events WHERE job_id=j.id AND type='ASSIGNED'),
 'cursor',(SELECT project_cursor FROM scheduler_state WHERE singleton),
 'requests',(SELECT count(*) FROM worker_requests WHERE request_id='%s'::uuid),
 'lease',(SELECT lease_expires_at FROM attempts WHERE job_id=j.id),
 'phase',(SELECT phase_deadline FROM attempts WHERE job_id=j.id),
 'observations',(SELECT COALESCE(jsonb_agg(to_jsonb(b) ORDER BY job_id,slot),'[]'::jsonb) FROM job_queue_blockers b))::text FROM jobs j WHERE j.id='%s'::uuid);
 END IF; RETURN NEW; END $$`, predicate, r.RequestID, jobID)
	if _, err := pool.Exec(ctx, body); err != nil {
		t.Fatal(err)
	}
	trigger := "CREATE TRIGGER fixture_assignment_rollback AFTER " + operation + " ON " + table + " FOR EACH ROW EXECUTE FUNCTION fixture_assignment_rollback()"
	if stage == "commit" {
		trigger = "CREATE CONSTRAINT TRIGGER fixture_assignment_rollback AFTER INSERT ON worker_requests DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fixture_assignment_rollback()"
	}
	if _, err := pool.Exec(ctx, trigger); err != nil {
		t.Fatal(err)
	}
	removed := false
	remove := func() {
		t.Helper()
		if removed {
			return
		}
		if _, err := pool.Exec(context.Background(), "DROP TRIGGER fixture_assignment_rollback ON "+table); err != nil {
			t.Fatal(err)
		}
		removed = true
	}
	t.Cleanup(remove)
	return remove
}

func acquisitionRowsOutsideGrant(t *testing.T, snapshot, jobID string) map[string]json.RawMessage {
	t.Helper()
	var tables map[string]json.RawMessage
	if err := json.Unmarshal([]byte(snapshot), &tables); err != nil {
		t.Fatal(err)
	}
	var jobs []map[string]json.RawMessage
	if err := json.Unmarshal(tables["jobs"], &jobs); err != nil {
		t.Fatal(err)
	}
	var normalized []string
	for _, row := range jobs {
		var id string
		if err := json.Unmarshal(row["id"], &id); err != nil {
			t.Fatal(err)
		}
		if id == jobID {
			// Only independently asserted lifecycle fields may change on admission
			// to ACTIVE. The job spec, eligibility and cancellation intent stay strict.
			for _, field := range []string{"state", "current_attempt_id", "attempt_counter", "event_sequence"} {
				delete(row, field)
			}
		}
		body, err := json.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		normalized = append(normalized, string(body))
	}
	sort.Strings(normalized)
	body, err := json.Marshal(normalized)
	if err != nil {
		t.Fatal(err)
	}
	tables["jobs"] = body
	for _, table := range []string{"attempts", "reservations", "job_events", "worker_requests", "scheduler_state"} {
		delete(tables, table)
	}
	return tables
}

func TestAcquisitionRollsBackEachAssignmentWriteAndDeferredCommit(t *testing.T) {
	for index, stage := range []string{"attempt", "reservation", "job", "event", "cursor", "response", "commit"} {
		t.Run(stage, func(t *testing.T) {
			pool, worker, session := readyAcquisitionWorker(t)
			ctx := context.Background()
			addSchedulerProject(t, pool, worker)
			unrelated := queueAcquisitionJob(t, pool, func(j *spec.Job) {
				j.Metadata.Project = "second"
				j.Spec.Resources = spec.Resources{CPUMillis: 500, MemoryMiB: 512, ScratchMiB: 1024}
			})
			acquireSchedulerJob(t, pool, worker, session.SessionID, unrelated.ID)
			var submitted spec.Job
			job := queueAcquisitionJob(t, pool, func(j *spec.Job) {
				j.Spec.Resources = spec.Resources{CPUMillis: 1234, MemoryMiB: 1536, ScratchMiB: 3072}
				j.Spec.Timeouts.StartupSeconds = 137
				submitted = *j
			})
			canonical, hash, err := submitted.Canonical()
			if err != nil {
				t.Fatal(err)
			}
			var expectedJob spec.Job
			// Canonical admission sorts the unordered retry set. Compare the typed
			// assignment to that frozen representation, not the YAML list order.
			if err := json.Unmarshal(canonical, &expectedJob); err != nil {
				t.Fatal(err)
			}
			var eligible time.Time
			if err := pool.QueryRow(ctx, "SELECT next_eligible_at FROM jobs WHERE id=$1", job.ID).Scan(&eligible); err != nil {
				t.Fatal(err)
			}
			r := AcquisitionRequest{SessionID: session.SessionID, RequestID: uuid.NewString()}
			expectedRequestHash := fmt.Sprintf("%x", sha256.Sum256([]byte("dispatch.worker.v1.AcquireWork")))
			before := rollbackRows(t, pool)
			remove := installAcquisitionRollbackFault(t, pool, job.ID, r, stage)
			var failedStarted, failedFinished time.Time
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&failedStarted); err != nil {
				t.Fatal(err)
			}
			result, err := AcquireWork(ctx, pool, worker, r, AcquisitionPolicy{})
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&failedFinished); err != nil {
				t.Fatal(err)
			}
			var pgerr *pgconn.PgError
			if !errors.As(err, &pgerr) || pgerr.Code != "PZ006" || pgerr.Message != "fixture assignment rollback" || result != (AcquisitionResult{}) {
				t.Fatal("assignment did not reach injected boundary without exposing authority", result, err)
			}
			var pending struct {
				Attempts, Reservations, Counter, Sequence, Events, Requests int
				State, Cursor                                               string
				Current                                                     *string
				Lease, Phase                                                time.Time
			}
			if err := json.Unmarshal([]byte(pgerr.Detail), &pending); err != nil {
				t.Fatal(err)
			}
			wantReservations, wantCounter, wantEvents, wantRequests := 0, 0, 0, 0
			wantState, wantCursor := "QUEUED", unrelated.ProjectID
			if index >= 1 {
				wantReservations = 1
			}
			if index >= 2 {
				wantCounter, wantState = 1, "ACTIVE"
			}
			if index >= 3 {
				wantEvents = 1
			}
			if index >= 4 {
				wantCursor = job.ProjectID
			}
			if index >= 5 {
				wantRequests = 1
			}
			if pending.Attempts != 1 || pending.Reservations != wantReservations || pending.Counter != wantCounter || pending.Sequence != 1+wantCounter || pending.Events != wantEvents || pending.Requests != wantRequests || pending.State != wantState || pending.Cursor != wantCursor || (pending.Current != nil) != (index >= 2) {
				t.Fatal("fault observed wrong assignment/reservation/rotation prefix", pending)
			}
			assertRollbackPhaseDeadline(t, pending.Lease, time.Time{}, failedStarted, failedFinished, 30*time.Second)
			assertRollbackPhaseDeadline(t, pending.Phase, time.Time{}, failedStarted, failedFinished, 137*time.Second)
			if rollbackRows(t, pool) != before {
				t.Fatal("failed assignment changed capacity, generation, rotation, history or unrelated rows")
			}
			remove()
			var started, finished time.Time
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started); err != nil {
				t.Fatal(err)
			}
			accepted, err := AcquireWork(ctx, pool, worker, r, AcquisitionPolicy{})
			if err != nil || accepted.Assignment == nil || !accepted.NewAssignment || accepted.NoWorkReason != "" || accepted.Decision != "" {
				t.Fatal("same-request assignment recovery", accepted, err)
			}
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&finished); err != nil {
				t.Fatal(err)
			}
			a := accepted.Assignment
			if a.Authority.JobID != job.ID || a.Authority.WorkerID != worker.WorkerID || a.Authority.SessionID != session.SessionID || a.Authority.Generation != 1 || !canonicalUUID(a.Authority.AttemptID) {
				t.Fatal("recovery returned wrong authority or generation", a.Authority)
			}
			if a.ServerTime.Before(started) || a.ServerTime.After(finished) || !a.LeaseExpiresAt.Equal(a.ServerTime.Add(30*time.Second)) || !a.PhaseDeadline.Equal(a.ServerTime.Add(137*time.Second)) || math.IsNaN(accepted.QueueWaitSeconds) || math.Abs(accepted.QueueWaitSeconds-a.ServerTime.Sub(eligible).Seconds()) > 0.000001 {
				t.Fatal("recovery changed grant budgets or queue timing", accepted, a)
			}
			if !reflect.DeepEqual(a.Job, expectedJob) || !bytes.Equal(a.CanonicalSpec, canonical) || a.SpecHash != hash || len(a.Inputs) != 0 {
				t.Fatal("recovery changed submitted canonical spec", a.Job, expectedJob, a.SpecHash, hash)
			}
			var valid bool
			err = pool.QueryRow(ctx, `SELECT j.state='ACTIVE' AND j.current_attempt_id=a.id AND j.attempt_counter=1 AND j.event_sequence=2
 AND a.worker_id=$3::uuid AND a.session_id=$4::uuid AND a.attempt_number=1 AND a.generation=1 AND a.state='ASSIGNED'
 AND a.lease_expires_at=$5 AND a.phase_deadline=$6 AND a.created_at BETWEEN $7 AND $8
 AND a.container_id IS NULL AND a.exit_code IS NULL AND a.reason IS NULL AND a.completion_id IS NULL AND a.completion_digest IS NULL AND NOT a.cleanup_pending AND a.finished_at IS NULL
 AND EXISTS(SELECT 1 FROM reservations WHERE attempt_id=a.id AND worker_id=$3::uuid AND cpu_millis=1234 AND memory_mib=1536 AND scratch_mib=3072 AND state='active')
 AND EXISTS(SELECT 1 FROM job_events WHERE job_id=j.id AND attempt_id=a.id AND sequence=2 AND type='ASSIGNED'
  AND payload=jsonb_build_object('workerId',$3::text,'sessionId',$4::text,'generation',1::bigint) AND created_at BETWEEN $7 AND $8)
 AND EXISTS(SELECT 1 FROM worker_requests WHERE worker_id=$3::uuid AND session_id=$4::uuid AND request_id=$9::uuid AND attempt_id=a.id AND no_work_reason IS NULL AND request_hash=$11 AND created_at BETWEEN $7 AND $8)
 AND (SELECT count(*)=1 AND bool_and(singleton AND project_cursor=j.project_id AND updated_at=$10) FROM scheduler_state)
 FROM jobs j JOIN attempts a ON a.job_id=j.id WHERE j.id=$1 AND a.id=$2`, job.ID, a.Authority.AttemptID, worker.WorkerID, session.SessionID, a.LeaseExpiresAt, a.PhaseDeadline, started, finished, r.RequestID, a.ServerTime, expectedRequestHash).Scan(&valid)
			if err != nil || !valid {
				t.Fatal("recovery did not commit exact ownership, reservation, history and rotation", valid, err)
			}
			committed := rollbackRows(t, pool)
			if !reflect.DeepEqual(acquisitionRowsOutsideGrant(t, before, job.ID), acquisitionRowsOutsideGrant(t, committed, job.ID)) {
				t.Fatal("assignment changed immutable jobs, worker state or unrelated tables")
			}
			for _, table := range []string{"attempts", "reservations", "job_events", "worker_requests"} {
				assertHistoryRowAppended(t, before, committed, table)
			}
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started); err != nil {
				t.Fatal(err)
			}
			replay, err := AcquireWork(ctx, pool, worker, r, AcquisitionPolicy{})
			if err != nil || replay.Assignment == nil || replay.NewAssignment || replay.QueueWaitSeconds != 0 || replay.NoWorkReason != "" || replay.Decision != "" {
				t.Fatal("assignment replay", replay, err)
			}
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&finished); err != nil {
				t.Fatal(err)
			}
			if replay.Assignment.ServerTime.Before(started) || replay.Assignment.ServerTime.After(finished) {
				t.Fatal("replay timing outside request", replay)
			}
			replay.Assignment.ServerTime = a.ServerTime
			if !reflect.DeepEqual(replay.Assignment, a) || rollbackRows(t, pool) != committed {
				t.Fatal("replay changed assignment, capacity, rotation or history", replay)
			}
		})
	}
}
