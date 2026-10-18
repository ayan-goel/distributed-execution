//go:build integration

package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

func installPhaseRollbackFault(t *testing.T, pool *pgxpool.Pool, r PhaseReport, stage string) func() {
	t.Helper()
	ctx := context.Background()
	var schema string
	if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	// Faults intentionally reject writes and must stay inside the disposable schema.
	if !strings.HasPrefix(schema, "test_") || schema != pool.Config().ConnConfig.RuntimeParams["search_path"] {
		t.Fatal("refusing phase fault outside isolated fixture")
	}
	table, operation, predicate := "attempt_phase_reports", "INSERT", "NEW.event_id='"+r.EventID+"'::uuid"
	switch stage {
	case "attempt":
		table, operation, predicate = "attempts", "UPDATE", "NEW.id='"+r.Authority.AttemptID+"'::uuid"
	case "job_sequence":
		table, operation, predicate = "jobs", "UPDATE", "NEW.id='"+r.Authority.JobID+"'::uuid"
	case "event":
		table, operation, predicate = "job_events", "INSERT", "NEW.job_id='"+r.Authority.JobID+"'::uuid AND NEW.type='PHASE_CHANGED'"
	}
	// Generated fixture UUIDs scope the trigger; the exception records pending
	// rows and authority so an earlier failure cannot impersonate this boundary.
	body := fmt.Sprintf(`CREATE FUNCTION fixture_phase_rollback() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF %s THEN
 RAISE EXCEPTION 'fixture phase rollback' USING ERRCODE='PZ004',DETAIL=(SELECT json_build_object(
 'state',a.state,'deadline',a.phase_deadline,'lease',a.lease_expires_at,'sequence',j.event_sequence,
 'claims',(SELECT count(*) FROM attempt_phase_reports WHERE attempt_id=a.id),
 'events',(SELECT count(*) FROM job_events WHERE job_id=j.id AND type='PHASE_CHANGED'))::text
 FROM attempts a JOIN jobs j ON j.id=a.job_id WHERE a.id='%s'::uuid); END IF; RETURN NEW; END $$`, predicate, r.Authority.AttemptID)
	if _, err := pool.Exec(ctx, body); err != nil {
		t.Fatal(err)
	}
	trigger := "CREATE TRIGGER fixture_phase_rollback AFTER " + operation + " ON " + table + " FOR EACH ROW EXECUTE FUNCTION fixture_phase_rollback()"
	if stage == "commit" {
		trigger = "CREATE CONSTRAINT TRIGGER fixture_phase_rollback AFTER INSERT ON attempt_phase_reports DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fixture_phase_rollback()"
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
		if _, err := pool.Exec(context.Background(), "DROP TRIGGER fixture_phase_rollback ON "+table); err != nil {
			t.Fatal(err)
		}
		removed = true
	}
	t.Cleanup(remove)
	return remove
}

func phaseRowsOutsideReport(t *testing.T, snapshot string, a AttemptAuthority) map[string]json.RawMessage {
	t.Helper()
	var tables map[string]json.RawMessage
	if err := json.Unmarshal([]byte(snapshot), &tables); err != nil {
		t.Fatal(err)
	}
	// Mask only independently asserted transition fields on the target rows.
	// All ownership, lease, capacity, immutable spec and unrelated rows stay strict.
	for _, rule := range []struct {
		table, id string
		fields    []string
	}{
		{"jobs", a.JobID, []string{"event_sequence"}},
		{"attempts", a.AttemptID, []string{"state", "container_id", "exit_code", "phase_deadline"}},
	} {
		var rows []map[string]json.RawMessage
		if err := json.Unmarshal(tables[rule.table], &rows); err != nil {
			t.Fatal(err)
		}
		var normalized []string
		for _, row := range rows {
			var id string
			if err := json.Unmarshal(row["id"], &id); err != nil {
				t.Fatal(err)
			}
			if id == rule.id {
				for _, field := range rule.fields {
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
		tables[rule.table] = body
	}
	delete(tables, "attempt_phase_reports")
	delete(tables, "job_events")
	return tables
}

func assertRollbackPhaseDeadline(t *testing.T, actual, original, started, finished time.Time, budget time.Duration) {
	t.Helper()
	if budget == 0 {
		if !actual.Equal(original) {
			t.Fatal("phase acknowledgement/replay changed original deadline", actual, original)
		}
		return
	}
	if actual.Before(started.Add(budget)) || actual.After(finished.Add(budget)) {
		t.Fatal("phase deadline outside submitted budget and fixed request window", actual, started, finished, budget)
	}
}

func TestPhaseReportsRollBackEachWriteAndDeferredCommit(t *testing.T) {
	for _, transition := range []struct {
		from, to string
		forward  bool
	}{
		{"ASSIGNED", "STARTING", true}, {"STARTING", "RUNNING", true}, {"RUNNING", "FINALIZING", true}, {"STARTING", "FINALIZING", true},
		{"STARTING", "STARTING", false}, {"RUNNING", "RUNNING", false}, {"FINALIZING", "FINALIZING", false},
	} {
		stages := []string{"claim", "attempt", "job_sequence", "event", "commit"}
		if !transition.forward {
			stages = []string{"claim", "commit"}
		}
		for _, stage := range stages {
			t.Run(transition.from+"_to_"+transition.to+"/"+stage, func(t *testing.T) {
				pool, worker, session := readyAcquisitionWorker(t)
				ctx := context.Background()
				timeouts := spec.Timeouts{StartupSeconds: 137, ExecutionSeconds: 61, FinalizationSeconds: 43}
				job := queueAcquisitionJob(t, pool, func(j *spec.Job) {
					j.Spec.Timeouts = timeouts
				})
				acquired, err := AcquireWork(ctx, pool, worker, AcquisitionRequest{SessionID: session.SessionID, RequestID: uuid.NewString()}, AcquisitionPolicy{})
				if err != nil || acquired.Assignment == nil || acquired.Assignment.Authority.JobID != job.ID {
					t.Fatal(acquired, err)
				}
				authority := acquired.Assignment.Authority
				report := func(a AttemptAuthority, phase string) PhaseReport {
					r := PhaseReport{Authority: a, EventID: uuid.NewString(), Phase: phase}
					if phase != "STARTING" {
						r.ContainerID = strings.Repeat("a", 64)
					}
					if phase == "FINALIZING" {
						code := int32(7)
						r.ExitCode = &code
					}
					return r
				}
				apply := func(r PhaseReport) {
					t.Helper()
					if result, err := ReportPhase(ctx, pool, worker, r); err != nil || result.Decision != "ACCEPTED" || result.State != r.Phase {
						t.Fatal("fixture phase", result, err)
					}
				}
				if transition.from != "ASSIGNED" {
					apply(report(authority, "STARTING"))
				}
				if transition.from == "RUNNING" || transition.from == "FINALIZING" {
					apply(report(authority, "RUNNING"))
				}
				if transition.from == "FINALIZING" {
					apply(report(authority, "FINALIZING"))
				}
				// Seed another active attempt and claim/event history so preservation is
				// exercised even when the target has not yet acknowledged its first phase.
				unrelated := queueAcquisitionJob(t, pool, nil)
				other, err := AcquireWork(ctx, pool, worker, AcquisitionRequest{SessionID: session.SessionID, RequestID: uuid.NewString()}, AcquisitionPolicy{})
				if err != nil || other.Assignment == nil || other.Assignment.Authority.JobID != unrelated.ID {
					t.Fatal(other, err)
				}
				apply(report(other.Assignment.Authority, "STARTING"))
				r := report(authority, transition.to)
				var state string
				var lease, deadline time.Time
				var sequence int64
				var claims, events int
				if err := pool.QueryRow(ctx, `SELECT a.state,a.lease_expires_at,a.phase_deadline,j.event_sequence,
    (SELECT count(*) FROM attempt_phase_reports WHERE attempt_id=a.id),
    (SELECT count(*) FROM job_events WHERE job_id=j.id AND type='PHASE_CHANGED')
    FROM attempts a JOIN jobs j ON j.id=a.job_id WHERE a.id=$1`, authority.AttemptID).Scan(&state, &lease, &deadline, &sequence, &claims, &events); err != nil || state != transition.from {
					t.Fatal("fixture state", state, err)
				}
				before := rollbackRows(t, pool)
				remove := installPhaseRollbackFault(t, pool, r, stage)
				var failedStarted, failedFinished time.Time
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&failedStarted); err != nil {
					t.Fatal(err)
				}
				result, err := ReportPhase(ctx, pool, worker, r)
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&failedFinished); err != nil {
					t.Fatal(err)
				}
				var pgerr *pgconn.PgError
				if !errors.As(err, &pgerr) || pgerr.Code != "PZ004" || pgerr.Message != "fixture phase rollback" || result.Decision == "ACCEPTED" {
					t.Fatal("phase report did not reach injected boundary without accepting", result, err)
				}
				var pending struct {
					State    string    `json:"state"`
					Deadline time.Time `json:"deadline"`
					Lease    time.Time `json:"lease"`
					Sequence int64     `json:"sequence"`
					Claims   int       `json:"claims"`
					Events   int       `json:"events"`
				}
				if err := json.Unmarshal([]byte(pgerr.Detail), &pending); err != nil {
					t.Fatal(err)
				}
				wantState, wantSequence, wantEvents := transition.from, sequence, events
				if transition.forward && stage != "claim" {
					wantState = transition.to
				}
				if transition.forward && (stage == "job_sequence" || stage == "event" || stage == "commit") {
					wantSequence++
				}
				if transition.forward && (stage == "event" || stage == "commit") {
					wantEvents++
				}
				if pending.State != wantState || pending.Sequence != wantSequence || pending.Claims != claims+1 || pending.Events != wantEvents || !pending.Lease.Equal(lease) {
					t.Fatal("fault observed wrong mutation/authority prefix", pending)
				}
				budget := time.Duration(0)
				if transition.forward && transition.to == "RUNNING" {
					budget = time.Duration(timeouts.ExecutionSeconds) * time.Second
				}
				if transition.forward && transition.to == "FINALIZING" {
					budget = time.Duration(timeouts.FinalizationSeconds) * time.Second
				}
				failedBudget := budget
				if stage == "claim" {
					failedBudget = 0
				}
				assertRollbackPhaseDeadline(t, pending.Deadline, deadline, failedStarted, failedFinished, failedBudget)
				if rollbackRows(t, pool) != before {
					t.Fatal("failed phase report changed claims, deadline, history or unrelated rows")
				}
				remove()
				var started, finished time.Time
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started); err != nil {
					t.Fatal(err)
				}
				accepted, err := ReportPhase(ctx, pool, worker, r)
				if err != nil || accepted.Decision != "ACCEPTED" || accepted.State != r.Phase {
					t.Fatal("same-event recovery", accepted, err)
				}
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&finished); err != nil {
					t.Fatal(err)
				}
				var afterDeadline time.Time
				var valid bool
				delta := 0
				if transition.forward {
					delta = 1
				}
				err = pool.QueryRow(ctx, `SELECT a.phase_deadline,a.state=$2 AND a.lease_expires_at=$3 AND
    COALESCE(a.container_id,'')=$4 AND a.exit_code IS NOT DISTINCT FROM $5::integer AND j.event_sequence=$6
    AND (SELECT count(*) FROM attempt_phase_reports WHERE attempt_id=a.id)=$7
    AND (SELECT count(*) FROM job_events WHERE job_id=j.id AND type='PHASE_CHANGED')=$8
    AND EXISTS(SELECT 1 FROM attempt_phase_reports WHERE attempt_id=a.id AND job_id=j.id AND worker_id=$9::uuid AND session_id=$10::uuid AND event_id=$11::uuid AND phase=$2 AND created_at BETWEEN $12 AND $13)
    AND (NOT $14 OR EXISTS(SELECT 1 FROM job_events WHERE job_id=j.id AND attempt_id=a.id AND sequence=$6 AND type='PHASE_CHANGED'
     AND payload->>'previousState'=$15 AND payload->>'state'=$2 AND payload->>'containerId'=$4
     AND (payload->>'exitCode')::integer IS NOT DISTINCT FROM $5::integer
     AND (payload->>'phaseDeadline')::timestamptz=a.phase_deadline AND created_at BETWEEN $12 AND $13))
    FROM attempts a JOIN jobs j ON j.id=a.job_id WHERE a.id=$1`, authority.AttemptID, r.Phase, lease, r.ContainerID, r.ExitCode, sequence+int64(delta), claims+1, events+delta, worker.WorkerID, session.SessionID, r.EventID, started, finished, transition.forward, transition.from).Scan(&afterDeadline, &valid)
				if err != nil || !valid {
					t.Fatal("recovery lost phase evidence, claim, event or authority", valid, err)
				}
				assertRollbackPhaseDeadline(t, afterDeadline, deadline, started, finished, budget)
				committed := rollbackRows(t, pool)
				if !reflect.DeepEqual(phaseRowsOutsideReport(t, before, authority), phaseRowsOutsideReport(t, committed, authority)) {
					t.Fatal("phase transition mutated ownership, leases, reservations, immutable or unrelated rows")
				}
				assertHistoryRowAppended(t, before, committed, "attempt_phase_reports")
				if transition.forward {
					assertHistoryRowAppended(t, before, committed, "job_events")
				} else {
					var oldTables, newTables map[string]json.RawMessage
					if err := json.Unmarshal([]byte(before), &oldTables); err != nil {
						t.Fatal(err)
					}
					if err := json.Unmarshal([]byte(committed), &newTables); err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(oldTables["job_events"], newTables["job_events"]) {
						t.Fatal("same-phase acknowledgement changed job history")
					}
				}
				replay, err := ReportPhase(ctx, pool, worker, r)
				if err != nil || replay != accepted || rollbackRows(t, pool) != committed {
					t.Fatal("exact replay changed phase/history/authority", replay, err)
				}
				changed := r
				switch r.Phase {
				case "STARTING":
					changed.Phase = "RUNNING"
					changed.ContainerID = strings.Repeat("a", 64)
				case "RUNNING":
					changed.Phase = "FINALIZING"
					code := int32(7)
					changed.ExitCode = &code
				case "FINALIZING":
					code := int32(8)
					changed.ExitCode = &code
				}
				if _, err := ReportPhase(ctx, pool, worker, changed); !errors.Is(err, ErrConflict) {
					t.Fatal("changed evidence reused phase event", err)
				}
				if rollbackRows(t, pool) != committed {
					t.Fatal("conflicting replay changed stored rows")
				}
				if r.ContainerID != "" {
					changed = r
					changed.ContainerID = strings.Repeat("b", 64)
					if _, err := ReportPhase(ctx, pool, worker, changed); !errors.Is(err, ErrConflict) {
						t.Fatal("changed container reused phase event", err)
					}
					if rollbackRows(t, pool) != committed {
						t.Fatal("conflicting container replay changed stored rows")
					}
				}
			})
		}
	}
}
