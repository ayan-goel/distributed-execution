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
	"sort"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func heartbeatRollbackHash(t *testing.T, h HeartbeatReport) string {
	t.Helper()
	// This fixture has an empty inventory. Encode the wire-equivalent [] and
	// exclude RequestID independently of HeartbeatReport.hash and its struct tags.
	body, err := json.Marshal(struct {
		Session    string            `json:"sessionId"`
		Sequence   int64             `json:"sequence"`
		Healthy    bool              `json:"runtimeHealthy"`
		Disk       bool              `json:"diskPressure"`
		Reconciled bool              `json:"reconciliationComplete"`
		Inventory  []ExecutionRecord `json:"inventory"`
	}{h.SessionID, h.Sequence, true, false, true, []ExecutionRecord{}})
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(body))
}

func installHeartbeatRollbackFault(t *testing.T, pool *pgxpool.Pool, worker WorkerIdentity, h HeartbeatReport, attempts []string, stage string) func() {
	t.Helper()
	ctx := context.Background()
	var schema string
	if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	// INVARIANT: deliberately rejected updates must stay in the disposable schema.
	if !strings.HasPrefix(schema, "test_") || schema != pool.Config().ConnConfig.RuntimeParams["search_path"] {
		t.Fatal("refusing heartbeat fault outside isolated fixture")
	}
	ids := fmt.Sprintf("ARRAY['%s'::uuid,'%s'::uuid]", attempts[0], attempts[1])
	table, predicate := "worker_sessions", "NEW.id='"+h.SessionID+"'::uuid"
	operation := "UPDATE"
	switch stage {
	case "reservation_1", "reservation_2":
		ordinal := 1
		if stage == "reservation_2" {
			ordinal = 2
		}
		table, predicate = "reservations", fmt.Sprintf("NEW.attempt_id=ANY(%s) AND NEW.state='released' AND (SELECT count(*) FROM reservations WHERE attempt_id=ANY(%s) AND state='released')=%d", ids, ids, ordinal)
	case "cleanup_1", "cleanup_2":
		ordinal := 1
		if stage == "cleanup_2" {
			ordinal = 2
		}
		table, predicate = "attempts", fmt.Sprintf("NEW.id=ANY(%s) AND NOT NEW.cleanup_pending AND (SELECT count(*) FROM attempts WHERE id=ANY(%s) AND NOT cleanup_pending)=%d", ids, ids, ordinal)
	case "worker":
		table, predicate = "workers", "NEW.id='"+worker.WorkerID+"'::uuid"
	case "audit":
		table, operation, predicate = "worker_audit_events", "INSERT", "NEW.worker_id='"+worker.WorkerID+"'::uuid AND NEW.action='WORKER_READY'"
	}
	// Cleanup iterates a map, so select the first/second completed write by row
	// counts rather than assuming an attempt order that the API never promises.
	body := fmt.Sprintf(`CREATE FUNCTION fixture_heartbeat_rollback() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF %s THEN
 RAISE EXCEPTION 'fixture heartbeat rollback' USING ERRCODE='PZ008',DETAIL=(SELECT json_build_object(
 'released',(SELECT count(*) FROM reservations WHERE attempt_id=ANY(%s) AND state='released'),
 'cleaned',(SELECT count(*) FROM attempts WHERE id=ANY(%s) AND NOT cleanup_pending),
 'partial',(SELECT count(*) FROM attempts a JOIN reservations r ON r.attempt_id=a.id WHERE a.id=ANY(%s) AND r.state='released' AND a.cleanup_pending),
 'invalid',(SELECT count(*) FROM attempts a JOIN reservations r ON r.attempt_id=a.id WHERE a.id=ANY(%s) AND (r.state NOT IN ('released','quarantined') OR (r.state='quarantined' AND NOT a.cleanup_pending))),
 'sequence',s.heartbeat_sequence,'request',s.heartbeat_request_id,'hash',s.heartbeat_hash,
 'state',w.state,'reconciled',w.reconciliation_complete,'healthy',w.runtime_healthy,'disk',w.disk_pressure,'clock',w.last_heartbeat_at,
 'audits',(SELECT count(*) FROM worker_audit_events WHERE worker_id=w.id AND action='WORKER_READY'))::text
 FROM workers w JOIN worker_sessions s ON s.worker_id=w.id AND s.id=w.current_session_id WHERE w.id='%s'::uuid);
 END IF; RETURN NEW; END $$`, predicate, ids, ids, ids, ids, worker.WorkerID)
	if _, err := pool.Exec(ctx, body); err != nil {
		t.Fatal(err)
	}
	trigger := "CREATE TRIGGER fixture_heartbeat_rollback AFTER " + operation + " ON " + table + " FOR EACH ROW EXECUTE FUNCTION fixture_heartbeat_rollback()"
	if stage == "commit" {
		trigger = "CREATE CONSTRAINT TRIGGER fixture_heartbeat_rollback AFTER UPDATE ON worker_sessions DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fixture_heartbeat_rollback()"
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
		if _, err := pool.Exec(context.Background(), "DROP TRIGGER fixture_heartbeat_rollback ON "+table); err != nil {
			t.Fatal(err)
		}
		removed = true
	}
	t.Cleanup(remove)
	return remove
}

func heartbeatRowsOutsideReport(t *testing.T, snapshot, worker, session string, attempts []string, cleanup bool) map[string]json.RawMessage {
	t.Helper()
	var tables map[string]json.RawMessage
	if err := json.Unmarshal([]byte(snapshot), &tables); err != nil {
		t.Fatal(err)
	}
	type maskRule struct {
		table, key  string
		ids, fields []string
	}
	rules := []maskRule{
		{"workers", "id", []string{worker}, []string{"state", "reconciliation_complete", "runtime_healthy", "disk_pressure", "last_heartbeat_at"}},
		{"worker_sessions", "id", []string{session}, []string{"heartbeat_sequence", "heartbeat_request_id", "heartbeat_hash"}},
	}
	if cleanup {
		rules = append(rules, maskRule{"attempts", "id", attempts, []string{"cleanup_pending"}}, maskRule{"reservations", "attempt_id", attempts, []string{"state"}})
		delete(tables, "worker_audit_events")
	}
	for _, rule := range rules {
		var rows []map[string]json.RawMessage
		if err := json.Unmarshal(tables[rule.table], &rows); err != nil {
			t.Fatal(err)
		}
		var normalized []string
		for _, row := range rows {
			var id string
			if err := json.Unmarshal(row[rule.key], &id); err != nil {
				t.Fatal(err)
			}
			if slices.Contains(rule.ids, id) {
				// Mask only fields independently asserted for this heartbeat. Session
				// fencing, deadlines, resources and all non-target rows remain strict.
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
	return tables
}

func TestHeartbeatRollsBackEachCleanupWriteAndDeferredCommit(t *testing.T) {
	for _, cleanup := range []bool{true, false} {
		stages := []string{"sequence", "worker", "commit"}
		if cleanup {
			stages = []string{"reservation_1", "cleanup_1", "reservation_2", "cleanup_2", "sequence", "worker", "audit", "commit"}
		}
		for index, stage := range stages {
			t.Run(fmt.Sprintf("cleanup_%t/%s", cleanup, stage), func(t *testing.T) {
				pool, worker, original := readyAcquisitionWorker(t)
				ctx := context.Background()
				var attempts []string
				for range 2 {
					job := queueAcquisitionJob(t, pool, func(j *spec.Job) { j.Spec.Resources = spec.Resources{CPUMillis: 500, MemoryMiB: 512, ScratchMiB: 1024} })
					a := acquireSchedulerJob(t, pool, worker, original.SessionID, job.ID)
					attempts = append(attempts, a.Authority.AttemptID)
				}
				next := original
				next.SessionID, next.RequestID = uuid.NewString(), uuid.NewString()
				if err := ApproveSessionTakeover(ctx, pool, worker.WorkerID, original.SessionID, next.SessionID); err != nil {
					t.Fatal(err)
				}
				if result, err := RegisterSession(ctx, pool, worker, next); err != nil || result.Generation != 2 || !result.CleanupRequired {
					t.Fatal("seed approved takeover", result, err)
				}
				p := workerProvision()
				p.Name, p.CertificateSHA256[0] = "heartbeat-unrelated", p.CertificateSHA256[0]^1
				other, err := ProvisionWorker(ctx, pool, p)
				if err != nil {
					t.Fatal(err)
				}
				otherRegistration := original
				otherRegistration.SessionID, otherRegistration.RequestID = uuid.NewString(), uuid.NewString()
				if _, err := RegisterSession(ctx, pool, other, otherRegistration); err != nil {
					t.Fatal(err)
				}
				if _, err := RecordHeartbeat(ctx, pool, other, HeartbeatReport{RequestID: uuid.NewString(), SessionID: otherRegistration.SessionID, Sequence: 1, RuntimeHealthy: true, ReconciliationComplete: true}); err != nil {
					t.Fatal(err)
				}
				live := queueAcquisitionJob(t, pool, func(j *spec.Job) { j.Spec.Priority = 3 })
				acquireSchedulerJob(t, pool, other, otherRegistration.SessionID, live.ID)
				h := HeartbeatReport{RequestID: uuid.NewString(), SessionID: next.SessionID, Sequence: 1, RuntimeHealthy: true, ReconciliationComplete: true}
				if !cleanup {
					if result, err := RecordHeartbeat(ctx, pool, worker, h); err != nil || !reflect.DeepEqual(result, HeartbeatResult{}) {
						t.Fatal("seed released predecessor cleanup", result, err)
					}
					h.Sequence, h.RequestID = 2, uuid.NewString()
				}
				var initial struct {
					Sequence      int64
					Request, Hash *string
					Clock         time.Time
					Audits        int
				}
				if err := pool.QueryRow(ctx, `SELECT s.heartbeat_sequence,s.heartbeat_request_id::text,s.heartbeat_hash,w.last_heartbeat_at,
 (SELECT count(*) FROM worker_audit_events WHERE worker_id=w.id AND action='WORKER_READY')
 FROM workers w JOIN worker_sessions s ON s.id=w.current_session_id WHERE w.id=$1`, worker.WorkerID).Scan(&initial.Sequence, &initial.Request, &initial.Hash, &initial.Clock, &initial.Audits); err != nil {
					t.Fatal(err)
				}
				var valid bool
				reservationState, auditDelta := "released", 0
				if cleanup {
					reservationState, auditDelta = "quarantined", 1
				}
				if err := pool.QueryRow(ctx, `SELECT count(*)=2 AND bool_and(a.state='LOST' AND a.worker_id=$2::uuid AND a.session_id=$3::uuid AND s.fenced_at IS NOT NULL
 AND a.cleanup_pending=$4 AND r.state=$5) FROM attempts a JOIN reservations r ON r.attempt_id=a.id JOIN worker_sessions s ON s.id=a.session_id WHERE a.id=ANY($1::uuid[])`, attempts, worker.WorkerID, original.SessionID, cleanup, reservationState).Scan(&valid); err != nil || !valid {
					t.Fatal("fixture lacks exact fenced predecessors", valid, err)
				}
				expectedHash := heartbeatRollbackHash(t, h)
				before := rollbackRows(t, pool)
				remove := installHeartbeatRollbackFault(t, pool, worker, h, attempts, stage)
				var started, finished time.Time
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started); err != nil {
					t.Fatal(err)
				}
				result, err := RecordHeartbeat(ctx, pool, worker, h)
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&finished); err != nil {
					t.Fatal(err)
				}
				var pgerr *pgconn.PgError
				if !errors.As(err, &pgerr) || pgerr.Code != "PZ008" || pgerr.Message != "fixture heartbeat rollback" || !reflect.DeepEqual(result, HeartbeatResult{}) {
					t.Fatal("heartbeat missed fault or exposed a readiness result", result, err)
				}
				var pending struct {
					Released, Cleaned, Partial, Invalid, Audits int
					Sequence                                    int64
					Request, Hash                               *string
					State                                       string
					Reconciled, Healthy, Disk                   bool
					Clock                                       time.Time
				}
				if err := json.Unmarshal([]byte(pgerr.Detail), &pending); err != nil {
					t.Fatal(err)
				}
				wantReleased, wantCleaned, wantPartial := 2, 2, 0
				if cleanup && index < 4 {
					wantReleased, wantCleaned = index/2+1, (index+1)/2
					wantPartial = wantReleased - wantCleaned
				}
				sequenceWritten := !cleanup || index >= 4
				workerWritten := stage == "worker" || stage == "audit" || stage == "commit"
				wantSequence, wantRequest, wantHash := initial.Sequence, initial.Request, initial.Hash
				if sequenceWritten {
					wantSequence, wantRequest, wantHash = h.Sequence, &h.RequestID, &expectedHash
				}
				wantAudits := initial.Audits
				if cleanup && (stage == "audit" || stage == "commit") {
					wantAudits++
				}
				wantReady := !cleanup || workerWritten
				wantState := "REGISTERING"
				if wantReady {
					wantState = "READY"
				}
				if pending.Released != wantReleased || pending.Cleaned != wantCleaned || pending.Partial != wantPartial || pending.Invalid != 0 || pending.Sequence != wantSequence || !reflect.DeepEqual(pending.Request, wantRequest) || !reflect.DeepEqual(pending.Hash, wantHash) || pending.Audits != wantAudits || pending.State != wantState || pending.Reconciled != wantReady || pending.Healthy != wantReady || pending.Disk {
					t.Fatal("fault observed wrong cleanup/sequence/readiness/audit prefix", pending)
				}
				if workerWritten && (pending.Clock.Before(started) || pending.Clock.After(finished)) || !workerWritten && !pending.Clock.Equal(initial.Clock) {
					t.Fatal("fault observed wrong heartbeat liveness clock", pending.Clock)
				}
				if rollbackRows(t, pool) != before {
					t.Fatal("failed heartbeat released partial capacity or changed sequence/readiness/history")
				}
				remove()
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started); err != nil {
					t.Fatal(err)
				}
				accepted, err := RecordHeartbeat(ctx, pool, worker, h)
				if err != nil || !reflect.DeepEqual(accepted, HeartbeatResult{}) {
					t.Fatal("same-report cleanup recovery", accepted, err)
				}
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&finished); err != nil {
					t.Fatal(err)
				}
				if err := pool.QueryRow(ctx, `SELECT w.state='READY' AND w.reconciliation_complete AND w.runtime_healthy AND NOT w.disk_pressure AND w.last_heartbeat_at BETWEEN $5 AND $6
 AND s.heartbeat_sequence=$3 AND s.heartbeat_request_id=$4::uuid AND s.heartbeat_hash=$7
 AND (SELECT count(*)=2 AND bool_and(NOT a.cleanup_pending AND r.state='released') FROM attempts a JOIN reservations r ON r.attempt_id=a.id WHERE a.id=ANY($8::uuid[]))
 AND (SELECT count(*) FROM worker_audit_events WHERE worker_id=w.id AND action='WORKER_READY')=$9
 AND (NOT $10 OR EXISTS(SELECT 1 FROM worker_audit_events WHERE worker_id=w.id AND credential_id=$11::uuid AND action='WORKER_READY' AND created_at BETWEEN $5 AND $6))
 FROM workers w JOIN worker_sessions s ON s.worker_id=w.id AND s.id=w.current_session_id WHERE w.id=$1 AND s.id=$2`, worker.WorkerID, h.SessionID, h.Sequence, h.RequestID, started, finished, expectedHash, attempts, initial.Audits+auditDelta, cleanup, worker.CredentialID).Scan(&valid); err != nil || !valid {
					t.Fatal("recovery lost cleanup, exact sequence/hash, readiness, time or audit", valid, err)
				}
				committed := rollbackRows(t, pool)
				if !reflect.DeepEqual(heartbeatRowsOutsideReport(t, before, worker.WorkerID, h.SessionID, attempts, cleanup), heartbeatRowsOutsideReport(t, committed, worker.WorkerID, h.SessionID, attempts, cleanup)) {
					t.Fatal("heartbeat mutated authority, deadlines, resources, prior history or unrelated work")
				}
				if cleanup {
					assertHistoryRowAppended(t, before, committed, "worker_audit_events")
				}
				h.Inventory = []ExecutionRecord{}
				if replay, err := RecordHeartbeat(ctx, pool, worker, h); err != nil || !reflect.DeepEqual(replay, accepted) || rollbackRows(t, pool) != committed {
					t.Fatal("empty-inventory replay changed readiness, clock, sequence or stored rows", replay, err)
				}
				changed := h
				changed.DiskPressure = true
				if result, err := RecordHeartbeat(ctx, pool, worker, changed); !errors.Is(err, ErrConflict) || !reflect.DeepEqual(result, HeartbeatResult{}) || rollbackRows(t, pool) != committed {
					t.Fatal("changed heartbeat reused sequence or mutated stored rows", result, err)
				}
			})
		}
	}
}
