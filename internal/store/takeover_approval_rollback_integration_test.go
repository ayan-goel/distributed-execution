//go:build integration

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func installTakeoverApprovalRollbackFault(t *testing.T, pool *pgxpool.Pool, worker, from, to, stage string) func() {
	t.Helper()
	ctx := context.Background()
	var schema string
	if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	// INVARIANT: intentional transaction failures belong only to the fixture schema.
	if !strings.HasPrefix(schema, "test_") || schema != pool.Config().ConnConfig.RuntimeParams["search_path"] {
		t.Fatal("refusing takeover-approval fault outside isolated fixture")
	}
	table, predicate := "worker_takeovers", "NEW.worker_id='"+worker+"'::uuid AND NEW.from_session_id='"+from+"'::uuid AND NEW.to_session_id='"+to+"'::uuid"
	if stage == "audit" {
		table, predicate = "worker_audit_events", "NEW.worker_id='"+worker+"'::uuid AND NEW.action='SESSION_TAKEOVER_APPROVED' AND EXISTS(SELECT 1 FROM worker_takeovers WHERE worker_id=NEW.worker_id AND from_session_id='"+from+"'::uuid AND to_session_id='"+to+"'::uuid)"
	}
	// AFTER proves that the selected row exists; the deferred approval trigger
	// reaches Commit after both writes without authorizing a replacement session.
	body := fmt.Sprintf(`CREATE FUNCTION fixture_takeover_approval_rollback() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF %s THEN
 RAISE EXCEPTION 'fixture takeover approval rollback' USING ERRCODE='PZ009',DETAIL=(SELECT json_build_object(
 'approvals',(SELECT count(*) FROM worker_takeovers WHERE worker_id=w.id AND from_session_id='%s'::uuid AND to_session_id='%s'::uuid),
 'used',(SELECT used_at FROM worker_takeovers WHERE worker_id=w.id AND from_session_id='%s'::uuid),
 'audits',(SELECT count(*) FROM worker_audit_events WHERE worker_id=w.id AND action='SESSION_TAKEOVER_APPROVED'),
 'current',w.current_session_id,'fenced',s.fenced_at,
 'replacementSessions',(SELECT count(*) FROM worker_sessions WHERE id='%s'::uuid),
 'active',(SELECT count(*) FROM attempts WHERE worker_id=w.id AND state IN ('ASSIGNED','STARTING','RUNNING','FINALIZING')),
 'reservations',(SELECT count(*) FROM reservations WHERE worker_id=w.id AND state='active'),
 'authority',json_build_object(
 'attempts',(SELECT COALESCE(jsonb_agg(to_jsonb(r) ORDER BY to_jsonb(r)::text),'[]'::jsonb) FROM attempts r),
 'reservations',(SELECT COALESCE(jsonb_agg(to_jsonb(r) ORDER BY to_jsonb(r)::text),'[]'::jsonb) FROM reservations r),
 'worker_sessions',(SELECT COALESCE(jsonb_agg(to_jsonb(r) ORDER BY to_jsonb(r)::text),'[]'::jsonb) FROM worker_sessions r),
 'workers',(SELECT COALESCE(jsonb_agg(to_jsonb(r) ORDER BY to_jsonb(r)::text),'[]'::jsonb) FROM workers r),
 'jobs',(SELECT COALESCE(jsonb_agg(to_jsonb(r) ORDER BY to_jsonb(r)::text),'[]'::jsonb) FROM jobs r)))::text
 FROM workers w JOIN worker_sessions s ON s.id=w.current_session_id WHERE w.id='%s'::uuid);
 END IF; RETURN NEW; END $$`, predicate, from, to, from, to, worker)
	if _, err := pool.Exec(ctx, body); err != nil {
		t.Fatal(err)
	}
	trigger := "CREATE TRIGGER fixture_takeover_approval_rollback AFTER INSERT ON " + table + " FOR EACH ROW EXECUTE FUNCTION fixture_takeover_approval_rollback()"
	if stage == "commit" {
		trigger = "CREATE CONSTRAINT TRIGGER fixture_takeover_approval_rollback AFTER INSERT ON worker_takeovers DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fixture_takeover_approval_rollback()"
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
		if _, err := pool.Exec(context.Background(), "DROP TRIGGER fixture_takeover_approval_rollback ON "+table); err != nil {
			t.Fatal(err)
		}
		removed = true
	}
	t.Cleanup(remove)
	return remove
}

func TestTakeoverApprovalRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for _, stage := range []string{"approval", "audit", "commit"} {
		t.Run(stage, func(t *testing.T) {
			pool, worker, original := readyAcquisitionWorker(t)
			ctx := context.Background()
			for range 2 {
				job := queueAcquisitionJob(t, pool, func(j *spec.Job) { j.Spec.Resources = spec.Resources{CPUMillis: 500, MemoryMiB: 512, ScratchMiB: 1024} })
				acquireSchedulerJob(t, pool, worker, original.SessionID, job.ID)
			}
			queueAcquisitionJob(t, pool, nil)
			p := workerProvision()
			p.Name, p.CertificateSHA256[0] = "approval-unrelated", p.CertificateSHA256[0]^1
			other, err := ProvisionWorker(ctx, pool, p)
			if err != nil {
				t.Fatal(err)
			}
			otherRegistration := original
			otherRegistration.SessionID, otherRegistration.RequestID = uuid.NewString(), uuid.NewString()
			if _, err := RegisterSession(ctx, pool, other, otherRegistration); err != nil {
				t.Fatal(err)
			}
			// Seed an actual unrelated approval and its audit so preservation is
			// checked against populated history, not just an empty replay table.
			if err := ApproveSessionTakeover(ctx, pool, other.WorkerID, otherRegistration.SessionID, uuid.NewString()); err != nil {
				t.Fatal(err)
			}
			to := uuid.NewString()
			before := rollbackRows(t, pool)
			remove := installTakeoverApprovalRollbackFault(t, pool, worker.WorkerID, original.SessionID, to, stage)
			err = ApproveSessionTakeover(ctx, pool, worker.WorkerID, original.SessionID, to)
			var pgerr *pgconn.PgError
			if !errors.As(err, &pgerr) || pgerr.Code != "PZ009" || pgerr.Message != "fixture takeover approval rollback" {
				t.Fatal("approval did not reach injected boundary", err)
			}
			var pending struct {
				Approvals, Audits, ReplacementSessions, Active, Reservations int
				Current                                                      string
				Used, Fenced                                                 *time.Time
				Authority                                                    map[string]json.RawMessage
			}
			if err := json.Unmarshal([]byte(pgerr.Detail), &pending); err != nil {
				t.Fatal(err)
			}
			wantAudits := 1
			if stage == "approval" {
				wantAudits = 0
			}
			if pending.Approvals != 1 || pending.Audits != wantAudits || pending.Used != nil || pending.Current != original.SessionID || pending.Fenced != nil || pending.ReplacementSessions != 0 || pending.Active != 2 || pending.Reservations != 2 {
				t.Fatal("fault observed wrong approval/audit or changed live authority", pending)
			}
			var originalTables map[string]json.RawMessage
			if err := json.Unmarshal([]byte(before), &originalTables); err != nil {
				t.Fatal(err)
			}
			expectedAuthority := map[string]json.RawMessage{}
			for _, table := range []string{"attempts", "reservations", "worker_sessions", "workers", "jobs"} {
				expectedAuthority[table] = originalTables[table]
			}
			expectedBody, err := json.Marshal(expectedAuthority)
			if err != nil {
				t.Fatal(err)
			}
			pendingBody, err := json.Marshal(pending.Authority)
			if err != nil || string(pendingBody) != string(expectedBody) {
				t.Fatal("approval changed pending authority, leases, resources or queued work", err)
			}
			if rollbackRows(t, pool) != before {
				t.Fatal("failed approval changed history, sessions, reservations or live work")
			}
			remove()
			var started, finished time.Time
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started); err != nil {
				t.Fatal(err)
			}
			if err := ApproveSessionTakeover(ctx, pool, worker.WorkerID, original.SessionID, to); err != nil {
				t.Fatal("same-request approval recovery", err)
			}
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&finished); err != nil {
				t.Fatal(err)
			}
			var valid bool
			if err := pool.QueryRow(ctx, `SELECT to_session_id=$3::uuid AND used_at IS NULL AND approved_at BETWEEN $4 AND $5
 AND EXISTS(SELECT 1 FROM worker_audit_events WHERE worker_id=$1 AND action='SESSION_TAKEOVER_APPROVED' AND credential_id IS NULL AND created_at BETWEEN $4 AND $5)
 FROM worker_takeovers WHERE worker_id=$1 AND from_session_id=$2`, worker.WorkerID, original.SessionID, to, started, finished).Scan(&valid); err != nil || !valid {
				t.Fatal("recovery lost exact approval or operator audit identity/time", valid, err)
			}
			committed := rollbackRows(t, pool)
			var oldTables, newTables map[string]json.RawMessage
			if err := json.Unmarshal([]byte(before), &oldTables); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal([]byte(committed), &newTables); err != nil {
				t.Fatal(err)
			}
			for _, table := range []string{"worker_takeovers", "worker_audit_events"} {
				assertHistoryRowAppended(t, before, committed, table)
				delete(oldTables, table)
				delete(newTables, table)
			}
			if !reflect.DeepEqual(oldTables, newTables) {
				t.Fatal("approval recovery changed authority, resource accounting or unrelated data")
			}
			if err := ApproveSessionTakeover(ctx, pool, worker.WorkerID, original.SessionID, to); err != nil || rollbackRows(t, pool) != committed {
				t.Fatal("approval replay changed history or live authority", err)
			}
			if err := ApproveSessionTakeover(ctx, pool, worker.WorkerID, original.SessionID, uuid.NewString()); !errors.Is(err, ErrConflict) || rollbackRows(t, pool) != committed {
				t.Fatal("conflicting replacement reused approval or mutated stored rows", err)
			}
		})
	}
}
