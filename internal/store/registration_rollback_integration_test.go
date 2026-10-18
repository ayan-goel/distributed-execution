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

func registrationRollbackHash(t *testing.T, r Registration) string {
	t.Helper()
	caps := slices.Clone(r.Capabilities)
	slices.Sort(caps)
	// Keep this fixture's replay encoding independent of Registration.hash and
	// its struct tags, including the exclusion of the transport request UUID.
	body, err := json.Marshal(struct {
		Session      string            `json:"sessionId"`
		Protocol     uint32            `json:"protocolVersion"`
		Resources    spec.Resources    `json:"resources"`
		Slots        int               `json:"slots"`
		Labels       map[string]string `json:"labels"`
		Capabilities []string          `json:"capabilities"`
	}{r.SessionID, 1, r.Resources, r.Slots, r.Labels, caps})
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(body))
}

func installRegistrationRollbackFault(t *testing.T, pool *pgxpool.Pool, worker WorkerIdentity, r Registration, stage string) func() {
	t.Helper()
	ctx := context.Background()
	var schema string
	if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	// INVARIANT: rejecting writes is permitted only inside this disposable schema.
	if !strings.HasPrefix(schema, "test_") || schema != pool.Config().ConnConfig.RuntimeParams["search_path"] {
		t.Fatal("refusing registration fault outside isolated fixture")
	}
	table, operation, predicate := "worker_sessions", "INSERT", "NEW.id='"+r.SessionID+"'::uuid"
	switch stage {
	case "worker":
		table, operation, predicate = "workers", "UPDATE", "NEW.id='"+worker.WorkerID+"'::uuid"
	case "alias", "commit":
		table, predicate = "worker_registrations", "NEW.worker_id='"+worker.WorkerID+"'::uuid AND NEW.request_id='"+r.RequestID+"'::uuid"
	case "audit":
		table, predicate = "worker_audit_events", "NEW.worker_id='"+worker.WorkerID+"'::uuid AND NEW.action='SESSION_REGISTERED'"
	}
	// AFTER captures the new row and its predecessors; the deferred alias trigger
	// rejects Commit after all intended writes, not an earlier validation path.
	body := fmt.Sprintf(`CREATE FUNCTION fixture_registration_rollback() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF %s THEN
 RAISE EXCEPTION 'fixture registration rollback' USING ERRCODE='PZ007',DETAIL=(SELECT json_build_object(
 'sessions',(SELECT count(*) FROM worker_sessions WHERE worker_id=w.id AND id='%s'::uuid),
 'aliases',(SELECT count(*) FROM worker_registrations WHERE worker_id=w.id AND request_id='%s'::uuid),
 'audits',(SELECT count(*) FROM worker_audit_events WHERE worker_id=w.id AND action='SESSION_REGISTERED'),
 'current',current_session_id,'cpu',cpu_millis,'memory',memory_mib,'scratch',scratch_mib,'slots',slots,'capabilities',capabilities)::text FROM workers w WHERE id='%s'::uuid);
 END IF; RETURN NEW; END $$`, predicate, r.SessionID, r.RequestID, worker.WorkerID)
	if _, err := pool.Exec(ctx, body); err != nil {
		t.Fatal(err)
	}
	trigger := "CREATE TRIGGER fixture_registration_rollback AFTER " + operation + " ON " + table + " FOR EACH ROW EXECUTE FUNCTION fixture_registration_rollback()"
	if stage == "commit" {
		trigger = "CREATE CONSTRAINT TRIGGER fixture_registration_rollback AFTER INSERT ON worker_registrations DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fixture_registration_rollback()"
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
		if _, err := pool.Exec(context.Background(), "DROP TRIGGER fixture_registration_rollback ON "+table); err != nil {
			t.Fatal(err)
		}
		removed = true
	}
	t.Cleanup(remove)
	return remove
}

func registrationRowsOutsideCreation(t *testing.T, snapshot, workerID string, alias bool) map[string]json.RawMessage {
	t.Helper()
	var tables map[string]json.RawMessage
	if err := json.Unmarshal([]byte(snapshot), &tables); err != nil {
		t.Fatal(err)
	}
	delete(tables, "worker_registrations")
	if alias {
		return tables
	}
	delete(tables, "worker_sessions")
	delete(tables, "worker_audit_events")
	var workers []map[string]json.RawMessage
	if err := json.Unmarshal(tables["workers"], &workers); err != nil {
		t.Fatal(err)
	}
	var normalized []string
	for _, row := range workers {
		var id string
		if err := json.Unmarshal(row["id"], &id); err != nil {
			t.Fatal(err)
		}
		if id == workerID {
			// Only independently checked registration claims/readiness may change.
			// Provisioned permissions, identity, labels and unrelated hosts stay strict.
			for _, field := range []string{"current_session_id", "state", "reconciliation_complete", "runtime_healthy", "disk_pressure", "last_heartbeat_at", "cpu_millis", "memory_mib", "scratch_mib", "slots", "capabilities"} {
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
	tables["workers"] = body
	return tables
}

func TestRegistrationRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for _, mode := range []string{"new", "alias_registering", "alias_ready"} {
		stages := []string{"session", "worker", "alias", "audit", "commit"}
		alias := mode != "new"
		if alias {
			stages = []string{"alias", "commit"}
		}
		for index, stage := range stages {
			t.Run(mode+"/"+stage, func(t *testing.T) {
				pool, other, otherSession := readyAcquisitionWorker(t)
				live := queueAcquisitionJob(t, pool, nil)
				acquireSchedulerJob(t, pool, other, otherSession.SessionID, live.ID)
				ctx := context.Background()
				p := workerProvision()
				p.Name = "registration-rollback-target"
				p.CertificateSHA256[0] ^= 1
				worker, err := ProvisionWorker(ctx, pool, p)
				if err != nil {
					t.Fatal(err)
				}
				r := Registration{RequestID: uuid.NewString(), SessionID: uuid.NewString(), ProtocolVersion: 1, Resources: spec.Resources{CPUMillis: 1234, MemoryMiB: 1536, ScratchMiB: 3072}, Slots: 1, Labels: p.Labels, Capabilities: []string{"scratch.quota", "pids.hard", "docker.v1", "memory.hard", "cpu.hard"}}
				caps := map[string]bool{}
				for _, c := range r.Capabilities {
					caps[c] = true
				}
				if alias {
					if result, err := RegisterSession(ctx, pool, worker, r); err != nil || result != (Session{worker.WorkerID, r.SessionID, 1, true}) {
						t.Fatal("seed target session", result, err)
					}
					if mode == "alias_ready" {
						if _, err := RecordHeartbeat(ctx, pool, worker, HeartbeatReport{RequestID: uuid.NewString(), SessionID: r.SessionID, Sequence: 1, RuntimeHealthy: true, ReconciliationComplete: true}); err != nil {
							t.Fatal(err)
						}
					}
					r.RequestID = uuid.NewString()
					slices.Reverse(r.Capabilities)
					state := "REGISTERING"
					if mode == "alias_ready" {
						state = "READY"
					}
					var valid bool
					if err := pool.QueryRow(ctx, "SELECT state=$2 AND reconciliation_complete=$3 AND runtime_healthy=$3 AND current_session_id=$4::uuid FROM workers WHERE id=$1", worker.WorkerID, state, mode == "alias_ready", r.SessionID).Scan(&valid); err != nil || !valid {
						t.Fatal("alias fixture has wrong readiness/session", valid, err)
					}
				}
				expectedHash := registrationRollbackHash(t, r)
				before := rollbackRows(t, pool)
				remove := installRegistrationRollbackFault(t, pool, worker, r, stage)
				result, err := RegisterSession(ctx, pool, worker, r)
				var pgerr *pgconn.PgError
				if !errors.As(err, &pgerr) || pgerr.Code != "PZ007" || pgerr.Message != "fixture registration rollback" || result != (Session{}) {
					t.Fatal("registration missed fault or exposed a session", result, err)
				}
				var pending struct {
					Sessions, Aliases, Audits, Slots int
					Current                          *string
					CPU, Memory, Scratch             int64
					Capabilities                     map[string]bool
				}
				if err := json.Unmarshal([]byte(pgerr.Detail), &pending); err != nil {
					t.Fatal(err)
				}
				wantAlias, wantAudit := 0, 0
				if alias || index >= 2 {
					wantAlias = 1
				}
				if alias || index >= 3 {
					wantAudit = 1
				}
				if pending.Sessions != 1 || pending.Aliases != wantAlias || pending.Audits != wantAudit {
					t.Fatal("fault observed wrong session/history/audit prefix", pending)
				}
				if alias || index >= 1 {
					if pending.Current == nil || *pending.Current != r.SessionID || pending.CPU != 1234 || pending.Memory != 1536 || pending.Scratch != 3072 || pending.Slots != 1 || !reflect.DeepEqual(pending.Capabilities, caps) {
						t.Fatal("fault observed wrong worker-claim prefix", pending)
					}
				} else if pending.Current != nil || pending.CPU != p.Resources.CPUMillis || pending.Memory != p.Resources.MemoryMiB || pending.Scratch != p.Resources.ScratchMiB || pending.Slots != p.Slots || len(pending.Capabilities) != 0 {
					t.Fatal("session insert prematurely changed worker claims", pending)
				}
				if rollbackRows(t, pool) != before {
					t.Fatal("failed registration changed session, claims, history, permissions or unrelated work")
				}
				remove()
				var started, finished time.Time
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started); err != nil {
					t.Fatal(err)
				}
				accepted, err := RegisterSession(ctx, pool, worker, r)
				if err != nil || accepted != (Session{worker.WorkerID, r.SessionID, 1, mode != "alias_ready"}) {
					t.Fatal("same-request registration recovery", accepted, err)
				}
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&finished); err != nil {
					t.Fatal(err)
				}
				var valid bool
				if err := pool.QueryRow(ctx, `SELECT session_id=$3::uuid AND request_hash=$4 AND created_at BETWEEN $5 AND $6
 FROM worker_registrations WHERE worker_id=$1 AND request_id=$2`, worker.WorkerID, r.RequestID, r.SessionID, expectedHash, started, finished).Scan(&valid); err != nil || !valid {
					t.Fatal("registration recovery alias identity/hash/time", valid, err)
				}
				if !alias {
					capsJSON, err := json.Marshal(caps)
					if err != nil {
						t.Fatal(err)
					}
					if err := pool.QueryRow(ctx, `SELECT w.current_session_id=s.id AND w.state='REGISTERING' AND NOT w.reconciliation_complete AND NOT w.runtime_healthy AND NOT w.disk_pressure
 AND w.cpu_millis=1234 AND w.memory_mib=1536 AND w.scratch_mib=3072 AND w.slots=1 AND w.capabilities=$4::jsonb AND w.last_heartbeat_at BETWEEN $5 AND $6
 AND s.generation=1 AND s.fenced_at IS NULL AND s.registration_hash=$3 AND s.created_at BETWEEN $5 AND $6
 AND s.heartbeat_sequence=0 AND s.heartbeat_request_id IS NULL AND s.heartbeat_hash IS NULL
 AND EXISTS(SELECT 1 FROM worker_audit_events WHERE worker_id=w.id AND credential_id=$7::uuid AND action='SESSION_REGISTERED' AND created_at BETWEEN $5 AND $6)
 FROM workers w JOIN worker_sessions s ON s.worker_id=w.id AND s.id=$2 WHERE w.id=$1`, worker.WorkerID, r.SessionID, expectedHash, capsJSON, started, finished, worker.CredentialID).Scan(&valid); err != nil || !valid {
						t.Fatal("registration recovery changed exact claims, readiness, session or audit", valid, err)
					}
				}
				committed := rollbackRows(t, pool)
				if !reflect.DeepEqual(registrationRowsOutsideCreation(t, before, worker.WorkerID, alias), registrationRowsOutsideCreation(t, committed, worker.WorkerID, alias)) {
					t.Fatal("registration changed permissions, immutable identity or unrelated live work")
				}
				assertHistoryRowAppended(t, before, committed, "worker_registrations")
				if !alias {
					assertHistoryRowAppended(t, before, committed, "worker_sessions")
					assertHistoryRowAppended(t, before, committed, "worker_audit_events")
				}
				if replay, err := RegisterSession(ctx, pool, worker, r); err != nil || replay != accepted || rollbackRows(t, pool) != committed {
					t.Fatal("registration replay changed session, capacity, clock or history", replay, err)
				}
				changed := r
				changed.Resources.CPUMillis++
				if result, err := RegisterSession(ctx, pool, worker, changed); !errors.Is(err, ErrConflict) || result != (Session{}) || rollbackRows(t, pool) != committed {
					t.Fatal("changed registration reused request or changed stored rows", result, err)
				}
			})
		}
	}
}
