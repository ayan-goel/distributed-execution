//go:build integration

package store

import (
	"bytes"
	"context"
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
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type fencingRollbackFixture struct {
	worker WorkerIdentity
	old    Registration
	next   Registration
	work   []*WorkAssignment
}

type fencingRollbackBoundary struct {
	name, table, operation, predicate, observedOperation string
}

func fencingRollbackBoundaries(f fencingRollbackFixture) []fencingRollbackBoundary {
	var boundaries []fencingRollbackBoundary
	for i, a := range f.work {
		operation := "INSERT"
		if i > 0 {
			operation = "UPDATE"
		}
		for _, kind := range []string{"attempt_finished", "retry_scheduled"} {
			boundaries = append(boundaries, fencingRollbackBoundary{fmt.Sprintf("job_%d_%s", i, kind), "platform_lifecycle_counters", "INSERT OR UPDATE", fmt.Sprintf("NEW.kind='%s' AND NEW.reason='WORKER_LOST' AND NEW.value=%d", kind, i+1), operation})
		}
		boundaries = append(boundaries,
			fencingRollbackBoundary{fmt.Sprintf("job_%d_attempt", i), "attempts", "UPDATE", "NEW.id='" + a.Authority.AttemptID + "'::uuid", "UPDATE"},
			fencingRollbackBoundary{fmt.Sprintf("job_%d_reservation", i), "reservations", "UPDATE", "NEW.attempt_id='" + a.Authority.AttemptID + "'::uuid", "UPDATE"},
			fencingRollbackBoundary{fmt.Sprintf("job_%d_job", i), "jobs", "UPDATE", "NEW.id='" + a.Authority.JobID + "'::uuid", "UPDATE"},
			fencingRollbackBoundary{fmt.Sprintf("job_%d_event", i), "job_events", "INSERT", "NEW.job_id='" + a.Authority.JobID + "'::uuid AND NEW.type='ATTEMPT_LOST'", "INSERT"})
	}
	worker := "NEW.worker_id='" + f.worker.WorkerID + "'::uuid"
	alias := worker + " AND NEW.request_id='" + f.next.RequestID + "'::uuid"
	return append(boundaries,
		fencingRollbackBoundary{"old_session", "worker_sessions", "UPDATE", "NEW.id='" + f.old.SessionID + "'::uuid AND NEW.fenced_at IS NOT NULL", "UPDATE"},
		fencingRollbackBoundary{"approval_used", "worker_takeovers", "UPDATE", worker + " AND NEW.from_session_id='" + f.old.SessionID + "'::uuid AND NEW.to_session_id='" + f.next.SessionID + "'::uuid", "UPDATE"},
		fencingRollbackBoundary{"fenced_audit", "worker_audit_events", "INSERT", worker + " AND NEW.action='SESSION_FENCED'", "INSERT"},
		fencingRollbackBoundary{"new_session", "worker_sessions", "INSERT", "NEW.id='" + f.next.SessionID + "'::uuid", "INSERT"},
		fencingRollbackBoundary{"worker", "workers", "UPDATE", "NEW.id='" + f.worker.WorkerID + "'::uuid", "UPDATE"},
		fencingRollbackBoundary{"registration_alias", "worker_registrations", "INSERT", alias, "INSERT"},
		fencingRollbackBoundary{"registered_audit", "worker_audit_events", "INSERT", worker + " AND NEW.action='SESSION_REGISTERED'", "INSERT"},
		fencingRollbackBoundary{"commit", "worker_registrations", "INSERT", alias, "INSERT"})
}

func installFencingRollbackFault(t *testing.T, pool *pgxpool.Pool, b fencingRollbackBoundary) func() {
	t.Helper()
	ctx := context.Background()
	var schema string
	if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	// INVARIANT: dynamic row capture and deliberate failures stay in this fixture.
	// Quote catalog identifiers; no caller-provided application SQL enters the loop.
	if !strings.HasPrefix(schema, "test_") || schema != pool.Config().ConnConfig.RuntimeParams["search_path"] {
		t.Fatal("refusing fencing fault outside isolated fixture")
	}
	body := `CREATE FUNCTION fixture_fencing_rollback() RETURNS trigger LANGUAGE plpgsql AS $$
 DECLARE captured jsonb := '{}'::jsonb; entry record; body jsonb;
 BEGIN IF ` + b.predicate + ` THEN
 FOR entry IN SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname=current_schema() ORDER BY tablename LOOP
 EXECUTE format('SELECT COALESCE(jsonb_agg(to_jsonb(r) ORDER BY to_jsonb(r)::text),''[]''::jsonb) FROM %I.%I r',current_schema(),entry.tablename) INTO body;
 captured := captured || jsonb_build_object(entry.tablename,body);
 END LOOP;
 RAISE EXCEPTION 'fixture fencing rollback' USING ERRCODE='PZ010',DETAIL=json_build_object('table',TG_TABLE_NAME,'operation',TG_OP,'pending',captured)::text;
 END IF; RETURN NEW; END $$`
	if _, err := pool.Exec(ctx, body); err != nil {
		t.Fatal(err)
	}
	trigger := "CREATE TRIGGER fixture_fencing_rollback AFTER " + b.operation + " ON " + b.table + " FOR EACH ROW EXECUTE FUNCTION fixture_fencing_rollback()"
	if b.name == "commit" {
		trigger = "CREATE CONSTRAINT TRIGGER fixture_fencing_rollback AFTER INSERT ON worker_registrations DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fixture_fencing_rollback()"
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
		if _, err := pool.Exec(context.Background(), "DROP TRIGGER fixture_fencing_rollback ON "+b.table); err != nil {
			t.Fatal(err)
		}
		removed = true
	}
	t.Cleanup(remove)
	return remove
}

type fencingRollbackRows map[string][]map[string]any

func decodeFencingRows(t *testing.T, body []byte) fencingRollbackRows {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(body))
	// Preserve integer text in complete-row comparisons, including large counters.
	d.UseNumber()
	var rows fencingRollbackRows
	if err := d.Decode(&rows); err != nil {
		t.Fatal(err)
	}
	return rows
}

func fencingRow(t *testing.T, rows fencingRollbackRows, table string, match func(map[string]any) bool) map[string]any {
	t.Helper()
	var found map[string]any
	for _, row := range rows[table] {
		if match(row) {
			if found != nil {
				t.Fatal("ambiguous fencing row", table)
			}
			found = row
		}
	}
	if found == nil {
		t.Fatal("missing fencing row", table)
	}
	return found
}

func fencingIDRow(t *testing.T, rows fencingRollbackRows, table, key, id string) map[string]any {
	t.Helper()
	return fencingRow(t, rows, table, func(row map[string]any) bool { return row[key] == id })
}

func fencingInt(t *testing.T, value any) int64 {
	t.Helper()
	n, ok := value.(json.Number)
	if !ok {
		t.Fatal("fencing row lacks integer", value)
	}
	i, err := n.Int64()
	if err != nil {
		t.Fatal(err)
	}
	return i
}

func fencingTime(t *testing.T, value any, started, finished time.Time) time.Time {
	t.Helper()
	text, ok := value.(string)
	if !ok {
		t.Fatal("fencing row lacks timestamp", value)
	}
	parsed, err := time.Parse(time.RFC3339Nano, text)
	if err != nil || parsed.Before(started) || parsed.After(finished) {
		t.Fatal("fencing timestamp outside fixed DB request window", value, started, finished, err)
	}
	if _, offset := parsed.Zone(); offset != 0 {
		t.Fatal("server fencing timestamp is not UTC", value)
	}
	return parsed
}

func setFencingFields(row, fields map[string]any) {
	for key, value := range fields {
		row[key] = value
	}
}

func assertFencingPrefix(t *testing.T, before string, actualBody []byte, f fencingRollbackFixture, step int, started, finished time.Time) map[string]time.Duration {
	t.Helper()
	expected, actual := decodeFencingRows(t, []byte(before)), decodeFencingRows(t, actualBody)
	delays := map[string]time.Duration{}
	var fenceTime time.Time
	clock := func(value any, shared bool) any {
		parsed := fencingTime(t, value, started, finished)
		if shared {
			if !fenceTime.IsZero() && !parsed.Equal(fenceTime) {
				t.Fatal("fenced attempts/session/approval used different recovery clocks")
			}
			fenceTime = parsed
		}
		return value
	}
	counter := 0
	for i, work := range f.work {
		base := 6 * i
		job, attempt := work.Authority.JobID, work.Authority.AttemptID
		// Both metric rows belong to one SQL statement. AFTER row triggers observe
		// the completed statement even when the selected event is its first row.
		if step >= base+1 {
			counter++
		}
		if !work.LeaseExpiresAt.After(finished) || !work.PhaseDeadline.After(finished) {
			t.Fatal("fixture expired before approved live takeover")
		}
		if step >= base+3 {
			row := fencingIDRow(t, actual, "attempts", "id", attempt)
			setFencingFields(fencingIDRow(t, expected, "attempts", "id", attempt), map[string]any{"state": "LOST", "reason": "WORKER_LOST", "cleanup_pending": true, "finished_at": clock(row["finished_at"], true)})
		}
		if step >= base+4 {
			fencingIDRow(t, expected, "reservations", "attempt_id", attempt)["state"] = "quarantined"
		}
		var nextEligible time.Time
		if step >= base+5 {
			// Check the submitted first-attempt budget and persisted jitter bounds.
			// Stability across rollback/recovery is checked separately at DB precision.
			row := fencingIDRow(t, actual, "jobs", "id", job)
			nextEligible = fencingTime(t, row["next_eligible_at"], fenceTime.Add(3500*time.Millisecond), fenceTime.Add(7*time.Second))
			delays[attempt] = nextEligible.Sub(fenceTime)
			setFencingFields(fencingIDRow(t, expected, "jobs", "id", job), map[string]any{"state": "RETRY_WAIT", "current_attempt_id": nil, "next_eligible_at": row["next_eligible_at"], "event_sequence": 3})
		}
		if step >= base+6 {
			row := fencingRow(t, actual, "job_events", func(r map[string]any) bool { return r["job_id"] == job && fencingInt(t, r["sequence"]) == 3 })
			payload, ok := row["payload"].(map[string]any)
			if !ok {
				t.Fatal("lost event lacks payload")
			}
			eventEligibility := fencingTime(t, payload["nextEligibleAt"], fenceTime.Add(3500*time.Millisecond), fenceTime.Add(7*time.Second))
			if !eventEligibility.Truncate(time.Microsecond).Equal(nextEligible) {
				t.Fatal("retry event disagrees with persisted eligibility")
			}
			delays[attempt] = eventEligibility.Sub(fenceTime)
			expected["job_events"] = append(expected["job_events"], map[string]any{"job_id": job, "sequence": 3, "attempt_id": attempt, "type": "ATTEMPT_LOST", "created_at": clock(row["created_at"], false), "payload": map[string]any{"reason": "WORKER_LOST", "nextState": "RETRY_WAIT", "cleanupPending": true, "nextEligibleAt": payload["nextEligibleAt"]}})
		}
	}
	if counter > 0 {
		for _, kind := range []string{"attempt_finished", "retry_scheduled"} {
			expected["platform_lifecycle_counters"] = append(expected["platform_lifecycle_counters"], map[string]any{"kind": kind, "reason": "WORKER_LOST", "value": counter})
		}
	}
	if step >= 13 {
		row := fencingIDRow(t, actual, "worker_sessions", "id", f.old.SessionID)
		fencingIDRow(t, expected, "worker_sessions", "id", f.old.SessionID)["fenced_at"] = clock(row["fenced_at"], true)
	}
	if step >= 14 {
		row := fencingIDRow(t, actual, "worker_takeovers", "worker_id", f.worker.WorkerID)
		fencingIDRow(t, expected, "worker_takeovers", "worker_id", f.worker.WorkerID)["used_at"] = clock(row["used_at"], true)
	}
	var maxAudit int64
	for _, row := range expected["worker_audit_events"] {
		maxAudit = max(maxAudit, fencingInt(t, row["id"]))
	}
	audit := func(action string) {
		row := fencingRow(t, actual, "worker_audit_events", func(r map[string]any) bool {
			return r["worker_id"] == f.worker.WorkerID && r["action"] == action && fencingInt(t, r["id"]) > maxAudit
		})
		maxAudit = fencingInt(t, row["id"])
		expected["worker_audit_events"] = append(expected["worker_audit_events"], map[string]any{"id": row["id"], "worker_id": f.worker.WorkerID, "credential_id": f.worker.CredentialID, "action": action, "created_at": clock(row["created_at"], false)})
	}
	if step >= 15 {
		audit("SESSION_FENCED")
	}
	hash := registrationRollbackHash(t, f.next)
	if step >= 16 {
		row := fencingIDRow(t, actual, "worker_sessions", "id", f.next.SessionID)
		expected["worker_sessions"] = append(expected["worker_sessions"], map[string]any{"id": f.next.SessionID, "worker_id": f.worker.WorkerID, "generation": 2, "created_at": clock(row["created_at"], false), "fenced_at": nil, "registration_hash": hash, "heartbeat_sequence": 0, "heartbeat_request_id": nil, "heartbeat_hash": nil})
	}
	if step >= 17 {
		row := fencingIDRow(t, actual, "workers", "id", f.worker.WorkerID)
		caps := map[string]bool{}
		for _, c := range f.next.Capabilities {
			caps[c] = true
		}
		setFencingFields(fencingIDRow(t, expected, "workers", "id", f.worker.WorkerID), map[string]any{"current_session_id": f.next.SessionID, "state": "REGISTERING", "reconciliation_complete": false, "runtime_healthy": false, "disk_pressure": false, "last_heartbeat_at": clock(row["last_heartbeat_at"], false), "cpu_millis": 3000, "memory_mib": 6144, "scratch_mib": 12288, "slots": 2, "capabilities": caps})
	}
	if step >= 18 {
		row := fencingIDRow(t, actual, "worker_registrations", "request_id", f.next.RequestID)
		expected["worker_registrations"] = append(expected["worker_registrations"], map[string]any{"worker_id": f.worker.WorkerID, "request_id": f.next.RequestID, "session_id": f.next.SessionID, "request_hash": hash, "created_at": clock(row["created_at"], false)})
	}
	if step >= 19 {
		audit("SESSION_REGISTERED")
	}
	canonical := func(rows fencingRollbackRows) map[string][]string {
		tables := map[string][]string{}
		for table, records := range rows {
			encoded := []string{}
			for _, record := range records {
				body, err := json.Marshal(record)
				if err != nil {
					t.Fatal(err)
				}
				encoded = append(encoded, string(body))
			}
			slices.Sort(encoded)
			tables[table] = encoded
		}
		return tables
	}
	want, got := canonical(expected), canonical(actual)
	if !reflect.DeepEqual(want, got) {
		for table, rows := range want {
			if !reflect.DeepEqual(rows, got[table]) {
				t.Fatalf("fencing prefix %d changed unexpected %s rows\nwant %v\ngot %v", step, table, rows, got[table])
			}
		}
		t.Fatal("fencing prefix changed application table inventory")
	}
	return delays
}

func TestTakeoverFencingRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	names := []string{"job_0_attempt_finished", "job_0_retry_scheduled", "job_0_attempt", "job_0_reservation", "job_0_job", "job_0_event", "job_1_attempt_finished", "job_1_retry_scheduled", "job_1_attempt", "job_1_reservation", "job_1_job", "job_1_event", "old_session", "approval_used", "fenced_audit", "new_session", "worker", "registration_alias", "registered_audit", "commit"}
	for index, name := range names {
		t.Run(name, func(t *testing.T) {
			pool, worker, original := readyAcquisitionWorker(t)
			ctx := context.Background()
			f := fencingRollbackFixture{worker: worker, old: original, next: original}
			for range 2 {
				job := queueAcquisitionJob(t, pool, func(j *spec.Job) {
					j.Spec.Resources = spec.Resources{CPUMillis: 500, MemoryMiB: 512, ScratchMiB: 1024}
					j.Spec.Retry = spec.Retry{MaxAttempts: 3, On: []string{"WORKER_LOST"}, InitialBackoffSeconds: 7, MaxBackoffSeconds: 19}
				})
				f.work = append(f.work, acquireSchedulerJob(t, pool, worker, original.SessionID, job.ID))
			}
			slices.SortFunc(f.work, func(a, b *WorkAssignment) int { return strings.Compare(a.Authority.JobID, b.Authority.JobID) })
			p := workerProvision()
			p.Name, p.CertificateSHA256[0] = "fencing-unrelated", p.CertificateSHA256[0]^1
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
			live := queueAcquisitionJob(t, pool, nil)
			acquireSchedulerJob(t, pool, other, otherRegistration.SessionID, live.ID)
			f.next.SessionID, f.next.RequestID = uuid.NewString(), uuid.NewString()
			f.next.Resources = spec.Resources{CPUMillis: 3000, MemoryMiB: 6144, ScratchMiB: 12288}
			f.next.Slots = 2
			if err := ApproveSessionTakeover(ctx, pool, worker.WorkerID, original.SessionID, f.next.SessionID); err != nil {
				t.Fatal(err)
			}
			// Seed a distinct counter key so the row model also protects retained
			// aggregate history unrelated to this takeover's WORKER_LOST outcomes.
			if _, err := pool.Exec(ctx, "INSERT INTO platform_lifecycle_counters(kind,reason,value) VALUES('attempt_finished','APPLICATION_EXIT',7)"); err != nil {
				t.Fatal(err)
			}
			before := rollbackRows(t, pool)
			boundaries := fencingRollbackBoundaries(f)
			if len(boundaries) != len(names) || boundaries[index].name != name {
				t.Fatal("fencing boundary inventory drift")
			}
			b := boundaries[index]
			remove := installFencingRollbackFault(t, pool, b)
			var started, finished time.Time
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started); err != nil {
				t.Fatal(err)
			}
			result, err := RegisterSession(ctx, pool, worker, f.next)
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&finished); err != nil {
				t.Fatal(err)
			}
			var pgerr *pgconn.PgError
			if !errors.As(err, &pgerr) || pgerr.Code != "PZ010" || pgerr.Message != "fixture fencing rollback" || result != (Session{}) {
				t.Fatal("takeover missed fault or exposed replacement session", result, err)
			}
			var pending struct {
				Table, Operation string
				Pending          json.RawMessage
			}
			if err := json.Unmarshal([]byte(pgerr.Detail), &pending); err != nil {
				t.Fatal(err)
			}
			if pending.Table != b.table || pending.Operation != b.observedOperation {
				t.Fatal("takeover fault reached wrong row operation", pending.Table, pending.Operation, b)
			}
			pendingDelays := assertFencingPrefix(t, before, pending.Pending, f, index+1, started, finished)
			if rollbackRows(t, pool) != before {
				t.Fatal("failed takeover changed counters, authority, capacity, retry timing or history")
			}
			remove()
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started); err != nil {
				t.Fatal(err)
			}
			accepted, err := RegisterSession(ctx, pool, worker, f.next)
			if err != nil || accepted != (Session{worker.WorkerID, f.next.SessionID, 2, true}) {
				t.Fatal("same-request takeover recovery", accepted, err)
			}
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&finished); err != nil {
				t.Fatal(err)
			}
			committed := rollbackRows(t, pool)
			recoveredDelays := assertFencingPrefix(t, before, []byte(committed), f, 20, started, finished)
			for attempt, delay := range pendingDelays {
				if recoveredDelays[attempt].Truncate(time.Microsecond) != delay.Truncate(time.Microsecond) {
					t.Fatal("same-attempt recovery changed deterministic retry delay", attempt, delay, recoveredDelays[attempt])
				}
			}
			if replay, err := RegisterSession(ctx, pool, worker, f.next); err != nil || replay != accepted || rollbackRows(t, pool) != committed {
				t.Fatal("takeover replay changed fencing, retries, counters or history", replay, err)
			}
			if _, err := RegisterSession(ctx, pool, worker, original); !errors.Is(err, ErrFenced) || rollbackRows(t, pool) != committed {
				t.Fatal("old session revived after replacement", err)
			}
			old := LeaseRenewal{SessionID: original.SessionID, RequestID: uuid.NewString(), Attempts: []AttemptAuthority{f.work[0].Authority, f.work[1].Authority}}
			if grants, err := RenewLeases(ctx, pool, worker, old); !errors.Is(err, ErrFenced) || len(grants) != 0 || rollbackRows(t, pool) != committed {
				t.Fatal("old session renewed quarantined work", grants, err)
			}
			if err := ApproveSessionTakeover(ctx, pool, worker.WorkerID, original.SessionID, f.next.SessionID); err != nil || rollbackRows(t, pool) != committed {
				t.Fatal("used approval replay changed stored authority", err)
			}
		})
	}
}

func TestReaperEmitsUTCRetryEligibility(t *testing.T) {
	pool, worker, registration := readyAcquisitionWorker(t)
	ctx := context.Background()
	config := pool.Config()
	previous := config.AfterConnect
	config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if previous != nil {
			if err := previous(ctx, conn); err != nil {
				return err
			}
		}
		// Force a non-UTC decode without changing process-global time.Local.
		// The regression must also catch the bug on hosts and CI that use UTC.
		conn.TypeMap().RegisterType(&pgtype.Type{Name: "timestamptz", OID: pgtype.TimestamptzOID, Codec: &pgtype.TimestamptzCodec{ScanLocation: time.FixedZone("fixture", -4*60*60)}})
		return nil
	}
	reaperPool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer reaperPool.Close()
	var decoded time.Time
	if err := reaperPool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&decoded); err != nil {
		t.Fatal(err)
	}
	if _, offset := decoded.Zone(); offset != -4*60*60 {
		t.Fatal("UTC regression fixture did not exercise a non-UTC decode", decoded)
	}
	job := queueAcquisitionJob(t, pool, nil)
	work := acquireSchedulerJob(t, pool, worker, registration.SessionID, job.ID)
	// Accelerate only fixture expiry to exercise the real reaper without a wait.
	if _, err := pool.Exec(ctx, "UPDATE attempts SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", work.Authority.AttemptID); err != nil {
		t.Fatal(err)
	}
	if count, err := ReapExpiredAttempts(ctx, reaperPool, 1); err != nil || count != 1 {
		t.Fatal("fixture expiry was not reaped", count, err)
	}
	var event string
	var eligibility, finished time.Time
	if err := pool.QueryRow(ctx, `SELECT e.payload->>'nextEligibleAt',j.next_eligible_at,a.finished_at
 FROM jobs j JOIN attempts a ON a.job_id=j.id JOIN job_events e ON e.job_id=j.id AND e.attempt_id=a.id
 WHERE j.id=$1 AND e.type='ATTEMPT_LOST'`, job.ID).Scan(&event, &eligibility, &finished); err != nil {
		t.Fatal(err)
	}
	parsed := fencingTime(t, event, finished.Add(2500*time.Millisecond), finished.Add(5*time.Second))
	if !parsed.Truncate(time.Microsecond).Equal(eligibility) {
		t.Fatal("reaper event and database disagree on retry eligibility", event, eligibility)
	}
}
