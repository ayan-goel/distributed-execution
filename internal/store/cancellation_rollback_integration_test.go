//go:build integration

package store

import (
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

func installCancellationRollbackFault(t *testing.T, pool *pgxpool.Pool, job JobRecord, stage string) func() {
	t.Helper()
	ctx := context.Background()
	var schema string
	if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	// Faults intentionally reject mutation; the shared application schema must
	// never be a target even when the test database URL is externally configured.
	if !strings.HasPrefix(schema, "test_") || schema != pool.Config().ConnConfig.RuntimeParams["search_path"] {
		t.Fatal("refusing cancellation fault outside isolated fixture")
	}
	table, operation, predicate := "jobs", "UPDATE", "NEW.id='"+job.ID+"'::uuid"
	if stage == "event" {
		table, operation, predicate = "job_events", "INSERT", "NEW.job_id='"+job.ID+"'::uuid AND NEW.type='CANCEL_REQUESTED'"
	}
	if stage == "audit" {
		table, operation, predicate = "audit_events", "INSERT", "NEW.action='JOB_CANCEL_REQUESTED' AND NEW.project_id='"+job.ProjectID+"'::uuid"
	}
	// IDs originate from this fixture's UUID allocations. The detail independently
	// records the reached intent/event/audit prefix before the transaction rolls back.
	body := fmt.Sprintf(`CREATE FUNCTION fixture_cancel_rollback() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 IF %s THEN RAISE EXCEPTION 'fixture cancellation rollback' USING ERRCODE='PZ003', DETAIL=(
 SELECT json_build_object('state',state,'intent',cancel_requested,'sequence',event_sequence,
 'events',(SELECT count(*) FROM job_events WHERE job_id=j.id AND type='CANCEL_REQUESTED'),
 'audits',(SELECT count(*) FROM audit_events WHERE project_id=j.project_id AND action='JOB_CANCEL_REQUESTED'))::text
 FROM jobs j WHERE id='%s'::uuid); END IF; RETURN NEW; END $$`, predicate, job.ID)
	if _, err := pool.Exec(ctx, body); err != nil {
		t.Fatal(err)
	}
	trigger := "CREATE TRIGGER fixture_cancel_rollback AFTER " + operation + " ON " + table + " FOR EACH ROW EXECUTE FUNCTION fixture_cancel_rollback()"
	if stage == "commit" {
		trigger = "CREATE CONSTRAINT TRIGGER fixture_cancel_rollback AFTER UPDATE ON jobs DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fixture_cancel_rollback()"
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
		if _, err := pool.Exec(context.Background(), "DROP TRIGGER fixture_cancel_rollback ON "+table); err != nil {
			t.Fatal(err)
		}
		removed = true
	}
	t.Cleanup(remove)
	return remove
}

func cancellationRowsOutsideIntent(t *testing.T, snapshot, jobID string) map[string]json.RawMessage {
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
	for _, job := range jobs {
		var id string
		if err := json.Unmarshal(job["id"], &id); err != nil {
			t.Fatal(err)
		}
		if id == jobID {
			for _, field := range []string{"state", "cancel_requested", "event_sequence", "terminal_at"} {
				delete(job, field)
			}
		}
		row, err := json.Marshal(job)
		if err != nil {
			t.Fatal(err)
		}
		normalized = append(normalized, string(row))
	}
	// Normalize by identity-independent row content so changed cancellation fields
	// cannot reorder the snapshot and hide edits to another job or immutable fields.
	sort.Strings(normalized)
	body, err := json.Marshal(normalized)
	if err != nil {
		t.Fatal(err)
	}
	tables["jobs"] = body
	delete(tables, "job_events")
	delete(tables, "audit_events")
	return tables
}

func assertCancellationHistoryAppend(t *testing.T, before, after, table string) {
	t.Helper()
	var oldTables, newTables map[string]json.RawMessage
	if err := json.Unmarshal([]byte(before), &oldTables); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(after), &newTables); err != nil {
		t.Fatal(err)
	}
	var oldRows, newRows []json.RawMessage
	if err := json.Unmarshal(oldTables[table], &oldRows); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(newTables[table], &newRows); err != nil {
		t.Fatal(err)
	}
	if len(newRows) != len(oldRows)+1 {
		t.Fatal("cancellation did not append exactly one history row", table)
	}
	retained := map[string]int{}
	for _, row := range newRows {
		retained[string(row)]++
	}
	for _, row := range oldRows {
		retained[string(row)]--
		if retained[string(row)] < 0 {
			t.Fatal("cancellation changed existing history", table)
		}
	}
}

func TestCancellationRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for _, initial := range []string{"QUEUED", "RETRY_WAIT", "ACTIVE"} {
		for _, stage := range []string{"intent", "event", "audit", "commit"} {
			t.Run(initial+"/"+stage, func(t *testing.T) {
				pool, worker, session := readyAcquisitionWorker(t)
				ctx := context.Background()
				job := queueAcquisitionJob(t, pool, func(j *spec.Job) { j.Spec.Retry.MaxAttempts = 2; j.Spec.Retry.On = []string{"WORKER_LOST"} })
				if initial != "QUEUED" {
					assigned, err := AcquireWork(ctx, pool, worker, AcquisitionRequest{SessionID: session.SessionID, RequestID: uuid.NewString()}, AcquisitionPolicy{})
					if err != nil || assigned.Assignment == nil {
						t.Fatal(assigned, err)
					}
					if initial == "RETRY_WAIT" {
						// Accelerate only fixture expiry; production reaping establishes RETRY_WAIT.
						if _, err := pool.Exec(ctx, "UPDATE attempts SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", assigned.Assignment.Authority.AttemptID); err != nil {
							t.Fatal(err)
						}
						if count, err := ReapExpiredAttempts(ctx, pool, 1); err != nil || count != 1 {
							t.Fatal(count, err)
						}
					}
				}
				queueAcquisitionJob(t, pool, nil)
				// Seed real prior audit history so append-only preservation is not
				// vacuously satisfied by an empty audit table. Discard the raw token.
				if _, _, err := IssueToken(ctx, pool, "research", RoleRead); err != nil {
					t.Fatal(err)
				}
				var actual string
				var sequence, attemptCounter int64
				if err := pool.QueryRow(ctx, "SELECT state,event_sequence,attempt_counter FROM jobs WHERE id=$1", job.ID).Scan(&actual, &sequence, &attemptCounter); err != nil || actual != initial {
					t.Fatal("fixture state", actual, err)
				}
				before := rollbackRows(t, pool)
				remove := installCancellationRollbackFault(t, pool, job, stage)
				_, err := RequestCancellation(ctx, pool, job.ProjectID, job.ID)
				var pgerr *pgconn.PgError
				if !errors.As(err, &pgerr) || pgerr.Code != "PZ003" || pgerr.Message != "fixture cancellation rollback" {
					t.Fatal("cancellation did not reach injected boundary", err)
				}
				var pending struct {
					State    string `json:"state"`
					Intent   bool   `json:"intent"`
					Sequence int64  `json:"sequence"`
					Events   int    `json:"events"`
					Audits   int    `json:"audits"`
				}
				if err := json.Unmarshal([]byte(pgerr.Detail), &pending); err != nil {
					t.Fatal(err)
				}
				want := "CANCELLED"
				if initial == "ACTIVE" {
					want = "CANCELLING"
				}
				events, audits := 1, 1
				if stage == "intent" {
					events, audits = 0, 0
				}
				if stage == "event" {
					audits = 0
				}
				if pending.State != want || !pending.Intent || pending.Sequence != sequence+1 || pending.Events != events || pending.Audits != audits {
					t.Fatal("fault observed wrong mutation prefix", pending)
				}
				if rollbackRows(t, pool) != before {
					t.Fatal("failed cancellation changed state, history or capacity")
				}
				remove()
				var started, finished time.Time
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started); err != nil {
					t.Fatal(err)
				}
				cancelled, err := RequestCancellation(ctx, pool, job.ProjectID, job.ID)
				if err != nil {
					t.Fatal(err)
				}
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&finished); err != nil {
					t.Fatal(err)
				}
				if cancelled.QueueDiagnostics == nil || cancelled.QueueDiagnostics.AttemptCounter != attemptCounter || cancelled.QueueDiagnostics.AsOf.Before(started) || cancelled.QueueDiagnostics.AsOf.After(finished) {
					t.Fatal("cancellation diagnostics were not sampled in this request")
				}
				if cancelled.ID != job.ID || cancelled.ProjectID != job.ProjectID || cancelled.State != want || cancelled.SpecHash != job.SpecHash {
					t.Fatal("wrong cancellation response", cancelled)
				}
				var valid bool
				err = pool.QueryRow(ctx, `SELECT state=$2 AND cancel_requested AND event_sequence=$3 AND
     (($4 AND terminal_at IS NULL) OR (NOT $4 AND terminal_at BETWEEN $5 AND $6))
     AND (SELECT count(*) FROM job_events WHERE job_id=j.id AND type='CANCEL_REQUESTED')=1
     AND EXISTS(SELECT 1 FROM job_events WHERE job_id=j.id AND sequence=$3 AND type='CANCEL_REQUESTED' AND payload->>'previousState'=$7 AND payload->>'state'=$2 AND created_at BETWEEN $5 AND $6)
     AND (SELECT count(*) FROM audit_events WHERE project_id=j.project_id AND action='JOB_CANCEL_REQUESTED')=1
 AND EXISTS(SELECT 1 FROM audit_events WHERE project_id=j.project_id AND action='JOB_CANCEL_REQUESTED' AND created_at BETWEEN $5 AND $6)
     FROM jobs j WHERE id=$1`, job.ID, want, sequence+1, initial == "ACTIVE", started, finished, initial).Scan(&valid)
				if err != nil || !valid {
					t.Fatal("cancellation lost intent, event, audit or terminal timing", valid, err)
				}
				accepted := rollbackRows(t, pool)
				if !reflect.DeepEqual(cancellationRowsOutsideIntent(t, before, job.ID), cancellationRowsOutsideIntent(t, accepted, job.ID)) {
					t.Fatal("cancellation mutated immutable jobs, attempts, reservations or unrelated rows")
				}
				assertCancellationHistoryAppend(t, before, accepted, "job_events")
				assertCancellationHistoryAppend(t, before, accepted, "audit_events")
				var replayStarted, replayFinished time.Time
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&replayStarted); err != nil {
					t.Fatal(err)
				}
				replay, err := RequestCancellation(ctx, pool, job.ProjectID, job.ID)
				if err != nil {
					t.Fatal(err)
				}
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&replayFinished); err != nil {
					t.Fatal(err)
				}
				if replay.QueueDiagnostics == nil || replay.QueueDiagnostics.AsOf.Before(replayStarted) || replay.QueueDiagnostics.AsOf.After(replayFinished) {
					t.Fatal("replay diagnostics were not sampled in this request")
				}
				// AsOf is fresh read metadata, not a persisted cancellation mutation.
				// Keep diagnostic content strict while allowing its sampling clock to move.
				if replay.QueueDiagnostics != nil && cancelled.QueueDiagnostics != nil {
					if replay.QueueDiagnostics.AsOf.IsZero() || cancelled.QueueDiagnostics.AsOf.IsZero() {
						t.Fatal("missing diagnostic sample time")
					}
					diagnostics := *replay.QueueDiagnostics
					diagnostics.AsOf = cancelled.QueueDiagnostics.AsOf
					replay.QueueDiagnostics = &diagnostics
				}
				if err != nil || !reflect.DeepEqual(replay, cancelled) || rollbackRows(t, pool) != accepted {
					t.Fatal("repeated cancellation mutated durable outcome", replay, err)
				}
			})
		}
	}
}
