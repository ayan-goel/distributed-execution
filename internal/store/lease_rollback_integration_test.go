//go:build integration

package store

import (
	"context"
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

func installLeaseRollbackFault(t *testing.T, pool *pgxpool.Pool, r LeaseRenewal, stage string) func() {
	t.Helper()
	ctx := context.Background()
	var schema string
	if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	// INVARIANT: intentional write failures must remain in the disposable schema.
	if !strings.HasPrefix(schema, "test_") || schema != pool.Config().ConnConfig.RuntimeParams["search_path"] {
		t.Fatal("refusing lease fault outside isolated fixture")
	}
	table, operation, predicate := "worker_lease_requests", "INSERT", "NEW.request_id='"+r.RequestID+"'::uuid"
	switch stage {
	case "first_lease", "second_lease":
		index := 0
		if stage == "second_lease" {
			index = 1
		}
		table, operation, predicate = "attempts", "UPDATE", "NEW.id='"+r.Attempts[index].AttemptID+"'::uuid"
	case "response":
		operation = "UPDATE"
	}
	// Fixture UUIDs select the exact request and batch order. The pending rows
	// distinguish failure at this write from an earlier unrelated error.
	body := fmt.Sprintf(`CREATE FUNCTION fixture_lease_rollback() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF %s THEN
 RAISE EXCEPTION 'fixture lease rollback' USING ERRCODE='PZ005',DETAIL=(SELECT json_build_object(
 'claims',count(*),'results',jsonb_agg(results)->0,
 'leases',(SELECT json_agg(lease_expires_at ORDER BY array_position(ARRAY['%s'::uuid,'%s'::uuid],id)) FROM attempts WHERE id IN ('%s'::uuid,'%s'::uuid)))::text
 FROM worker_lease_requests WHERE request_id='%s'::uuid); END IF; RETURN NEW; END $$`, predicate,
		r.Attempts[0].AttemptID, r.Attempts[1].AttemptID, r.Attempts[0].AttemptID, r.Attempts[1].AttemptID, r.RequestID)
	if _, err := pool.Exec(ctx, body); err != nil {
		t.Fatal(err)
	}
	trigger := "CREATE TRIGGER fixture_lease_rollback AFTER " + operation + " ON " + table + " FOR EACH ROW EXECUTE FUNCTION fixture_lease_rollback()"
	if stage == "commit" {
		trigger = "CREATE CONSTRAINT TRIGGER fixture_lease_rollback AFTER INSERT ON worker_lease_requests DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fixture_lease_rollback()"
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
		if _, err := pool.Exec(context.Background(), "DROP TRIGGER fixture_lease_rollback ON "+table); err != nil {
			t.Fatal(err)
		}
		removed = true
	}
	t.Cleanup(remove)
	return remove
}

func leaseRowsOutsideRenewal(t *testing.T, snapshot string, authorities []AttemptAuthority) map[string]json.RawMessage {
	t.Helper()
	var tables map[string]json.RawMessage
	if err := json.Unmarshal([]byte(snapshot), &tables); err != nil {
		t.Fatal(err)
	}
	var attempts []map[string]json.RawMessage
	if err := json.Unmarshal(tables["attempts"], &attempts); err != nil {
		t.Fatal(err)
	}
	var normalized []string
	for _, row := range attempts {
		var id string
		if err := json.Unmarshal(row["id"], &id); err != nil {
			t.Fatal(err)
		}
		for _, a := range authorities {
			if id == a.AttemptID {
				// Renewal may extend only this field; phase, authority and capacity
				// must remain strict even when the returned grant looks correct.
				delete(row, "lease_expires_at")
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
	tables["attempts"] = body
	delete(tables, "worker_lease_requests")
	return tables
}

func TestLeaseRenewalRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for _, stage := range []string{"claim", "first_lease", "second_lease", "response", "commit"} {
		t.Run(stage, func(t *testing.T) {
			pool, worker, session := readyAcquisitionWorker(t)
			ctx := context.Background()
			var all []AttemptAuthority
			for range 3 {
				job := queueAcquisitionJob(t, pool, func(j *spec.Job) {
					j.Spec.Resources = spec.Resources{CPUMillis: 500, MemoryMiB: 512, ScratchMiB: 1024}
				})
				acquired, err := AcquireWork(ctx, pool, worker, AcquisitionRequest{SessionID: session.SessionID, RequestID: uuid.NewString()}, AcquisitionPolicy{})
				if err != nil || acquired.Assignment == nil || acquired.Assignment.Authority.JobID != job.ID {
					t.Fatal(acquired, err)
				}
				all = append(all, acquired.Assignment.Authority)
			}
			// An earlier successful batch seeds real replay history. The third
			// attempt remains unrelated to the new batch and must not be extended.
			if grants, err := RenewLeases(ctx, pool, worker, LeaseRenewal{SessionID: session.SessionID, RequestID: uuid.NewString(), Attempts: all}); err != nil || len(grants) != 3 {
				t.Fatal("seed history", grants, err)
			}
			r := LeaseRenewal{SessionID: session.SessionID, RequestID: uuid.NewString(), Attempts: []AttemptAuthority{all[1], all[0]}}
			originalLeases, originalPhases := make([]time.Time, 2), make([]time.Time, 2)
			for i, a := range r.Attempts {
				if err := pool.QueryRow(ctx, "SELECT lease_expires_at,phase_deadline FROM attempts WHERE id=$1", a.AttemptID).Scan(&originalLeases[i], &originalPhases[i]); err != nil {
					t.Fatal(err)
				}
			}
			before := rollbackRows(t, pool)
			remove := installLeaseRollbackFault(t, pool, r, stage)
			var failedStarted, failedFinished time.Time
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&failedStarted); err != nil {
				t.Fatal(err)
			}
			grants, err := RenewLeases(ctx, pool, worker, r)
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&failedFinished); err != nil {
				t.Fatal(err)
			}
			var pgerr *pgconn.PgError
			if !errors.As(err, &pgerr) || pgerr.Code != "PZ005" || pgerr.Message != "fixture lease rollback" || len(grants) != 0 {
				t.Fatal("renewal did not reach injected boundary without exposing grants", grants, err)
			}
			var pending struct {
				Claims  int          `json:"claims"`
				Results []LeaseGrant `json:"results"`
				Leases  []time.Time  `json:"leases"`
			}
			if err := json.Unmarshal([]byte(pgerr.Detail), &pending); err != nil {
				t.Fatal(err)
			}
			changed := 2
			if stage == "claim" {
				changed = 0
			} else if stage == "first_lease" {
				changed = 1
			}
			wantResults := 0
			if stage == "response" || stage == "commit" {
				wantResults = 2
			}
			if pending.Claims != 1 || len(pending.Results) != wantResults || len(pending.Leases) != 2 {
				t.Fatal("fault observed wrong claim/response prefix", pending)
			}
			for i, lease := range pending.Leases {
				if i < changed {
					assertRollbackPhaseDeadline(t, lease, originalLeases[i], failedStarted, failedFinished, 30*time.Second)
				} else if !lease.Equal(originalLeases[i]) {
					t.Fatal("fault observed premature lease extension", pending)
				}
			}
			if rollbackRows(t, pool) != before {
				t.Fatal("failed renewal changed leases, history or unrelated rows")
			}
			remove()
			var started, finished time.Time
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started); err != nil {
				t.Fatal(err)
			}
			accepted, err := RenewLeases(ctx, pool, worker, r)
			if err != nil || len(accepted) != 2 {
				t.Fatal("same-request recovery", accepted, err)
			}
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&finished); err != nil {
				t.Fatal(err)
			}
			for i, grant := range accepted {
				if grant.Authority != r.Attempts[i] || grant.Decision != "ACCEPTED" || grant.ServerTime.Before(started) || grant.ServerTime.After(finished) || !grant.LeaseExpiresAt.Equal(grant.ServerTime.Add(30*time.Second)) || !grant.PhaseDeadline.Equal(originalPhases[i]) {
					t.Fatal("recovery returned wrong authority, budget, phase or request time", grant)
				}
				var actual time.Time
				if err := pool.QueryRow(ctx, "SELECT lease_expires_at FROM attempts WHERE id=$1", grant.Authority.AttemptID).Scan(&actual); err != nil || !actual.Equal(grant.LeaseExpiresAt) {
					t.Fatal("grant differs from committed lease", actual, err)
				}
			}
			var history []byte
			var valid bool
			if err := pool.QueryRow(ctx, `SELECT results,worker_id=$2::uuid AND session_id=$3::uuid AND created_at BETWEEN $4 AND $5
 FROM worker_lease_requests WHERE request_id=$1`, r.RequestID, worker.WorkerID, r.SessionID, started, finished).Scan(&history, &valid); err != nil || !valid {
				t.Fatal("recovery history identity/time", valid, err)
			}
			var saved []LeaseGrant
			if err := json.Unmarshal(history, &saved); err != nil || !reflect.DeepEqual(saved, accepted) {
				t.Fatal("committed replay differs from accepted grants", saved, accepted, err)
			}
			committed := rollbackRows(t, pool)
			if !reflect.DeepEqual(leaseRowsOutsideRenewal(t, before, r.Attempts), leaseRowsOutsideRenewal(t, committed, r.Attempts)) {
				t.Fatal("renewal mutated phase, authority, capacity, immutable or unrelated rows")
			}
			assertHistoryRowAppended(t, before, committed, "worker_lease_requests")
			// Order is not part of replay identity; callers still receive their own
			// order, with the original grant bounds and fresh read timing metadata.
			r.Attempts = []AttemptAuthority{r.Attempts[1], r.Attempts[0]}
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started); err != nil {
				t.Fatal(err)
			}
			replayed, err := RenewLeases(ctx, pool, worker, r)
			if err != nil || len(replayed) != 2 {
				t.Fatal("reordered replay", replayed, err)
			}
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&finished); err != nil {
				t.Fatal(err)
			}
			for i, grant := range replayed {
				original := accepted[1-i]
				if grant.ServerTime.Before(started) || grant.ServerTime.After(finished) {
					t.Fatal("replay time outside request window", grant)
				}
				grant.ServerTime = original.ServerTime
				if !reflect.DeepEqual(grant, original) {
					t.Fatal("reordered replay changed grant", grant, original)
				}
			}
			if rollbackRows(t, pool) != committed {
				t.Fatal("replay changed stored leases/history")
			}
			conflict := r
			conflict.Attempts = slices.Clone(r.Attempts)
			conflict.Attempts[0].Generation++
			if grants, err := RenewLeases(ctx, pool, worker, conflict); !errors.Is(err, ErrConflict) || len(grants) != 0 {
				t.Fatal("changed batch reused request", grants, err)
			}
			if rollbackRows(t, pool) != committed {
				t.Fatal("conflicting replay changed stored rows")
			}
		})
	}
}
