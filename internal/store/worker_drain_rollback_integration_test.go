//go:build integration

package store

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func assertWorkerDrainRows(t *testing.T, before string, rows fencingRollbackRows, p Principal, worker, state string, step int, started, finished time.Time) WorkerDrain {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	setFencingFields(fencingIDRow(t, expected, "workers", "id", worker), map[string]any{"state": state, "drain_requested": true})
	if step >= 1 {
		appendWorkerRollbackAudit(t, expected, rows, worker, nil, "WORKER_DRAIN_REQUESTED", started, finished)
	}
	if step >= 2 {
		action := "WORKER_DRAIN_REQUESTED:" + worker
		event := fencingRow(t, rows, "audit_events", func(row map[string]any) bool { return row["action"] == action })
		var previous int64
		for _, row := range expected["audit_events"] {
			previous = max(previous, fencingInt(t, row["id"]))
		}
		// Rollback may consume an audit sequence value. Require a fresh identity
		// and exact operator/host scope while retaining every previous audit row.
		if fencingInt(t, event["id"]) <= previous {
			t.Fatal("drain reused a previous operator audit identity")
		}
		fencingTime(t, event["created_at"], started, finished)
		expected["audit_events"] = append(expected["audit_events"], map[string]any{"id": event["id"], "project_id": p.ProjectID, "token_id": p.TokenID, "action": action, "created_at": event["created_at"]})
	}
	assertUploadRowsEqual(t, expected, rows)
	return WorkerDrain{WorkerID: worker, State: state, DrainRequested: true}
}

func TestWorkerDrainRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for _, initial := range []string{"READY", "QUARANTINED"} {
		for index, name := range []string{"worker", "worker_audit", "operator_audit", "commit"} {
			t.Run(initial+"/"+name, func(t *testing.T) {
				pool, worker := workerAdminRollbackFixture(t)
				ctx := context.Background()
				raw, _, err := IssueToken(ctx, pool, "research", RoleOperator)
				if err != nil {
					t.Fatal(err)
				}
				p, err := Authenticate(ctx, pool, raw)
				if err != nil || p.Role != RoleOperator {
					t.Fatal("drain operator fixture", err)
				}
				state := "DRAINING"
				if initial != "READY" {
					// Inject the preexisting health state only; this tests preservation
					// of quarantine evidence, not a physical fault or cleanup transition.
					if _, err := pool.Exec(ctx, "UPDATE workers SET state=$2,reconciliation_complete=false WHERE id=$1", worker.WorkerID, initial); err != nil {
						t.Fatal(err)
					}
					state = initial
				}
				boundary := uploadRollbackBoundary{name: name, table: "workers", operation: "UPDATE", predicate: fmt.Sprintf("NEW.id='%s'::uuid", worker.WorkerID), deferred: name == "commit"}
				if name == "worker_audit" {
					boundary.table, boundary.operation, boundary.predicate = "worker_audit_events", "INSERT", fmt.Sprintf("NEW.worker_id='%s'::uuid AND NEW.action='WORKER_DRAIN_REQUESTED'", worker.WorkerID)
				} else if name == "operator_audit" {
					boundary.table, boundary.operation, boundary.predicate = "audit_events", "INSERT", fmt.Sprintf("NEW.action='WORKER_DRAIN_REQUESTED:%s'", worker.WorkerID)
				}
				remove := installUploadRollbackFault(t, pool, boundary)
				before := rollbackRows(t, pool)
				started := datasetRollbackClock(t, pool)
				result, err := RequestWorkerDrain(ctx, pool, p, worker.WorkerID)
				finished := datasetRollbackClock(t, pool)
				if result != (WorkerDrain{}) {
					t.Fatal("failed drain exposed uncommitted host intent", result)
				}
				pending := datasetRollbackPending(t, err, boundary)
				assertWorkerDrainRows(t, before, pending, p, worker.WorkerID, state, index, started, finished)
				if rollbackRows(t, pool) != before {
					t.Fatal("drain failure changed health, host authority, capacity or audit history")
				}
				remove()
				started = datasetRollbackClock(t, pool)
				result, err = RequestWorkerDrain(ctx, pool, p, worker.WorkerID)
				finished = datasetRollbackClock(t, pool)
				if err != nil {
					t.Fatal("drain did not recover", err)
				}
				committed := rollbackRows(t, pool)
				want := assertWorkerDrainRows(t, before, decodeFencingRows(t, []byte(committed)), p, worker.WorkerID, state, 3, started, finished)
				if result != want {
					t.Fatal("drain recovery lost health/intent identity", result, want)
				}
				if replay, err := RequestWorkerDrain(ctx, pool, p, worker.WorkerID); err != nil || replay != want || rollbackRows(t, pool) != committed {
					t.Fatal("drain replay changed authority, health, capacity or history", replay, err)
				}
			})
		}
	}
}
