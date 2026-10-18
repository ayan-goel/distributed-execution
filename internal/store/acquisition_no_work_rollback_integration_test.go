//go:build integration

package store

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestAcquisitionNoWorkRollsBackResponseAndDeferredCommit(t *testing.T) {
	for _, reason := range []string{"QUEUE_EMPTY", "WORKER_NOT_READY"} {
		for _, stage := range []string{"response", "commit"} {
			t.Run(reason+"/"+stage, func(t *testing.T) {
				pool, worker, session := readyAcquisitionWorker(t)
				ctx := context.Background()
				liveJob := queueAcquisitionJob(t, pool, func(j *spec.Job) {
					j.Spec.Resources = spec.Resources{CPUMillis: 500, MemoryMiB: 512, ScratchMiB: 1024}
				})
				live := acquireSchedulerJob(t, pool, worker, session.SessionID, liveJob.ID)
				if reason == "WORKER_NOT_READY" {
					queueAcquisitionJob(t, pool, nil)
					// A draining fixture bypasses candidate selection while its existing
					// execution authority and reservation must remain untouched.
					if _, err := pool.Exec(ctx, "UPDATE workers SET drain_requested=true WHERE id=$1", worker.WorkerID); err != nil {
						t.Fatal(err)
					}
				}
				r := AcquisitionRequest{SessionID: session.SessionID, RequestID: uuid.NewString()}
				before := rollbackRows(t, pool)
				remove := installAcquisitionRollbackFault(t, pool, liveJob.ID, r, stage)
				result, err := AcquireWork(ctx, pool, worker, r, AcquisitionPolicy{})
				var pgerr *pgconn.PgError
				if !errors.As(err, &pgerr) || pgerr.Code != "PZ006" || pgerr.Message != "fixture assignment rollback" || result != (AcquisitionResult{}) {
					t.Fatal("no-work response did not reach injected boundary without exposing a result", result, err)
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
				if pending.Attempts != 1 || pending.Reservations != 1 || pending.Counter != 1 || pending.Sequence != 2 || pending.Events != 1 || pending.Requests != 1 || pending.State != "ACTIVE" || pending.Cursor != liveJob.ProjectID || pending.Current == nil || *pending.Current != live.Authority.AttemptID || !pending.Lease.Equal(live.LeaseExpiresAt) || !pending.Phase.Equal(live.PhaseDeadline) {
					t.Fatal("no-work fault changed existing assignment or missed request insertion", pending)
				}
				if rollbackRows(t, pool) != before {
					t.Fatal("failed no-work response changed replay history, authority, capacity or queued work")
				}
				remove()
				var started, finished time.Time
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started); err != nil {
					t.Fatal(err)
				}
				accepted, err := AcquireWork(ctx, pool, worker, r, AcquisitionPolicy{})
				if err != nil || accepted != (AcquisitionResult{NoWorkReason: reason}) {
					t.Fatal("same-request no-work recovery", accepted, err)
				}
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&finished); err != nil {
					t.Fatal(err)
				}
				expectedHash := fmt.Sprintf("%x", sha256.Sum256([]byte("dispatch.worker.v1.AcquireWork")))
				var valid bool
				if err := pool.QueryRow(ctx, `SELECT worker_id=$2::uuid AND session_id=$3::uuid AND attempt_id IS NULL
 AND no_work_reason=$4 AND request_hash=$5 AND created_at BETWEEN $6 AND $7
 FROM worker_requests WHERE request_id=$1`, r.RequestID, worker.WorkerID, session.SessionID, reason, expectedHash, started, finished).Scan(&valid); err != nil || !valid {
					t.Fatal("no-work replay row has wrong identity, reason, hash or time", valid, err)
				}
				committed := rollbackRows(t, pool)
				var oldTables, newTables map[string]json.RawMessage
				if err := json.Unmarshal([]byte(before), &oldTables); err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal([]byte(committed), &newTables); err != nil {
					t.Fatal(err)
				}
				delete(oldTables, "worker_requests")
				delete(newTables, "worker_requests")
				if !reflect.DeepEqual(oldTables, newTables) {
					t.Fatal("no-work recovery changed rows outside replay history")
				}
				assertHistoryRowAppended(t, before, committed, "worker_requests")
				// New work and restored readiness must not turn an earlier no-work
				// request into an assignment or spend another project turn.
				later := queueAcquisitionJob(t, pool, nil)
				if _, err := pool.Exec(ctx, "UPDATE workers SET drain_requested=false WHERE id=$1", worker.WorkerID); err != nil {
					t.Fatal(err)
				}
				ready := rollbackRows(t, pool)
				replay, err := AcquireWork(ctx, pool, worker, r, AcquisitionPolicy{})
				if err != nil || replay != accepted || rollbackRows(t, pool) != ready {
					t.Fatal("no-work replay consumed new work, changed reason, history or rotation", replay, err)
				}
				fresh, err := AcquireWork(ctx, pool, worker, AcquisitionRequest{SessionID: session.SessionID, RequestID: uuid.NewString()}, AcquisitionPolicy{})
				if err != nil || fresh.Assignment == nil || !fresh.NewAssignment || fresh.Assignment.Authority.JobID == liveJob.ID {
					t.Fatal("fresh request did not acquire available work", fresh, err)
				}
				if reason == "QUEUE_EMPTY" && fresh.Assignment.Authority.JobID != later.ID {
					t.Fatal("fresh request skipped the only queued job", fresh)
				}
			})
		}
	}
}
