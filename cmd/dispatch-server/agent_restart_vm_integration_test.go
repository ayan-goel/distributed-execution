//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
	"github.com/jackc/pgx/v5"
)

type vmReconciliationTarget struct{ previousSession, worker, root, attempt string }

type vmReconciliationProbe struct {
	pb.WorkerServiceServer
	vm       sweepVM
	target   atomic.Value
	checked  atomic.Bool
	observed chan error
}

func (s *vmReconciliationProbe) Heartbeat(ctx context.Context, request *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	target, ok := s.target.Load().(vmReconciliationTarget)
	if ok && request.GetSession().GetWorkerId() == target.worker && request.GetSession().GetSessionId() != target.previousSession && request.GetReconciliationComplete() && s.checked.CompareAndSwap(false, true) {
		// Observe physical cleanup before forwarding the readiness claim. A DB
		// reservation release alone cannot prove old containers/workspaces are gone.
		output, err := s.vm.command(ctx, "cleanup-status "+target.root+" "+target.attempt).CombinedOutput()
		if err != nil {
			err = fmt.Errorf("old VM execution survived readiness: %w: %s", err, output)
		}
		s.observed <- err
	}
	return s.WorkerServiceServer.Heartbeat(ctx, request)
}

func TestIndependentLinuxWorkerRestartCleansBeforeReadiness(t *testing.T) {
	testIndependentLinuxWorkerReconciliation(t, "")
}

func TestIndependentLinuxWorkerExecutionTimeoutCleansBeforeReadiness(t *testing.T) {
	testIndependentLinuxWorkerReconciliation(t, "EXECUTION_TIMEOUT")
}

func TestIndependentLinuxWorkerControlPartitionStopsBeforeLeaseExpiry(t *testing.T) {
	testIndependentLinuxWorkerReconciliation(t, "CONTROL_PARTITION")
}

func TestIndependentLinuxWorkerDatabaseOutageStopsBeforeLeaseExpiry(t *testing.T) {
	testIndependentLinuxWorkerReconciliation(t, "DATABASE_OUTAGE")
}

func testIndependentLinuxWorkerReconciliation(t *testing.T, scenario string) {
	t.Helper()
	partition := scenario == "CONTROL_PARTITION"
	databaseOutage := scenario == "DATABASE_OUTAGE"
	disconnected := partition || databaseOutage
	timeoutReason := scenario
	if disconnected {
		timeoutReason = ""
	}
	f := newIndependentSweepDaemonFixture(t)
	f.vms = f.vms[:1]
	var pauseDatabase, resumeDatabase func()
	if databaseOutage {
		pauseDatabase, resumeDatabase = newVMDependencyPause(t, "postgres")
	}
	var control *controlPartitionProxy
	if partition {
		f.vmControlEndpoint = func(endpoint string) string {
			control = newControlPartitionProxy(t, endpoint)
			return control.address
		}
	}
	f.job.Spec.Command, f.job.Spec.Args, f.job.Spec.Inputs, f.job.Spec.Outputs = []string{"sleep", "120"}, nil, nil, nil
	f.job.Spec.Timeouts.StartupSeconds, f.job.Spec.Timeouts.ExecutionSeconds = 30, 180
	if timeoutReason != "" {
		// A permanent phase timeout must stay distinct from retryable worker loss.
		// Exercise the real server reaper without shortening any issued lease.
		f.job.Spec.Timeouts.ExecutionSeconds, f.job.Spec.TerminationGraceSeconds = 5, 1
		f.job.Spec.Retry.MaxAttempts = 2
		f.job.Spec.Retry.On = []string{"WORKER_LOST", "RUNTIME_UNAVAILABLE", "TRANSFER_FAILED"}
	}
	if timeoutReason != "" || disconnected {
		reaperCtx, stop := context.WithCancel(f.ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			runLeaseReaper(reaperCtx, f.pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
		}()
		t.Cleanup(func() { stop(); <-done })
	}
	body, _, err := f.job.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(f.root, "restart.json")
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	var submitted store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "submit", path, "--json"), &submitted); err != nil {
		t.Fatal(err)
	}
	service := &vmReconciliationProbe{WorkerServiceServer: workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects), vm: f.vms[0], observed: make(chan error, 1)}
	daemon := f.startWorkers(t, service)[0]
	ctx, cancel := context.WithTimeout(f.ctx, 90*time.Second)
	defer cancel()
	var attempt, container, oldSession string
	for {
		err := f.pool.QueryRow(ctx, "SELECT id::text,container_id,session_id::text FROM attempts WHERE job_id=$1 AND state='RUNNING'", submitted.ID).Scan(&attempt, &container, &oldSession)
		if err == nil {
			break
		}
		if err != pgx.ErrNoRows || ctx.Err() != nil {
			t.Fatal("VM job never reached RUNNING", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	var issuedExpiry, outageDeadline time.Time
	if disconnected {
		// RUNNING may commit before its reply reaches the agent. Observe a fresh
		// execution-phase renewal after the five-second RPC window before cutting
		// established control, rather than racing the phase handoff itself.
		for {
			var renewed bool
			err := f.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM worker_lease_requests l CROSS JOIN LATERAL jsonb_array_elements(l.results) g
				JOIN attempt_phase_reports p ON p.attempt_id=$1 AND p.phase='RUNNING' JOIN attempts a ON a.id=p.attempt_id
				WHERE l.worker_id=$2 AND l.session_id=$3 AND l.created_at>p.created_at+interval '5 seconds'
				AND g->'Authority'->>'attemptId'=a.id::text AND g->>'Decision'='ACCEPTED' AND (g->>'PhaseDeadline')::timestamptz=a.phase_deadline)`, attempt, daemon.workerID, oldSession).Scan(&renewed)
			if err != nil {
				t.Fatal(err)
			}
			if renewed {
				break
			}
			if ctx.Err() != nil {
				t.Fatal("worker did not establish renewed RUNNING authority")
			}
			time.Sleep(100 * time.Millisecond)
		}
		if daemon.inspect(container) != "true" {
			t.Fatal("partition precondition lost its running container")
		}
		if partition {
			// Cut only control bytes; reachable Docker independently proves stopping.
			if control.cut() == 0 {
				t.Fatal("partition did not cut a live control connection")
			}
		} else {
			var remaining float64
			observed := time.Now()
			if err := f.pool.QueryRow(ctx, "SELECT lease_expires_at,extract(epoch FROM lease_expires_at-clock_timestamp())::float8 FROM attempts WHERE id=$1", attempt).Scan(&issuedExpiry, &remaining); err != nil || remaining < 20 {
				t.Fatal("database fault did not retain a fresh real lease", remaining, err)
			}
			outageDeadline = observed.Add(time.Duration(remaining * float64(time.Second)))
			pauseDatabase()
			probe, stopProbe := context.WithTimeout(ctx, 500*time.Millisecond)
			err := f.pool.Ping(probe)
			stopProbe()
			if err == nil {
				t.Fatal("actual database still answered during its outage")
			}
		}
	}
	if timeoutReason != "" || disconnected {
		for daemon.inspect(container) != "false" {
			select {
			case <-daemon.exited:
				// Exit can race a successful physical stop after the first inspect.
				if daemon.inspect(container) == "true" {
					t.Fatal("worker exited while its container still ran", daemon.logs())
				}
			default:
			}
			if ctx.Err() != nil {
				t.Fatal("strict worker did not stop its expired container")
			}
			time.Sleep(100 * time.Millisecond)
		}
		if partition {
			var remaining float64
			var state string
			if err := f.pool.QueryRow(ctx, "SELECT extract(epoch FROM lease_expires_at-clock_timestamp())::float8,state FROM attempts WHERE id=$1", attempt).Scan(&remaining, &state); err != nil || remaining <= 0 || state != "RUNNING" || control.rejected.Load() == 0 {
				t.Fatal("control-only stop did not precede lease expiry with reconnect attempts", remaining, state, control.rejected.Load(), err)
			}
			t.Logf("strict VM stopped its reachable container with %.3fs of server lease remaining", remaining)
		}
		if databaseOutage {
			if remaining := time.Until(outageDeadline); remaining <= 0 {
				t.Fatal("database outage did not stop execution before the last issued lease expired")
			} else {
				t.Logf("actual PostgreSQL outage stopped reachable Docker with %.3fs of issued lease remaining", remaining.Seconds())
			}
			// Keep the real database frozen through expiry. Kill only this agent
			// before restoration so an in-flight retry cannot obscure reaper fencing.
			daemon.stop()
			for time.Now().Before(outageDeadline.Add(time.Second)) {
				if ctx.Err() != nil {
					t.Fatal("outage exceeded fixture deadline")
				}
				time.Sleep(100 * time.Millisecond)
			}
			resumeDatabase()
		}
		for {
			var state, reason, reservation string
			var cleanup bool
			if err := f.pool.QueryRow(ctx, `SELECT a.state,coalesce(a.reason,''),r.state,a.cleanup_pending FROM attempts a JOIN reservations r ON r.attempt_id=a.id WHERE a.id=$1`, attempt).Scan(&state, &reason, &reservation, &cleanup); err != nil {
				t.Fatal(err)
			}
			wantState, wantReason := "FAILED", timeoutReason
			if disconnected {
				wantState, wantReason = "LOST", "WORKER_LOST"
			}
			if state == wantState && reason == wantReason && reservation == "quarantined" && cleanup {
				if databaseOutage {
					var expiry, finished time.Time
					if err := f.pool.QueryRow(ctx, "SELECT lease_expires_at,finished_at FROM attempts WHERE id=$1", attempt).Scan(&expiry, &finished); err != nil || !expiry.Equal(issuedExpiry) || finished.Before(expiry) {
						t.Fatal("database outage renewed unavailable authority or fenced before natural expiry", err)
					}
				}
				break
			}
			if ctx.Err() != nil {
				t.Fatal("server did not quarantine the permanent execution timeout", state, reason, reservation, cleanup)
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Log("strict worker stopped expired container; production reaper fenced authority with quarantined capacity")
	}
	daemon.stop()
	if timeoutReason == "" && !disconnected && daemon.inspect(container) != "true" {
		t.Fatal("agent kill did not leave its real container running")
	}
	if partition {
		control.restore()
	}
	service.target.Store(vmReconciliationTarget{previousSession: oldSession, worker: daemon.workerID, root: daemon.vmRoot, attempt: attempt})
	replacement := daemon.restart()
	var newSession string
	for newSession == "" {
		for _, line := range strings.Split(replacement.logs(), "\n") {
			var event struct {
				Event, SessionID string
			}
			var wire map[string]string
			if json.Unmarshal([]byte(line), &wire) == nil {
				event.Event, event.SessionID = wire["event"], wire["session_id"]
			}
			if event.Event == "session_pending" {
				newSession = event.SessionID
			}
		}
		if ctx.Err() != nil {
			t.Fatal("replacement did not publish its new session", replacement.logs())
		}
		if newSession == "" {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if newSession == oldSession {
		t.Fatal("worker restart reused the old session")
	}
	var live bool
	if err := f.pool.QueryRow(ctx, "SELECT lease_expires_at>clock_timestamp() FROM attempts WHERE id=$1", attempt).Scan(&live); err != nil || live == disconnected {
		t.Fatal("reconciliation gate observed the wrong lease state", live, disconnected, err)
	}
	if !disconnected {
		if err := store.ApproveSessionTakeover(ctx, f.pool, daemon.workerID, oldSession, newSession); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case err := <-service.observed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("replacement never proved physical cleanup before readiness", replacement.logs())
	}
	for {
		var jobState, attemptState, reason, reservation, workerState, current string
		var cleanup, canonical, quota, soft, fenced, nextGeneration bool
		var attempts, completions int
		err := f.pool.QueryRow(ctx, `SELECT j.state,a.state,coalesce(a.reason,''),r.state,w.state,w.current_session_id::text,a.cleanup_pending,
			j.accepted_attempt_id IS NOT NULL OR j.accepted_manifest IS NOT NULL,w.capabilities ? 'scratch.quota',w.capabilities ? 'scratch.soft',
			old.fenced_at IS NOT NULL,new.generation=old.generation+1,(SELECT count(*) FROM attempts WHERE job_id=j.id),(SELECT count(*) FROM attempt_completions WHERE attempt_id=a.id)
			FROM attempts a JOIN jobs j ON j.id=a.job_id JOIN reservations r ON r.attempt_id=a.id JOIN workers w ON w.id=a.worker_id
			JOIN worker_sessions old ON old.id=a.session_id JOIN worker_sessions new ON new.id=w.current_session_id WHERE a.id=$1`, attempt).
			Scan(&jobState, &attemptState, &reason, &reservation, &workerState, &current, &cleanup, &canonical, &quota, &soft, &fenced, &nextGeneration, &attempts, &completions)
		if err != nil {
			t.Fatal(err)
		}
		if workerState == "READY" && current == newSession {
			wantState, wantReason := "LOST", "WORKER_LOST"
			if timeoutReason != "" {
				wantState, wantReason = "FAILED", timeoutReason
			}
			if jobState != "FAILED" || attemptState != wantState || reason != wantReason || reservation != "released" || cleanup || canonical || !quota || soft || !fenced || !nextGeneration || attempts != 1 || completions != 0 {
				t.Fatal("VM restart violated fencing, cleanup or publication invariants", jobState, attemptState, reason, reservation, cleanup, canonical, quota, soft, fenced, nextGeneration, attempts, completions)
			}
			break
		}
		if ctx.Err() != nil {
			t.Fatal("replacement never became ready", workerState, current)
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Logf("strict Linux reconciliation scenario=%q; session %s -> %s; old container/workspace absent before readiness, capacity released, no accepted stale result", scenario, oldSession, newSession)
}
