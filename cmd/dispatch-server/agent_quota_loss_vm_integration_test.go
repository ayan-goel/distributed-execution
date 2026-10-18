//go:build integration

package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
	"github.com/jackc/pgx/v5"
)

func TestIndependentLinuxWorkerStopsAfterActiveQuotaEnforcementLoss(t *testing.T) {
	f := newIndependentSweepDaemonFixture(t)
	f.vms = f.vms[:1]
	f.job.Spec.Command, f.job.Spec.Args, f.job.Spec.Inputs, f.job.Spec.Outputs = []string{"sleep", "120"}, nil, nil, nil
	f.job.Spec.Timeouts.StartupSeconds, f.job.Spec.Timeouts.ExecutionSeconds = 30, 180
	submit := func() store.JobRecord {
		t.Helper()
		body, _, err := f.job.Canonical()
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(f.root, "quota-loss.json")
		if err := os.WriteFile(path, body, 0600); err != nil {
			t.Fatal(err)
		}
		var job store.JobRecord
		if err := json.Unmarshal(f.runCLI(t, "submit", path, "--json"), &job); err != nil {
			t.Fatal(err)
		}
		return job
	}
	original := submit()
	service := &vmReconciliationProbe{WorkerServiceServer: workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects), vm: f.vms[0], observed: make(chan error, 1)}
	daemon := f.startWorkers(t, service)[0]
	ctx, cancel := context.WithTimeout(f.ctx, 60*time.Second)
	defer cancel()
	var attempt, container, session string
	for {
		err := f.pool.QueryRow(ctx, "SELECT id::text,container_id,session_id::text FROM attempts WHERE job_id=$1 AND state='RUNNING'", original.ID).Scan(&attempt, &container, &session)
		if err == nil {
			break
		}
		if err != pgx.ErrNoRows || ctx.Err() != nil {
			t.Fatal("quota-loss workload never reached RUNNING", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if daemon.inspect(container) != "true" {
		t.Fatal("quota fault did not target a running strict container")
	}
	output, err := f.vms[0].command(ctx, "quota-disable "+daemon.vmRoot).CombinedOutput()
	var flags struct{ Accounting, Enforcement bool }
	if err != nil || json.Unmarshal(output, &flags) != nil || !flags.Accounting || flags.Enforcement {
		t.Fatal("actual kernel enforcement did not disappear", err, string(output))
	}
	started, until := time.Now(), time.Now().Add(15*time.Second)
	for daemon.inspect(container) != "false" {
		if time.Now().After(until) {
			t.Fatal("strict worker kept running after enforcement loss", daemon.logs())
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Logf("actual project accounting retained; enforcement disabled; running container stopped within %s", time.Since(started).Round(time.Millisecond))
	daemon.stop()
	// A stopped process cannot make a fresh enforcement claim. Its replacement
	// must refuse startup while the same filesystem is still accounting-only.
	f.job.Spec.Command = []string{"true"}
	queued := submit()
	refused := daemon.restart()
	select {
	case <-refused.exited:
	case <-time.After(10 * time.Second):
		t.Fatal("strict startup did not reject disabled enforcement", refused.logs())
	}
	if !strings.Contains(refused.logs(), "worker local state or credential file unavailable") || strings.Contains(refused.logs(), "session_pending") || strings.Contains(refused.logs(), `"event":"ready"`) {
		t.Fatal("unsupported enforcement reached registration/readiness", refused.logs())
	}
	var sessions, attempts int
	var current, state string
	if err := f.pool.QueryRow(ctx, `SELECT w.current_session_id::text,(SELECT count(*) FROM worker_sessions WHERE worker_id=w.id),j.state,(SELECT count(*) FROM attempts WHERE job_id=j.id) FROM workers w JOIN jobs j ON j.id=$2 WHERE w.id=$1`, daemon.workerID, queued.ID).
		Scan(&current, &sessions, &state, &attempts); err != nil || current != session || sessions != 1 || state != "QUEUED" || attempts != 0 {
		t.Fatal("accounting-only startup consumed work or changed authority", current, sessions, state, attempts, err)
	}
	if output, err := f.vms[0].command(ctx, "quota-restore "+daemon.vmRoot).CombinedOutput(); err != nil {
		t.Fatal("cannot restore fixture enforcement", err, string(output))
	}
	service.target.Store(vmReconciliationTarget{previousSession: session, worker: daemon.workerID, root: daemon.vmRoot, attempt: attempt})
	replacement := refused.restart()
	var nextSession string
	for nextSession == "" {
		for _, line := range strings.Split(replacement.logs(), "\n") {
			var event struct {
				Event   string `json:"event"`
				Session string `json:"session_id"`
			}
			if json.Unmarshal([]byte(line), &event) == nil && event.Event == "session_pending" {
				nextSession = event.Session
			}
		}
		if ctx.Err() != nil {
			t.Fatal("restored strict worker did not request a new session", replacement.logs())
		}
		if nextSession == "" {
			time.Sleep(50 * time.Millisecond)
		}
	}
	var live bool
	if err := f.pool.QueryRow(ctx, "SELECT lease_expires_at>clock_timestamp() FROM attempts WHERE id=$1", attempt).Scan(&live); err != nil || !live {
		t.Fatal("quota-loss test missed its live-lease takeover window", err)
	}
	if err := store.ApproveSessionTakeover(ctx, f.pool, daemon.workerID, session, nextSession); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-service.observed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("quota recovery did not prove physical cleanup before readiness")
	}
	var completed store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "wait", queued.ID, "--timeout", "30s", "--poll-interval", "100ms", "--json"), &completed); err != nil || completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil {
		t.Fatal("restored strict capacity could not execute queued work", err, completed.State)
	}
	var oldState, reason, reservation, worker, acceptedSession string
	var cleanup, canonical, quota, soft bool
	var completions, oldAttempts int
	if err := f.pool.QueryRow(ctx, `SELECT a.state,coalesce(a.reason,''),r.state,a.cleanup_pending,j.accepted_attempt_id IS NOT NULL OR j.accepted_manifest IS NOT NULL,
		(SELECT count(*) FROM attempt_completions WHERE job_id=j.id),(SELECT count(*) FROM attempts WHERE job_id=j.id),w.capabilities ? 'scratch.quota',w.capabilities ? 'scratch.soft',n.worker_id::text,n.session_id::text
		FROM attempts a JOIN jobs j ON j.id=a.job_id JOIN reservations r ON r.attempt_id=a.id JOIN workers w ON w.id=a.worker_id JOIN attempts n ON n.id=$2 WHERE a.id=$1`, attempt, *completed.AcceptedAttemptID).
		Scan(&oldState, &reason, &reservation, &cleanup, &canonical, &completions, &oldAttempts, &quota, &soft, &worker, &acceptedSession); err != nil || oldState != "LOST" || reason != "WORKER_LOST" || reservation != "released" || cleanup || canonical || completions != 0 || oldAttempts != 1 || !quota || soft || worker != daemon.workerID || acceptedSession != nextSession {
		t.Fatal("quota recovery changed old results or bypassed strict cleanup", oldState, reason, reservation, cleanup, canonical, completions, oldAttempts, quota, soft, worker, acceptedSession, err)
	}
	var originalAfter store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "jobs", "get", original.ID, "--json"), &originalAfter); err != nil || originalAfter.State != "FAILED" || originalAfter.AcceptedAttemptID != nil {
		t.Fatal("original quota-loss job did not retain its permanent terminal outcome", err, originalAfter.State)
	}
	t.Log("active enforcement loss stops real execution; accounting-only restart exits before registration; restored enforcement cleans before readiness and executes queued work without soft fallback")
}
