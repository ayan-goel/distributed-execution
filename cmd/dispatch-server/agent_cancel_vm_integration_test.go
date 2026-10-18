//go:build integration

package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
	"github.com/jackc/pgx/v5"
)

func TestIndependentLinuxWorkerCancelsAndReusesCleanCapacity(t *testing.T) {
	f := newIndependentSweepDaemonFixture(t)
	f.vms = f.vms[:1]
	f.job.Spec.Command, f.job.Spec.Args, f.job.Spec.Inputs, f.job.Spec.Outputs = []string{"sleep", "120"}, nil, nil, nil
	f.job.Spec.Timeouts.ExecutionSeconds, f.job.Spec.TerminationGraceSeconds = 180, 1
	f.job.Spec.Retry.MaxAttempts = 2
	submit := func() store.JobRecord {
		t.Helper()
		body, _, err := f.job.Canonical()
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(f.root, "cancel.json")
		if err := os.WriteFile(path, body, 0600); err != nil {
			t.Fatal(err)
		}
		var job store.JobRecord
		if err := json.Unmarshal(f.runCLI(t, "submit", path, "--json"), &job); err != nil {
			t.Fatal(err)
		}
		return job
	}
	submitted := submit()
	daemon := f.startWorkers(t, workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects))[0]
	ctx, cancel := context.WithTimeout(f.ctx, 60*time.Second)
	defer cancel()
	var attempt, container string
	for {
		err := f.pool.QueryRow(ctx, "SELECT id::text,container_id FROM attempts WHERE job_id=$1 AND state='RUNNING'", submitted.ID).Scan(&attempt, &container)
		if err == nil {
			break
		}
		if err != pgx.ErrNoRows || ctx.Err() != nil {
			t.Fatal("cancellation job never reached RUNNING", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if daemon.inspect(container) != "true" {
		t.Fatal("cancellation did not target a real running container")
	}
	for range 2 {
		var response store.JobRecord
		if err := json.Unmarshal(f.runCLI(t, "cancel", submitted.ID, "--json"), &response); err != nil || response.ID != submitted.ID || response.State != "CANCELLING" && response.State != "CANCELLED" {
			t.Fatal("repeated live cancellation returned an invalid outcome", err, response.State)
		}
	}
	for {
		var jobState, attemptState, reason, reservation string
		var canonical, cleanup, quota, soft bool
		var attempts, completions int
		err := f.pool.QueryRow(ctx, `SELECT j.state,a.state,coalesce(a.reason,''),r.state,j.accepted_attempt_id IS NOT NULL OR j.accepted_manifest IS NOT NULL,a.cleanup_pending,
			w.capabilities ? 'scratch.quota',w.capabilities ? 'scratch.soft',(SELECT count(*) FROM attempts WHERE job_id=j.id),(SELECT count(*) FROM attempt_completions WHERE attempt_id=a.id)
			FROM jobs j JOIN attempts a ON a.job_id=j.id JOIN reservations r ON r.attempt_id=a.id JOIN workers w ON w.id=a.worker_id WHERE j.id=$1`, submitted.ID).
			Scan(&jobState, &attemptState, &reason, &reservation, &canonical, &cleanup, &quota, &soft, &attempts, &completions)
		if err != nil {
			t.Fatal(err)
		}
		if jobState == "CANCELLED" && reservation == "released" && !cleanup {
			if attemptState != "CANCELLED" || reason != "USER_CANCELLED" || canonical || !quota || soft || attempts != 1 || completions != 1 {
				t.Fatal("strict cancellation retried, published or lost its acknowledgement", attemptState, reason, canonical, quota, soft, attempts, completions)
			}
			if f.vms[0].command(ctx, "cleanup-status "+daemon.vmRoot+" "+attempt).Run() == nil {
				break
			}
		}
		if ctx.Err() != nil {
			t.Fatal("strict cancellation did not stop and clean its execution", jobState, reservation, cleanup)
		}
		time.Sleep(100 * time.Millisecond)
	}
	// Terminal repeats must not create new attempts or duplicate stop/audit events.
	// Keeping this proof separate from completion-race tests preserves its scope.
	for range 3 {
		var response store.JobRecord
		if err := json.Unmarshal(f.runCLI(t, "cancel", submitted.ID, "--json"), &response); err != nil || response.State != "CANCELLED" || response.AcceptedAttemptID != nil {
			t.Fatal("terminal cancellation repeat changed its outcome", err)
		}
	}
	var events, audits, attempts, completions int
	if err := f.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM job_events WHERE job_id=$1 AND type='CANCEL_REQUESTED'),(SELECT count(*) FROM audit_events WHERE action='JOB_CANCEL_REQUESTED'),
		(SELECT count(*) FROM attempts WHERE job_id=$1),(SELECT count(*) FROM attempt_completions WHERE job_id=$1)`, submitted.ID).Scan(&events, &audits, &attempts, &completions); err != nil || events != 1 || audits != 1 || attempts != 1 || completions != 1 {
		t.Fatal("cancellation repeated durable mutations", events, audits, attempts, completions, err)
	}
	f.job.Spec.Command = []string{"true"}
	next := submit()
	var completed store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "wait", next.ID, "--timeout", "30s", "--poll-interval", "100ms", "--json"), &completed); err != nil || completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil {
		t.Fatal("clean worker could not execute after cancellation", err, completed.State)
	}
	var worker string
	if err := f.pool.QueryRow(ctx, "SELECT worker_id::text FROM attempts WHERE id=$1", *completed.AcceptedAttemptID).Scan(&worker); err != nil || worker != daemon.workerID {
		t.Fatal("follow-up job did not reuse the same clean worker", worker, err)
	}
	t.Log("strict Linux live and terminal cancellation repeats preserve one acknowledgement/event/audit; physical cleanup precedes successful same-worker follow-up")
}
