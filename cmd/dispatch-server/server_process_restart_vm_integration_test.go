//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/client"
	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"github.com/jackc/pgx/v5"
)

func waitProcessRunning(t *testing.T, f *sweepDaemonFixture, ctx context.Context, job string, after time.Time) (attempt, container, session string) {
	t.Helper()
	for {
		err := f.pool.QueryRow(ctx, `SELECT a.id::text,a.container_id,a.session_id::text FROM attempts a WHERE a.job_id=$1 AND a.state='RUNNING'
			AND EXISTS(SELECT 1 FROM worker_lease_requests l CROSS JOIN LATERAL jsonb_array_elements(l.results) g
			JOIN attempt_phase_reports p ON p.attempt_id=a.id AND p.phase='RUNNING'
			WHERE l.worker_id=a.worker_id AND l.session_id=a.session_id AND l.created_at>p.created_at+interval '5 seconds' AND l.created_at>$2
			AND g->'Authority'->>'attemptId'=a.id::text AND g->>'Decision'='ACCEPTED' AND (g->>'PhaseDeadline')::timestamptz=a.phase_deadline)`, job, after).Scan(&attempt, &container, &session)
		if err == nil {
			return
		}
		if err != pgx.ErrNoRows || ctx.Err() != nil {
			t.Fatal("worker never established renewed execution through the actual server", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestIndependentLinuxServerProcessPreservesActiveWorkAndResumesReaping(t *testing.T) {
	f := newIndependentSweepDaemonFixture(t)
	f.vms = f.vms[:1]
	// Only selected jobs wait for a fixed signal. The later held job lets the
	// restarted server prove periodic reaping using natural expiry, not SQL edits.
	f.job.Spec.Command, f.job.Spec.Args, f.job.Spec.Inputs = []string{"sh", "-c", `release=0; trap 'release=1' USR1
printf '%s\n' "$DISPATCH_JOB_ID" > /outputs/result.txt
if [ "$WAIT_RELEASE" = 1 ]; then
  printf 'ready\n'
  while [ "$release" = 0 ]; do sleep 0.1; done
fi`}, nil, nil
	f.job.Spec.Outputs = []spec.Output{{Name: "result", Path: "/outputs/result.txt", Required: true, MaxBytes: 64}}
	f.job.Spec.Timeouts.StartupSeconds, f.job.Spec.Timeouts.ExecutionSeconds, f.job.Spec.Timeouts.FinalizationSeconds = 120, 180, 30
	if f.job.Spec.Env == nil {
		f.job.Spec.Env = map[string]string{}
	}
	f.job.Spec.Env["WAIT_RELEASE"] = "1"
	active := submitVMFixtureJob(t, f)
	f.job.Spec.Env["WAIT_RELEASE"] = "0"
	queued := submitVMFixtureJob(t, f)
	f.job.Spec.Env["WAIT_RELEASE"] = "1"
	later := submitVMFixtureJob(t, f)
	pki := testWorkerPKI(t)
	p := newVMServerProcess(t, f, pki)
	useServerProcessHTTP(f, p)
	daemon := startVMForServerProcess(t, f, p, pki, "")
	ctx, cancel := context.WithTimeout(f.ctx, 100*time.Second)
	defer cancel()
	attempt, container, session := waitProcessRunning(t, f, ctx, active.ID, time.Unix(0, 0))
	if daemon.inspect(container) != "true" {
		t.Fatal("restart precondition lost its actual running container")
	}
	history := func() []byte {
		t.Helper()
		var body []byte
		if err := f.pool.QueryRow(ctx, "SELECT jsonb_agg(to_jsonb(e) ORDER BY sequence) FROM job_events e WHERE job_id=$1", active.ID).Scan(&body); err != nil {
			t.Fatal(err)
		}
		return body
	}
	before := history()
	oldPID := p.pid
	p.stop()
	var crashedAt time.Time
	if err := f.pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&crashedAt); err != nil {
		t.Fatal(err)
	}
	p.start(t)
	if p.pid == oldPID {
		t.Fatal("restart did not replace the actual server process")
	}
	resumed, resumedContainer, resumedSession := waitProcessRunning(t, f, ctx, active.ID, crashedAt)
	if resumed != attempt || resumedContainer != container || resumedSession != session || daemon.inspect(container) != "true" || !bytes.Equal(history(), before) {
		t.Fatal("server restart replaced live authority, stopped the container or changed committed history")
	}
	var pending int
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM jobs j WHERE id=ANY($1::uuid[]) AND state='QUEUED'
		AND NOT EXISTS(SELECT 1 FROM attempts WHERE job_id=j.id)`, []string{queued.ID, later.ID}).Scan(&pending); err != nil || pending != 2 {
		t.Fatal("restart consumed queued work or fabricated attempts", pending, err)
	}
	if output, err := f.vms[0].command(ctx, "release-logs "+daemon.vmRoot+" "+container).CombinedOutput(); err != nil {
		t.Fatal("cannot release the surviving owned workload", err, string(output))
	}
	accepted := make([]store.JobRecord, 0, 2)
	for _, job := range []store.JobRecord{active, queued} {
		var complete store.JobRecord
		if err := json.Unmarshal(f.runCLI(t, "wait", job.ID, "--timeout", "30s", "--poll-interval", "100ms", "--json"), &complete); err != nil || complete.State != "SUCCEEDED" || complete.AcceptedAttemptID == nil {
			t.Fatal("restarted server did not finish preserved work", err, complete.State)
		}
		accepted = append(accepted, complete)
		destination := filepath.Join(f.root, job.ID+".txt")
		var receipt client.DownloadReceipt
		if err := json.Unmarshal(f.runCLI(t, "artifacts", "download", job.ID, "result", "--output", destination, "--json"), &receipt); err != nil {
			t.Fatal(err)
		}
		if body, err := os.ReadFile(destination); err != nil || string(body) != job.ID+"\n" || receipt.AttemptID != *complete.AcceptedAttemptID {
			t.Fatal("restart changed accepted source/version identity", err)
		}
	}
	if *accepted[0].AcceptedAttemptID != attempt {
		t.Fatal("surviving work succeeded through a replacement attempt")
	}
	third, thirdContainer, oldSession := waitProcessRunning(t, f, ctx, later.ID, time.Unix(0, 0))
	daemon.stop()
	if daemon.inspect(thirdContainer) != "true" {
		t.Fatal("agent death did not retain the actual orphan for reaping")
	}
	var issued time.Time
	var remaining float64
	if err := f.pool.QueryRow(ctx, "SELECT lease_expires_at,extract(epoch FROM lease_expires_at-clock_timestamp())::float8 FROM attempts WHERE id=$1", third).Scan(&issued, &remaining); err != nil || remaining < 20 {
		t.Fatal("reaper proof did not retain a fresh natural lease", remaining, err)
	}
	for {
		var state, reason, reservation string
		var expiry time.Time
		var ended *time.Time
		err := f.pool.QueryRow(ctx, `SELECT a.state,coalesce(a.reason,''),r.state,a.lease_expires_at,a.finished_at FROM attempts a JOIN reservations r ON r.attempt_id=a.id WHERE a.id=$1`, third).Scan(&state, &reason, &reservation, &expiry, &ended)
		if err != nil {
			t.Fatal(err)
		}
		if state == "LOST" {
			if reason != "WORKER_LOST" || reservation != "quarantined" || !expiry.Equal(issued) || ended == nil || ended.Before(issued) {
				t.Fatal("restarted server reaped wrong authority or before natural expiry", reason, reservation, err)
			}
			break
		}
		if ctx.Err() != nil {
			t.Fatal("restarted executable did not resume periodic reaping")
		}
		time.Sleep(100 * time.Millisecond)
	}
	returned := daemon.restart()
	for {
		var clean bool
		if err := f.pool.QueryRow(ctx, `SELECT w.state='READY' AND w.current_session_id<>$2 AND r.state='released' AND NOT a.cleanup_pending
			AND j.state='FAILED' AND j.accepted_attempt_id IS NULL AND a.exit_code IS NULL
			AND NOT EXISTS(SELECT 1 FROM attempt_completions WHERE attempt_id=a.id)
			FROM attempts a JOIN jobs j ON j.id=a.job_id JOIN workers w ON w.id=a.worker_id JOIN reservations r ON r.attempt_id=a.id WHERE a.id=$1`, third, oldSession).Scan(&clean); err != nil {
			t.Fatal(err)
		}
		if clean {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("returning worker did not reconcile reaped capacity", returned.logs())
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, id := range []string{attempt, *accepted[1].AcceptedAttemptID, third} {
		if output, err := f.vms[0].command(ctx, "cleanup-status "+daemon.vmRoot+" "+id).CombinedOutput(); err != nil {
			t.Fatal("restarted server flow retained physical execution state", err, string(output))
		}
	}
	for _, original := range accepted {
		var final store.JobRecord
		if err := json.Unmarshal(f.runCLI(t, "jobs", "get", original.ID, "--json"), &final); err != nil || final.AcceptedAttemptID == nil || *final.AcceptedAttemptID != *original.AcceptedAttemptID || !bytes.Equal(final.AcceptedManifest, original.AcceptedManifest) {
			t.Fatal("reaping or worker return changed an accepted result", err)
		}
	}
	t.Log("actual restarted server preserved unexpired running authority/history and queued jobs; same worker completed both; later natural loss proves resumed periodic reaping and reconciled physical capacity")
}
