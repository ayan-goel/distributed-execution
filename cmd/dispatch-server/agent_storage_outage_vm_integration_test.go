//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"dispatch.local/dispatch/internal/client"
	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
)

func TestIndependentLinuxWorkerStorageOutageBoundsSpoolAndRecovers(t *testing.T) {
	f := newIndependentSweepDaemonFixture(t)
	f.vms = f.vms[:1]
	pause, resume := newVMDependencyPause(t, "objectstore")
	// The first generation has a finite noisy burst; recovery identifies itself
	// in immutable output bytes without repeating the interactive release gate.
	f.job.Spec.Command, f.job.Spec.Args, f.job.Spec.Inputs = []string{"sh", "-c", `release=0; trap 'release=1' USR1
printf 'generation=%s\n' "$DISPATCH_GENERATION" > /outputs/result.txt
if [ "$DISPATCH_GENERATION" = 1 ]; then
  printf 'ready\n'
  while [ "$release" = 0 ]; do sleep 0.1; done
  head -c 33554432 /dev/zero || true
fi
exit 0`}, nil, nil
	f.job.Spec.Outputs = []spec.Output{{Name: "result", Path: "/outputs/result.txt", Required: true, MaxBytes: 64}}
	f.job.Spec.Timeouts.StartupSeconds, f.job.Spec.Timeouts.ExecutionSeconds, f.job.Spec.Timeouts.FinalizationSeconds = 30, 30, 60
	f.job.Spec.Retry.MaxAttempts, f.job.Spec.Retry.On = 2, []string{"TRANSFER_FAILED"}
	f.job.Spec.Retry.InitialBackoffSeconds, f.job.Spec.Retry.MaxBackoffSeconds = 1, 1
	submitted := submitVMFixtureJob(t, f)
	gate := &noisyVMGate{WorkerServiceServer: workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects),
		firstLog: make(chan string, 1), completion: make(chan *pb.CompleteAttemptRequest, 1), resume: make(chan struct{})}
	daemon := f.startWorkers(t, gate)[0]
	ctx, cancel := context.WithTimeout(f.ctx, 100*time.Second)
	defer cancel()
	var attempt string
	select {
	case attempt = <-gate.firstLog:
	case <-ctx.Done():
		t.Fatal("storage outage workload never published its ready marker", daemon.logs())
	}
	var container string
	if err := f.pool.QueryRow(ctx, "SELECT container_id FROM attempts WHERE id=$1 AND state='RUNNING'", attempt).Scan(&container); err != nil {
		t.Fatal(err)
	}
	pause()
	probe, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	err := f.objects.CheckVersioning(probe)
	stop()
	if err == nil {
		t.Fatal("actual paused S3 still answered authenticated requests")
	}
	started := time.Now()
	if output, err := f.vms[0].command(ctx, "release-logs "+daemon.vmRoot+" "+container).CombinedOutput(); err != nil {
		t.Fatal("cannot release owned bounded producer", err, string(output))
	}
	select {
	case request := <-gate.completion:
		if request.GetAuthority().GetAttemptId() != attempt || !request.Stopped || request.ExitCode == nil || *request.ExitCode != 0 || request.Reason != pb.FailureReason_TRANSFER_FAILED || request.LogsComplete || len(request.Outputs) != 0 {
			t.Fatal("storage outage hid failed delivery or invented accepted output", request.GetReason(), request.ExitCode, request.LogsComplete, len(request.Outputs))
		}
	case <-ctx.Done():
		t.Fatal("storage outage did not seal a bounded transfer failure", daemon.logs())
	}
	// Keep the real service unavailable until the immutable failure is sealed.
	// Capture the retained private spool before successful completion can clean it.
	usage, err := f.vms[0].command(ctx, "log-usage "+daemon.vmRoot+" "+attempt).CombinedOutput()
	var spool int64
	if _, scanErr := fmt.Sscanf(string(usage), "%d", &spool); err != nil || scanErr != nil || spool < 1<<20 || spool > 64<<20 {
		t.Fatal("storage outage did not retain a bounded real spool", spool, err, scanErr)
	}
	logs, outputs := gate.logCreates.Load(), gate.outputCreates.Load()
	if logs < 2 || logs > 5 || outputs != 3 {
		t.Fatal("storage outage exceeded finite log/output retry budget", logs, outputs)
	}
	t.Logf("actual S3 outage sealed TRANSFER_FAILED after %.2fs, spool snapshot=%d bytes, log/output grant calls=%d/%d", time.Since(started).Seconds(), spool, logs, outputs)
	resume()
	close(gate.resume)
	var completed store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "wait", submitted.ID, "--timeout", "30s", "--poll-interval", "100ms", "--json"), &completed); err != nil || completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil || *completed.AcceptedAttemptID == attempt {
		t.Fatal("storage recovery did not execute the opt-in retry", err, completed.State)
	}
	var history store.AttemptHistory
	if err := json.Unmarshal(f.runCLI(t, "attempts", "list", submitted.ID, "--json"), &history); err != nil || len(history.Attempts) != 2 {
		t.Fatal("storage recovery duplicated or lost attempt history", err)
	}
	var failures int
	for _, item := range history.Attempts {
		if item.ID == attempt {
			failures++
			if item.State != "FAILED" || item.Reason == nil || *item.Reason != "TRANSFER_FAILED" || item.ExitCode == nil || *item.ExitCode != 0 || item.CleanupPending {
				t.Fatal("first storage failure lost execution or cleanup evidence", item)
			}
		}
	}
	var worker, session string
	var released bool
	var acknowledgements, originalOutputs int
	if err := f.pool.QueryRow(ctx, `SELECT n.worker_id::text,n.session_id::text,n.session_id=o.session_id AND n.generation=2 AND r.state='released' AND nr.state='released'
		AND w.capabilities ? 'scratch.quota' AND NOT w.capabilities ? 'scratch.soft',
		(SELECT count(*) FROM attempt_completions WHERE job_id=n.job_id),
		(SELECT count(*) FROM artifacts a JOIN artifact_uploads u ON u.upload_id=a.upload_id WHERE u.attempt_id=o.id AND u.kind='OUTPUT')
		FROM attempts n JOIN attempts o ON o.id=$1 JOIN reservations r ON r.attempt_id=o.id
		JOIN reservations nr ON nr.attempt_id=n.id JOIN workers w ON w.id=n.worker_id WHERE n.id=$2`, attempt, *completed.AcceptedAttemptID).
		Scan(&worker, &session, &released, &acknowledgements, &originalOutputs); err != nil || worker != daemon.workerID || session == "" || !released || failures != 1 || acknowledgements != 2 || originalOutputs != 0 {
		t.Fatal("storage recovery reused stale output or leaked/duplicated capacity", worker, released, failures, acknowledgements, originalOutputs, err)
	}
	reader, err := client.New(f.env("DISPATCH_URL"), f.env("DISPATCH_TOKEN"), true, nil)
	if err != nil {
		t.Fatal(err)
	}
	page, err := reader.ListLogs(ctx, attempt, "stdout", "")
	if err != nil || page.Completion == nil || page.Completion.LogsComplete || len(page.Segments) != 1 || page.HasMore {
		t.Fatal("failed attempt's public log catalog hid incomplete delivery or lost its ready segment", err)
	}
	var manifest struct {
		LogsComplete *bool `json:"logsComplete"`
	}
	if err := json.Unmarshal(completed.AcceptedManifest, &manifest); err != nil || manifest.LogsComplete == nil || !*manifest.LogsComplete {
		t.Fatal("successful recovery inherited the previous attempt's incomplete log status", err)
	}
	destination := filepath.Join(f.root, "recovered-result.txt")
	var receipt client.DownloadReceipt
	if err := json.Unmarshal(f.runCLI(t, "artifacts", "download", submitted.ID, "result", "--output", destination, "--json"), &receipt); err != nil {
		t.Fatal(err)
	}
	if body, err := os.ReadFile(destination); err != nil || string(body) != "generation=2\n" || receipt.AttemptID != *completed.AcceptedAttemptID || receipt.Version == "" || receipt.Version == "null" {
		t.Fatal("recovered result is not the exact accepted replacement version", err)
	}
	for _, id := range []string{attempt, *completed.AcceptedAttemptID} {
		for f.vms[0].command(ctx, "cleanup-status "+daemon.vmRoot+" "+id).Run() != nil {
			if ctx.Err() != nil {
				t.Fatal("storage recovery retained physical execution state", id)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}
