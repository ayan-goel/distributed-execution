//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"dispatch.local/dispatch/internal/cli"
	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
)

func TestIndependentLinuxWorkerExecutesThroughRuntimeProxy(t *testing.T) {
	f := newIndependentSweepDaemonFixture(t)
	f.vms, f.vmRuntimeProxy = f.vms[:1], "pass"
	f.job.Spec.Command = []string{"sh", "-c", `printf 'runtime stdout\n'; printf 'runtime stderr\n' >&2; printf 'proxied\n' > /outputs/result.txt; sleep 3`}
	f.job.Spec.Outputs = []spec.Output{{Name: "result", Path: "/outputs/result.txt", Required: true, MaxBytes: 64}}
	f.job.Spec.Timeouts.StartupSeconds, f.job.Spec.Timeouts.ExecutionSeconds, f.job.Spec.Timeouts.FinalizationSeconds = 30, 30, 30
	submitted := submitVMFixtureJob(t, f)
	daemon := f.startWorkers(t, workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects))[0]
	var completed store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "wait", submitted.ID, "--timeout", "45s", "--poll-interval", "100ms", "--json"), &completed); err != nil || completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil {
		t.Fatal("actual worker could not execute through its private runtime proxy", err, completed.State, daemon.logs())
	}
	logs := string(f.runCLI(t, "logs", completed.ID))
	if !strings.Contains(logs, "runtime stdout") || !strings.Contains(logs, "runtime stderr") || strings.Contains(logs, "[logs incomplete") {
		t.Fatal("runtime proxy broke upgraded Docker attachment or complete log delivery")
	}
	destination := filepath.Join(f.root, "proxied-result.txt")
	f.runCLI(t, "artifacts", "download", completed.ID, "result", "--output", destination, "--json")
	if body, err := os.ReadFile(destination); err != nil || string(body) != "proxied\n" {
		t.Fatal("runtime proxy changed exact workload output", err)
	}
	if output, err := f.vms[0].command(f.ctx, "cleanup-status "+daemon.vmRoot+" "+*completed.AcceptedAttemptID).CombinedOutput(); err != nil {
		t.Fatal("proxied worker retained physical state", err, string(output))
	}
}

func TestIndependentLinuxWorkerRejectsRuntimeStart(t *testing.T) {
	f := newIndependentSweepDaemonFixture(t)
	f.vms, f.vmRuntimeProxy = f.vms[:1], "reject-start"
	f.job.Spec.Command, f.job.Spec.Args, f.job.Spec.Inputs, f.job.Spec.Outputs = []string{"true"}, nil, nil, nil
	f.job.Spec.Timeouts.StartupSeconds = 30
	submitted := submitVMFixtureJob(t, f)
	gate := &noisyVMGate{WorkerServiceServer: workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects),
		firstLog: make(chan string, 1), completion: make(chan *pb.CompleteAttemptRequest, 1), resume: make(chan struct{})}
	daemon := f.startWorkers(t, gate)[0]
	ctx, cancel := context.WithTimeout(f.ctx, 45*time.Second)
	defer cancel()
	var attempt string
	select {
	case request := <-gate.completion:
		attempt = request.GetAuthority().GetAttemptId()
		if request.Reason != pb.FailureReason_RUNTIME_UNAVAILABLE || request.ExitCode != nil || !request.Stopped || request.LogsComplete || len(request.Outputs) != 0 {
			t.Fatal("rejected start invented execution or missed runtime failure", request.GetReason(), request.ExitCode, request.LogsComplete)
		}
	case <-ctx.Done():
		t.Fatal("rejected runtime start did not seal stopped failure", daemon.logs())
	}
	// Independent Docker inventory must prove absence before failure acceptance
	// releases capacity; a database reservation is not physical cleanup evidence.
	if output, err := f.vms[0].command(ctx, "prestart-status "+daemon.vmRoot+" "+attempt).CombinedOutput(); err != nil {
		t.Fatal("rejected start left a container or invented output before acceptance", err, string(output))
	}
	var state struct{ CreateCommitted, StartsRejected, StartsForwarded int }
	output, err := f.vms[0].command(ctx, "runtime-proxy-status "+daemon.vmRoot).CombinedOutput()
	if err != nil || json.Unmarshal(output, &state) != nil || state.CreateCommitted != 1 || state.StartsRejected != 1 || state.StartsForwarded != 0 {
		t.Fatal("fixture did not reject exactly one real created container's start", state, err, string(output))
	}
	close(gate.resume)
	var completed store.JobRecord
	var rendered, diagnostic bytes.Buffer
	code := cli.Run(ctx, []string{"wait", submitted.ID, "--timeout", "15s", "--poll-interval", "100ms", "--json"}, f.env, &rendered, &diagnostic)
	if err := json.Unmarshal(rendered.Bytes(), &completed); err != nil || code != 1 || completed.State != "FAILED" || completed.AcceptedAttemptID != nil {
		t.Fatal("rejected start lost its failed CLI outcome", err, code, completed.State, diagnostic.String())
	}
	var valid bool
	if err := f.pool.QueryRow(ctx, `SELECT a.state='FAILED' AND a.reason='RUNTIME_UNAVAILABLE' AND a.exit_code IS NULL
		AND r.state='released' AND NOT a.cleanup_pending AND w.capabilities ? 'scratch.quota' AND NOT w.capabilities ? 'scratch.soft'
		AND (SELECT count(*) FROM attempts WHERE job_id=a.job_id)=1
		AND (SELECT count(*) FROM attempt_completions WHERE attempt_id=a.id)=1
		AND (SELECT count(*) FROM attempt_phase_reports WHERE attempt_id=a.id)=1
		AND NOT EXISTS(SELECT 1 FROM artifact_uploads WHERE attempt_id=a.id)
		FROM attempts a JOIN reservations r ON r.attempt_id=a.id JOIN workers w ON w.id=a.worker_id WHERE a.id=$1`, attempt).Scan(&valid); err != nil || !valid {
		t.Fatal("rejected start duplicated state, fabricated execution or leaked strict capacity", valid, err)
	}
	for f.vms[0].command(ctx, "cleanup-status "+daemon.vmRoot+" "+attempt).Run() != nil {
		if ctx.Err() != nil {
			t.Fatal("rejected start retained its quota workspace")
		}
		time.Sleep(100 * time.Millisecond)
	}
}
