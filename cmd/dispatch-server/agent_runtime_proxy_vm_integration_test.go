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
	"dispatch.local/dispatch/internal/client"
	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
)

func TestIndependentLinuxWorkerExecutesThroughRuntimeProxy(t *testing.T) {
	testIndependentLinuxWorkerRuntimeProxyExecution(t, "pass")
}

func TestIndependentLinuxWorkerRecoversLostDockerCreateReply(t *testing.T) {
	testIndependentLinuxWorkerRuntimeProxyExecution(t, "drop-create-reply")
}

func TestIndependentLinuxWorkerRecoversLostStartReplyAfterExit(t *testing.T) {
	testIndependentLinuxWorkerRuntimeProxyExecution(t, "drop-start-reply")
}

func testIndependentLinuxWorkerRuntimeProxyExecution(t *testing.T, mode string) {
	t.Helper()
	f := newIndependentSweepDaemonFixture(t)
	f.vms, f.vmRuntimeProxy = f.vms[:1], mode
	// Append makes an accidental second process execution visible in exact output.
	command := `printf 'runtime stdout\n'; printf 'runtime stderr\n' >&2; printf 'proxied\n' >> /outputs/result.txt`
	if mode != "drop-start-reply" {
		command += "; sleep 3"
	}
	f.job.Spec.Command = []string{"sh", "-c", command}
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
	var receipt client.DownloadReceipt
	if err := json.Unmarshal(f.runCLI(t, "artifacts", "download", completed.ID, "result", "--output", destination, "--json"), &receipt); err != nil {
		t.Fatal(err)
	}
	if body, err := os.ReadFile(destination); err != nil || string(body) != "proxied\n" || receipt.AttemptID != *completed.AcceptedAttemptID || receipt.Version == "" || receipt.Version == "null" {
		t.Fatal("runtime proxy changed exact workload output", err)
	}
	var observed struct {
		CreateRequests, CreateCommitted, DroppedCreateReplies, StartsForwarded, StartsRejected int
		StartsCommitted, DroppedStartReplies                                                   int
		StartExitedBeforeDrop                                                                  bool
		ContainerID                                                                            string
	}
	output, err := f.vms[0].command(f.ctx, "runtime-proxy-status "+daemon.vmRoot).CombinedOutput()
	wantDropped := 0
	if mode == "drop-create-reply" {
		wantDropped = 1
	}
	wantStartDropped := 0
	if mode == "drop-start-reply" {
		wantStartDropped = 1
	}
	if err != nil || json.Unmarshal(output, &observed) != nil || observed.CreateRequests != 1 || observed.CreateCommitted != 1 || observed.DroppedCreateReplies != wantDropped || observed.StartsForwarded != 1 || observed.StartsCommitted != 1 || observed.DroppedStartReplies != wantStartDropped || observed.StartExitedBeforeDrop != (wantStartDropped == 1) || observed.StartsRejected != 0 {
		t.Fatal("runtime recovery duplicated mutation or did not inject its actual lost reply", observed, err)
	}
	var valid bool
	if err := f.pool.QueryRow(f.ctx, `SELECT a.container_id=$2 AND a.exit_code=0 AND a.state='SUCCEEDED' AND r.state='released'
		AND w.capabilities ? 'scratch.quota' AND NOT w.capabilities ? 'scratch.soft'
		AND (SELECT count(*) FROM attempts WHERE job_id=a.job_id)=1
		AND (SELECT count(*) FROM attempt_completions WHERE attempt_id=a.id)=1
		AND (SELECT count(*) FROM artifacts x JOIN artifact_uploads u ON u.upload_id=x.upload_id WHERE u.attempt_id=a.id AND u.kind='OUTPUT')=1
		FROM attempts a JOIN reservations r ON r.attempt_id=a.id JOIN workers w ON w.id=a.worker_id WHERE a.id=$1`, *completed.AcceptedAttemptID, observed.ContainerID).Scan(&valid); err != nil || !valid {
		t.Fatal("accepted execution did not bind the same real Docker commit exactly once", valid, err)
	}
	ctx, cancel := context.WithTimeout(f.ctx, 15*time.Second)
	defer cancel()
	for f.vms[0].command(ctx, "cleanup-status "+daemon.vmRoot+" "+*completed.AcceptedAttemptID).Run() != nil {
		if ctx.Err() != nil {
			t.Fatal("proxied worker retained physical state")
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Logf("runtime mode=%s create requests/commits=%d/%d, create/start replies dropped=%d/%d, forwarded/committed starts=%d/%d, exited before drop=%t; exact accepted output and physical cleanup verified", mode, observed.CreateRequests, observed.CreateCommitted, observed.DroppedCreateReplies, observed.DroppedStartReplies, observed.StartsForwarded, observed.StartsCommitted, observed.StartExitedBeforeDrop)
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
