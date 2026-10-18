//go:build integration

package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
)

type inspectVMFailure struct {
	pb.WorkerServiceServer
	f        *sweepDaemonFixture
	ready    chan struct{}
	root     string
	observed chan failedContainerInspection
}

func (s *inspectVMFailure) CompleteAttempt(ctx context.Context, request *pb.CompleteAttemptRequest) (*pb.CompleteAttemptResponse, error) {
	// Startup returns the owned root before this observation may proceed. Closing
	// ready publishes that path safely even when a tiny job exits immediately.
	select {
	case <-s.ready:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	var container string
	var observed failedContainerInspection
	observed.err = s.f.pool.QueryRow(ctx, "SELECT container_id FROM attempts WHERE id=$1 AND worker_id=$2", request.GetAuthority().GetAttemptId(), request.GetAuthority().GetWorkerId()).Scan(&container)
	if observed.err == nil {
		var body []byte
		body, observed.err = s.f.vms[0].command(ctx, "failure-info "+s.root+" "+container).Output()
		if observed.err == nil {
			observed.err = json.Unmarshal(body, &observed)
		}
	}
	// Observe before production acceptance, because normal cleanup removes the
	// container afterward and would erase independent Docker OOM evidence.
	select {
	case s.observed <- observed:
	default:
	}
	return s.WorkerServiceServer.CompleteAttempt(ctx, request)
}

type linuxVMFailureCase struct {
	name, reason string
	command      []string
	outputs      []spec.Output
	exit         int32
	oom          bool
}

func TestIndependentLinuxWorkerDistinguishesOOMFromExit137(t *testing.T) {
	for _, tc := range []linuxVMFailureCase{
		{name: "memory_limit", reason: "OOM", command: []string{"awk", "BEGIN { for (i=0; i<16777216; i++) a[i]=i }"}, exit: 137, oom: true},
		{name: "application_exit_137", reason: "APPLICATION_EXIT", command: []string{"sh", "-c", "exit 137"}, exit: 137},
	} {
		t.Run(tc.name, func(t *testing.T) { testIndependentLinuxWorkerFailure(t, tc) })
	}
}

func TestIndependentLinuxWorkerRejectsInvalidOutputs(t *testing.T) {
	for _, tc := range []struct{ name, command string }{
		{"missing", "true"},
		{"oversized", "head -c 4097 /dev/zero > /outputs/result"},
		{"symlink", "ln -s /etc/passwd /outputs/result"},
		{"directory", "mkdir /outputs/result"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testIndependentLinuxWorkerFailure(t, linuxVMFailureCase{
				reason: "OUTPUT_INVALID", command: []string{"sh", "-c", tc.command},
				outputs: []spec.Output{{Name: "result", Path: "/outputs/result", Required: true, MaxBytes: 4096}},
			})
		})
	}
}

func testIndependentLinuxWorkerFailure(t *testing.T, tc linuxVMFailureCase) {
	t.Helper()
	f := newIndependentSweepDaemonFixture(t)
	f.vms = f.vms[:1]
	f.job.Spec.Command, f.job.Spec.Args, f.job.Spec.Inputs, f.job.Spec.Outputs = tc.command, nil, nil, tc.outputs
	f.job.Spec.Retry.MaxAttempts = 2
	f.job.Spec.Retry.On = []string{"WORKER_LOST", "RUNTIME_UNAVAILABLE", "TRANSFER_FAILED"}
	f.job.Spec.Timeouts.StartupSeconds, f.job.Spec.Timeouts.ExecutionSeconds, f.job.Spec.Timeouts.FinalizationSeconds = 30, 30, 15
	body, _, err := f.job.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(f.root, "failure.json")
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	var submitted store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "submit", path, "--json"), &submitted); err != nil {
		t.Fatal(err)
	}
	service := &inspectVMFailure{WorkerServiceServer: workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects), f: f, ready: make(chan struct{}), observed: make(chan failedContainerInspection, 1)}
	daemons := f.startWorkers(t, service)
	service.root = daemons[0].vmRoot
	close(service.ready)
	ctx, cancel := context.WithTimeout(f.ctx, 90*time.Second)
	defer cancel()
	select {
	case observed := <-service.observed:
		if observed.err != nil || observed.State.Running || observed.State.OOMKilled != tc.oom || observed.State.ExitCode != tc.exit || observed.HostConfig.Memory != 128<<20 || observed.HostConfig.MemorySwap != 128<<20 {
			t.Fatalf("incorrect dedicated-VM Docker evidence: %+v", observed)
		}
		t.Logf("actual Linux Docker exit=%d OOMKilled=%t memory=128MiB swap=128MiB", observed.State.ExitCode, observed.State.OOMKilled)
	case <-ctx.Done():
		t.Fatal("no dedicated-VM failure completion")
	}
	for {
		var attempt, reason, state, reservation string
		var exit *int32
		var canonical, cleanup, quota, soft bool
		var count int
		err := f.pool.QueryRow(ctx, `SELECT a.id::text,j.state,coalesce(a.reason,''),a.exit_code,r.state,
			j.accepted_attempt_id IS NOT NULL OR j.accepted_manifest IS NOT NULL,a.cleanup_pending,
			w.capabilities ? 'scratch.quota',w.capabilities ? 'scratch.soft',(SELECT count(*) FROM attempts WHERE job_id=j.id)
			FROM jobs j JOIN attempts a ON a.job_id=j.id JOIN reservations r ON r.attempt_id=a.id JOIN workers w ON w.id=a.worker_id WHERE j.id=$1`, submitted.ID).
			Scan(&attempt, &state, &reason, &exit, &reservation, &canonical, &cleanup, &quota, &soft, &count)
		if err != nil {
			t.Fatal(err)
		}
		if state == "FAILED" {
			if reason != tc.reason || exit == nil || *exit != tc.exit || canonical || count != 1 || !quota || soft {
				t.Fatal("VM failure was retried, published or misclassified", state, reason, exit, canonical, count, quota, soft)
			}
			if !cleanup && reservation == "released" && f.vms[0].command(ctx, "cleanup-status "+service.root+" "+attempt).Run() == nil {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("VM failure or physical cleanup did not complete", state, reservation, cleanup)
		case <-time.After(100 * time.Millisecond):
		}
	}
	if tc.reason == "OUTPUT_INVALID" {
		var uploads int
		if err := f.pool.QueryRow(ctx, "SELECT count(*) FROM artifact_uploads u JOIN attempts a ON a.id=u.attempt_id WHERE a.job_id=$1 AND u.kind='OUTPUT'", submitted.ID).Scan(&uploads); err != nil || uploads != 0 {
			t.Fatal("invalid VM output crossed the upload boundary", uploads, err)
		}
	}
	t.Log("strict VM failure accepted once; no canonical result; reservation, container and quota workspace cleaned")
}
