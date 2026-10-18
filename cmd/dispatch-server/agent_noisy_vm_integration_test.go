//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
	"google.golang.org/protobuf/proto"
)

type noisyVMGate struct {
	pb.WorkerServiceServer
	firstLog          chan string
	completion        chan *pb.CompleteAttemptRequest
	resume            chan struct{}
	logged, completed atomic.Bool
}

func (s *noisyVMGate) RegisterLogSegment(ctx context.Context, request *pb.RegisterLogSegmentRequest) (*pb.MutationResponse, error) {
	reply, err := s.WorkerServiceServer.RegisterLogSegment(ctx, request)
	if err == nil && s.logged.CompareAndSwap(false, true) {
		s.firstLog <- request.GetAuthority().GetAttemptId()
	}
	return reply, err
}

func (s *noisyVMGate) CompleteAttempt(ctx context.Context, request *pb.CompleteAttemptRequest) (*pb.CompleteAttemptResponse, error) {
	if s.completed.CompareAndSwap(false, true) {
		// Retain the real spool until its bounded physical usage is observed.
		// The normal RPC deadline still bounds a failed fixture observer.
		s.completion <- proto.Clone(request).(*pb.CompleteAttemptRequest)
		select {
		case <-s.resume:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.WorkerServiceServer.CompleteAttempt(ctx, request)
}

func TestIndependentLinuxWorkerBoundsNoisyLogProducer(t *testing.T) {
	f := newIndependentSweepDaemonFixture(t)
	f.vms = f.vms[:1]
	// Write valid output first, then wait for verified live-log publication. A
	// finite burst and explicit exit prevent logging failure from hanging the job.
	f.job.Spec.Command = []string{"sh", "-c", `release=0; trap 'release=1' USR1
printf 'completed\n' > /outputs/result.txt
printf 'ready\n'
while [ "$release" = 0 ]; do sleep 0.1; done
head -c 4194304 /dev/zero || true
exit 0`}
	f.job.Spec.Outputs = []spec.Output{{Name: "result", Path: "/outputs/result.txt", Required: true, MaxBytes: 64}}
	f.job.Spec.Timeouts.StartupSeconds, f.job.Spec.Timeouts.ExecutionSeconds, f.job.Spec.Timeouts.FinalizationSeconds = 30, 30, 30
	submitted := submitVMFixtureJob(t, f)
	gate := &noisyVMGate{WorkerServiceServer: workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects),
		firstLog: make(chan string, 1), completion: make(chan *pb.CompleteAttemptRequest, 1), resume: make(chan struct{})}
	daemon := f.startWorkers(t, gate)[0]
	ctx, cancel := context.WithTimeout(f.ctx, 60*time.Second)
	defer cancel()
	var attempt string
	select {
	case attempt = <-gate.firstLog:
	case <-ctx.Done():
		t.Fatal("bounded producer did not publish its ready marker", daemon.logs())
	}
	var container string
	if err := f.pool.QueryRow(ctx, "SELECT container_id FROM attempts WHERE id=$1 AND state='RUNNING'", attempt).Scan(&container); err != nil {
		t.Fatal("producer lost running authority before release", err)
	}
	if output, err := f.vms[0].command(ctx, "release-logs "+daemon.vmRoot+" "+container).CombinedOutput(); err != nil {
		t.Fatal("cannot release owned finite producer", err, string(output))
	}
	select {
	case request := <-gate.completion:
		if !request.Stopped || request.ExitCode == nil || *request.ExitCode != 0 || request.Reason != pb.FailureReason_FAILURE_REASON_UNSPECIFIED || len(request.Outputs) != 1 || !request.LogsComplete {
			t.Fatal("healthy finite log burst changed valid completion", request.GetReason(), request.ExitCode, request.LogsComplete)
		}
	case <-ctx.Done():
		t.Fatal("finite producer did not seal completion", daemon.logs())
	}
	usage, err := f.vms[0].command(ctx, "log-usage "+daemon.vmRoot+" "+attempt).CombinedOutput()
	var bytes int64
	if _, scanErr := fmt.Sscanf(string(usage), "%d", &bytes); err != nil || scanErr != nil || bytes < 0 || bytes > 64<<20 {
		t.Fatal("private log spool exceeded strict scratch budget", bytes, err, scanErr)
	}
	close(gate.resume)
	var completed store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "wait", submitted.ID, "--timeout", "30s", "--poll-interval", "100ms", "--json"), &completed); err != nil || completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil || *completed.AcceptedAttemptID != attempt {
		t.Fatal("healthy finite log producer did not publish valid result", err, completed.State)
	}
	var captured int64
	if err := f.pool.QueryRow(ctx, `SELECT coalesce(sum(u.size_bytes),0) FROM log_segments s JOIN artifact_uploads u ON u.upload_id=s.upload_id WHERE s.attempt_id=$1`, attempt).Scan(&captured); err != nil || captured < 4<<20 || captured > 5<<20 {
		t.Fatal("healthy finite burst did not retain its bounded log bytes", captured, err)
	}
	destination := filepath.Join(f.root, "result.txt")
	f.runCLI(t, "artifacts", "download", submitted.ID, "result", "--output", destination, "--json")
	if body, err := os.ReadFile(destination); err != nil || string(body) != "completed\n" {
		t.Fatal("log producer corrupted its valid output", err)
	}
	for f.vms[0].command(ctx, "cleanup-status "+daemon.vmRoot+" "+attempt).Run() != nil {
		if ctx.Err() != nil {
			t.Fatal("noisy workload retained physical execution state")
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Logf("finite 4 MiB stdout burst: %d registered bytes, %d spool bytes at completion; exact result accepted and workspace/container removed", captured, bytes)
}
