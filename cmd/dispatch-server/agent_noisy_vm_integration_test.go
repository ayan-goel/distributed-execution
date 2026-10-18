//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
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
	firstLog                  chan string
	completion                chan *pb.CompleteAttemptRequest
	resume                    chan struct{}
	logged, completed         atomic.Bool
	logCreates, outputCreates atomic.Int32
}

func (s *noisyVMGate) CreateUpload(ctx context.Context, request *pb.CreateUploadRequest) (*pb.CreateUploadResponse, error) {
	if request.Kind == pb.ArtifactKind_LOG {
		s.logCreates.Add(1)
	}
	if request.Kind == pb.ArtifactKind_OUTPUT {
		s.outputCreates.Add(1)
	}
	return s.WorkerServiceServer.CreateUpload(ctx, request)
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
	testIndependentLinuxWorkerNoisyLogs(t, false)
}

func TestIndependentLinuxWorkerPreservesResultAfterDiskFullLogs(t *testing.T) {
	testIndependentLinuxWorkerNoisyLogs(t, true)
}

func testIndependentLinuxWorkerNoisyLogs(t *testing.T, fullDisk bool) {
	t.Helper()
	f := newIndependentSweepDaemonFixture(t)
	f.vms = f.vms[:1]
	producerBytes := 4 << 20
	if fullDisk {
		producerBytes = 32 << 20
	}
	// Write valid output first, then wait for verified live-log publication. A
	// finite burst and explicit exit prevent logging failure from hanging the job.
	f.job.Spec.Command = []string{"sh", "-c", fmt.Sprintf(`release=0; trap 'release=1' USR1
printf 'completed\n' > /outputs/result.txt
printf 'ready\n'
while [ "$release" = 0 ]; do sleep 0.1; done
head -c %d /dev/zero || true
exit 0`, producerBytes)}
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
	if fullDisk {
		// Exhaust only the owned loop mount after output and live logs exist.
		// Keep it full through the burst and sealed completion to prevent recovery
		// from masking the real spool-write failure.
		output, err := f.vms[0].command(ctx, "pressure-full "+daemon.vmRoot).CombinedOutput()
		evidence, evidenceErr := parseVMFullDiskEvidence(output)
		if err != nil || evidenceErr != nil {
			t.Fatal("noisy-log fault did not prove bounded ENOSPC", err, evidenceErr, string(output))
		}
		t.Logf("scratch exhausted before finite log burst at %d bytes", evidence.written)
		for {
			var state string
			var healthy, pressure bool
			if err := f.pool.QueryRow(ctx, "SELECT state,runtime_healthy,disk_pressure FROM workers WHERE id=$1", daemon.workerID).Scan(&state, &healthy, &pressure); err != nil {
				t.Fatal(err)
			}
			if state == "QUARANTINED" && healthy && pressure {
				break
			}
			if ctx.Err() != nil {
				t.Fatal("noisy-log fault never reported real disk pressure", state, healthy, pressure)
			}
			time.Sleep(100 * time.Millisecond)
		}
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
		if !request.Stopped || request.ExitCode == nil || *request.ExitCode != 0 || request.Reason != pb.FailureReason_FAILURE_REASON_UNSPECIFIED || len(request.Outputs) != 1 || request.LogsComplete == fullDisk {
			t.Fatal("finite log burst lost valid output or misreported log completeness", request.GetReason(), request.ExitCode, request.LogsComplete)
		}
	case <-ctx.Done():
		t.Fatal("finite producer did not seal completion", daemon.logs())
	}
	usage, err := f.vms[0].command(ctx, "log-usage "+daemon.vmRoot+" "+attempt).CombinedOutput()
	var bytes int64
	if _, scanErr := fmt.Sscanf(string(usage), "%d", &bytes); err != nil || scanErr != nil || bytes < 0 || bytes > 64<<20 {
		t.Fatal("private log spool exceeded strict scratch budget", bytes, err, scanErr)
	}
	if fullDisk {
		if output, err := f.vms[0].command(ctx, "pressure-release "+daemon.vmRoot).CombinedOutput(); err != nil {
			t.Fatal("cannot recover owned log filesystem", err, string(output))
		}
	}
	close(gate.resume)
	var completed store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "wait", submitted.ID, "--timeout", "30s", "--poll-interval", "100ms", "--json"), &completed); err != nil || completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil || *completed.AcceptedAttemptID != attempt {
		t.Fatal("finite log producer did not publish valid result", err, completed.State)
	}
	var manifest struct {
		LogsComplete *bool `json:"logsComplete"`
	}
	if err := json.Unmarshal(completed.AcceptedManifest, &manifest); err != nil || manifest.LogsComplete == nil || *manifest.LogsComplete == fullDisk {
		t.Fatal("canonical result lost explicit log completeness", err)
	}
	var captured int64
	if err := f.pool.QueryRow(ctx, `SELECT coalesce(sum(u.size_bytes),0) FROM log_segments s JOIN artifact_uploads u ON u.upload_id=s.upload_id WHERE s.attempt_id=$1`, attempt).Scan(&captured); err != nil {
		t.Fatal(err)
	}
	if fullDisk {
		// Bound CLI materialization before rendering binary-safe log records.
		// An unknown capture loss must remain explicit rather than inventing gaps.
		if captured <= 0 || captured > 1<<20 {
			t.Fatal("disk-full burst registered unbounded or no live logs", captured)
		}
		logs := string(f.runCLI(t, "logs", submitted.ID))
		if !strings.Contains(logs, "ready") || !strings.Contains(logs, "[logs incomplete") {
			t.Fatal("CLI hid surviving logs or their incompleteness")
		}
	} else if captured < 4<<20 || captured > 5<<20 {
		t.Fatal("healthy finite burst lost its bounded log bytes", captured)
	}
	var attempts, acknowledgements int
	var released, strict bool
	if err := f.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM attempts WHERE job_id=a.job_id),
		(SELECT count(*) FROM attempt_completions WHERE attempt_id=a.id), r.state='released',
		w.capabilities ? 'scratch.quota' AND NOT w.capabilities ? 'scratch.soft'
		FROM attempts a JOIN reservations r ON r.attempt_id=a.id JOIN workers w ON w.id=a.worker_id WHERE a.id=$1`, attempt).
		Scan(&attempts, &acknowledgements, &released, &strict); err != nil || attempts != 1 || acknowledgements != 1 || !released || !strict {
		t.Fatal("noisy workload duplicated completion or leaked strict capacity", attempts, acknowledgements, released, strict, err)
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
	t.Logf("finite producer budget=%d full disk=%t: %d registered bytes, %d spool bytes at completion, complete=%t; exact result accepted and workspace/container removed", producerBytes, fullDisk, captured, bytes, *manifest.LogsComplete)
}
