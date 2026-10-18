//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"dispatch.local/dispatch/internal/client"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type diskInputCompletion struct {
	request *pb.CompleteAttemptRequest
	err     error
}

type diskInputGate struct {
	pb.WorkerServiceServer
	f                  *sweepDaemonFixture
	job, path, version string
	root               string
	ready, resume      chan struct{}
	filled             chan []byte
	completed          chan diskInputCompletion
	fired, released    atomic.Bool
}

func (s *diskInputGate) before(request *http.Request) error {
	if request.Method != http.MethodGet || request.URL.Path != s.path || request.URL.Query().Get("versionId") != s.version || !s.fired.CompareAndSwap(false, true) {
		return nil
	}
	select {
	case <-s.ready:
	case <-request.Context().Done():
		return request.Context().Err()
	}
	// The archive's temporary file already exists when its actual HTTP GET starts.
	// Fill only the owned loop filesystem, then deliver unchanged real object bytes.
	output, err := s.f.vms[0].command(request.Context(), "pressure-full "+s.root).CombinedOutput()
	s.filled <- output
	if err != nil {
		return fmt.Errorf("cannot inject owned ENOSPC: %w", err)
	}
	select {
	case <-s.resume:
		return nil
	case <-request.Context().Done():
		return request.Context().Err()
	}
}

func (s *diskInputGate) CompleteAttempt(ctx context.Context, request *pb.CompleteAttemptRequest) (*pb.CompleteAttemptResponse, error) {
	if request.GetAuthority().GetJobId() == s.job && s.released.CompareAndSwap(false, true) {
		select {
		case <-s.ready:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		// Keep disk exhaustion in place until the worker seals its real transfer
		// failure. Freeing space earlier could turn this into a successful download.
		_, err := s.f.vms[0].command(ctx, "pressure-release "+s.root).CombinedOutput()
		s.completed <- diskInputCompletion{request: proto.Clone(request).(*pb.CompleteAttemptRequest), err: err}
		if err != nil {
			return nil, status.Error(codes.Unavailable, "fixture disk recovery failed")
		}
	}
	return s.WorkerServiceServer.CompleteAttempt(ctx, request)
}

func TestIndependentLinuxWorkerReportsDiskFullInputTransferFailure(t *testing.T) {
	f, front, dataset := newVMDataFixture(t)
	original := submitVMFixtureJob(t, f)
	gate := &diskInputGate{WorkerServiceServer: workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects), f: f, job: original.ID,
		path: "/dispatch-test/" + dataset.ObjectKey, version: dataset.ObjectVersion, ready: make(chan struct{}), resume: make(chan struct{}), filled: make(chan []byte, 1), completed: make(chan diskInputCompletion, 1)}
	front.before.Store(gate.before)
	daemon := f.startWorkers(t, gate)[0]
	gate.root = daemon.vmRoot
	close(gate.ready)
	ctx, cancel := context.WithTimeout(f.ctx, 60*time.Second)
	defer cancel()
	select {
	case output := <-gate.filled:
		var reason string
		var available, blockSize, written int64
		if n, err := fmt.Sscanf(string(output), "%s %d %d %d", &reason, &available, &blockSize, &written); err != nil || n != 4 || reason != "ENOSPC" || available != 0 || blockSize <= 0 || written <= 180<<20 || written > 256<<20 {
			t.Fatal("input transfer did not encounter actual bounded ENOSPC", err, string(output))
		}
		t.Logf("real dataset GET held after ENOSPC at %d bytes; available blocks=0", written)
	case <-ctx.Done():
		t.Fatal("worker never began its registered input transfer", daemon.logs())
	}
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
			t.Fatal("full input-staging filesystem did not report disk pressure", state, healthy, pressure)
		}
		time.Sleep(100 * time.Millisecond)
	}
	queued := submitVMFixtureJob(t, f)
	var state string
	var attempts int
	if err := f.pool.QueryRow(ctx, "SELECT state,(SELECT count(*) FROM attempts WHERE job_id=j.id) FROM jobs j WHERE id=$1", queued.ID).Scan(&state, &attempts); err != nil || state != "QUEUED" || attempts != 0 {
		t.Fatal("full worker acquired queued work", state, attempts, err)
	}
	close(gate.resume)
	select {
	case completion := <-gate.completed:
		request := completion.request
		if completion.err != nil || request.GetReason() != pb.FailureReason_TRANSFER_FAILED || !request.GetStopped() || request.ExitCode != nil || len(request.Outputs) != 0 || request.LogsComplete {
			t.Fatal("disk-full staging invented execution evidence or missed transfer failure", completion.err, request.GetReason(), request.GetStopped(), request.ExitCode, len(request.Outputs), request.LogsComplete)
		}
	case <-ctx.Done():
		t.Fatal("disk-full download did not seal a clear transfer failure", daemon.logs())
	}
	var completed store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "wait", queued.ID, "--timeout", "30s", "--poll-interval", "100ms", "--json"), &completed); err != nil || completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil {
		t.Fatal("disk recovery did not stage and execute queued work", err, completed.State)
	}
	var originalAfter store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "jobs", "get", original.ID, "--json"), &originalAfter); err != nil || originalAfter.State != "FAILED" || originalAfter.AcceptedAttemptID != nil {
		t.Fatal("disk-full job did not retain its permanent failure", err, originalAfter.State)
	}
	var history store.AttemptHistory
	if err := json.Unmarshal(f.runCLI(t, "attempts", "list", original.ID, "--json"), &history); err != nil || len(history.Attempts) != 1 {
		t.Fatal("disk-full history duplicated or lost its attempt", err)
	}
	failed := history.Attempts[0]
	if failed.State != "FAILED" || failed.Reason == nil || *failed.Reason != "TRANSFER_FAILED" || failed.ExitCode != nil || failed.CleanupPending {
		t.Fatal("disk-full public attempt history lost failure semantics", failed)
	}
	var absent, released, strict bool
	var completions, uploads int
	var worker string
	if err := f.pool.QueryRow(ctx, `SELECT a.container_id IS NULL,r.state='released',w.capabilities ? 'scratch.quota' AND NOT w.capabilities ? 'scratch.soft',
		(SELECT count(*) FROM attempt_completions WHERE attempt_id=a.id),(SELECT count(*) FROM artifact_uploads WHERE attempt_id=a.id AND kind='OUTPUT'),n.worker_id::text
		FROM attempts a JOIN reservations r ON r.attempt_id=a.id JOIN workers w ON w.id=a.worker_id JOIN attempts n ON n.id=$2 WHERE a.id=$1`, failed.ID, *completed.AcceptedAttemptID).
		Scan(&absent, &released, &strict, &completions, &uploads, &worker); err != nil || !absent || !released || !strict || completions != 1 || uploads != 0 || worker != daemon.workerID {
		t.Fatal("disk-full transfer leaked execution, outputs or capacity", absent, released, strict, completions, uploads, worker, err)
	}
	destination := filepath.Join(f.root, "recovered-output.txt")
	var receipt client.DownloadReceipt
	if err := json.Unmarshal(f.runCLI(t, "artifacts", "download", completed.ID, "result", "--output", destination, "--json"), &receipt); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(destination)
	if err != nil || string(data) != vmDatasetContents || receipt.AttemptID != *completed.AcceptedAttemptID {
		t.Fatal("recovered transfer did not retain registered source bytes", err)
	}
	for f.vms[0].command(ctx, "cleanup-status "+daemon.vmRoot+" "+failed.ID).Run() != nil {
		if ctx.Err() != nil {
			t.Fatal("disk-full input attempt retained physical execution state")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if output, err := f.vms[0].command(ctx, "staging-status "+daemon.vmRoot).CombinedOutput(); err != nil {
		t.Fatal("disk-full input left temporary transfer bytes", err, string(output))
	}
	t.Log("actual input-write ENOSPC reports one unlaunched TRANSFER_FAILED acknowledgement; pressure blocks admission; disk recovery reuses clean capacity and exact registered data")
}
