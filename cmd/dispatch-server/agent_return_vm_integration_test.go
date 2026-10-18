//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"dispatch.local/dispatch/internal/client"
	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
)

type preStartCrashGate struct {
	pb.WorkerServiceServer
	job     string
	entered chan *pb.ReportPhaseRequest
	fired   atomic.Bool
}

func (s *preStartCrashGate) ReportPhase(ctx context.Context, request *pb.ReportPhaseRequest) (*pb.MutationResponse, error) {
	reply, err := s.WorkerServiceServer.ReportPhase(ctx, request)
	if err == nil && reply.GetDecision() == pb.Decision_ACCEPTED && request.GetAuthority().GetJobId() == s.job && request.GetAuthority().GetGeneration() == 1 && request.Phase == pb.AttemptState_STARTING {
		// The worker durably claimed this assignment, but Docker creation requires
		// receiving this acknowledgement. No replay may pass that gate before death.
		if s.fired.CompareAndSwap(false, true) {
			s.entered <- proto.Clone(request).(*pb.ReportPhaseRequest)
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return reply, err
}

func TestIndependentLinuxWorkerReturnsAfterReassignment(t *testing.T) {
	testIndependentLinuxWorkerReturnsAfterReassignment(t, false)
}

func TestIndependentLinuxWorkerCrashesBeforeContainerStart(t *testing.T) {
	testIndependentLinuxWorkerReturnsAfterReassignment(t, true)
}

func testIndependentLinuxWorkerReturnsAfterReassignment(t *testing.T, beforeStart bool) {
	t.Helper()
	f := newIndependentSweepDaemonFixture(t)
	// The frozen command keeps generation one alive through natural reassignment;
	// generation two exits quickly and identifies its own accepted source bytes.
	f.job.Spec.Command = []string{"sh", "-c", `printf '%s\n' "$DISPATCH_ATTEMPT_ID" > /outputs/result.txt; if [ "$DISPATCH_GENERATION" = 1 ]; then sleep 120; else sleep 1; fi`}
	f.job.Spec.Args, f.job.Spec.Inputs = nil, nil
	f.job.Spec.Outputs = []spec.Output{{Name: "result", Path: "/outputs/result.txt", Required: true, MaxBytes: 64}}
	f.job.Spec.Timeouts.StartupSeconds, f.job.Spec.Timeouts.ExecutionSeconds, f.job.Spec.Timeouts.FinalizationSeconds = 30, 180, 30
	if beforeStart {
		// Keep startup expiry later than the real lease so death is WORKER_LOST,
		// rather than silently substituting permanent STARTUP_TIMEOUT for failover.
		f.job.Spec.Timeouts.StartupSeconds = 120
		f.job.Spec.Command = []string{"sh", "-c", `printf '%s\n' "$DISPATCH_ATTEMPT_ID" > /outputs/result.txt`}
	}
	f.job.Spec.Retry.MaxAttempts, f.job.Spec.Retry.On = 2, []string{"WORKER_LOST"}
	f.job.Spec.Retry.InitialBackoffSeconds, f.job.Spec.Retry.MaxBackoffSeconds = 1, 1
	body, _, err := f.job.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(f.root, "return.json")
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	var submitted store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "submit", path, "--json"), &submitted); err != nil {
		t.Fatal(err)
	}
	reaperCtx, stop := context.WithCancel(f.ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		runLeaseReaper(reaperCtx, f.pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
	}()
	t.Cleanup(func() { stop(); <-done })
	service := &vmReconciliationProbe{WorkerServiceServer: workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects), observed: make(chan error, 1)}
	var endpoint pb.WorkerServiceServer = service
	gate := &preStartCrashGate{WorkerServiceServer: service, job: submitted.ID, entered: make(chan *pb.ReportPhaseRequest, 1)}
	if beforeStart {
		endpoint = gate
	}
	daemons := f.startWorkers(t, endpoint)
	ctx, cancel := context.WithTimeout(f.ctx, 100*time.Second)
	defer cancel()
	var attempt, container, worker, session string
	if beforeStart {
		select {
		case report := <-gate.entered:
			authority := report.GetAuthority()
			attempt, worker, session = authority.AttemptId, authority.WorkerId, authority.SessionId
			var prepared bool
			if err := f.pool.QueryRow(ctx, `SELECT state='STARTING' AND container_id IS NULL AND exit_code IS NULL
				AND (SELECT count(*) FROM attempt_phase_reports WHERE attempt_id=a.id)=1 FROM attempts a WHERE id=$1`, attempt).Scan(&prepared); err != nil || !prepared {
				t.Fatal("crash gate missed the real committed prelaunch state", prepared, err)
			}
		case <-ctx.Done():
			t.Fatal("worker never reached its committed STARTING gate")
		}
	} else {
		for {
			err := f.pool.QueryRow(ctx, "SELECT id::text,container_id,worker_id::text,session_id::text FROM attempts WHERE job_id=$1 AND state='RUNNING' AND generation=1", submitted.ID).Scan(&attempt, &container, &worker, &session)
			if err == nil {
				break
			}
			if err != pgx.ErrNoRows || ctx.Err() != nil {
				t.Fatal("initial Linux generation never reached RUNNING", err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	var victim sweepTestDaemon
	for index, daemon := range daemons {
		if daemon.workerID == worker {
			victim, service.vm = daemon, f.vms[index]
		}
	}
	if victim.stop == nil {
		t.Fatal("running attempt did not belong to a fixture VM")
	}
	if beforeStart {
		if output, err := service.vm.command(ctx, "prestart-status "+victim.vmRoot+" "+attempt).CombinedOutput(); err != nil {
			t.Fatal("Docker execution preceded the held STARTING acknowledgement", err, string(output))
		}
	}
	victim.stop()
	if !beforeStart && victim.inspect(container) != "true" {
		t.Fatal("killing the agent also stopped its orphan container")
	}
	var originalExpiry time.Time
	var remaining float64
	if err := f.pool.QueryRow(ctx, "SELECT lease_expires_at,extract(epoch FROM lease_expires_at-clock_timestamp())::float8 FROM attempts WHERE id=$1", attempt).Scan(&originalExpiry, &remaining); err != nil || remaining < 20 {
		t.Fatal("test did not retain the natural issued lease", remaining, err)
	}
	var completed store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "wait", submitted.ID, "--timeout", "90s", "--poll-interval", "250ms", "--json"), &completed); err != nil || completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil || *completed.AcceptedAttemptID == attempt {
		t.Fatal("independent replacement did not succeed", err, completed.State)
	}
	var replacementWorker, oldReservation string
	var generation int
	var expiry, lostAt time.Time
	if err := f.pool.QueryRow(ctx, `SELECT n.worker_id::text,n.generation,r.state,a.lease_expires_at,a.finished_at FROM attempts a JOIN reservations r ON r.attempt_id=a.id JOIN attempts n ON n.id=$2 WHERE a.id=$1`, attempt, *completed.AcceptedAttemptID).
		Scan(&replacementWorker, &generation, &oldReservation, &expiry, &lostAt); err != nil || replacementWorker == worker || generation != 2 || oldReservation != "quarantined" || !expiry.Equal(originalExpiry) || lostAt.Before(expiry) {
		t.Fatal("replacement bypassed natural loss, worker isolation or quarantine", replacementWorker, generation, oldReservation, err)
	}
	if !beforeStart && victim.inspect(container) != "true" {
		t.Fatal("old execution did not survive through actual reassignment")
	}
	if beforeStart {
		if output, err := service.vm.command(ctx, "prestart-status "+victim.vmRoot+" "+attempt).CombinedOutput(); err != nil {
			t.Fatal("prestart crash lost its prepared workspace or created execution", err, string(output))
		}
		var unlaunched bool
		if err := f.pool.QueryRow(ctx, `SELECT a.state='LOST' AND a.reason='WORKER_LOST' AND a.container_id IS NULL AND a.exit_code IS NULL
			AND (SELECT count(*) FROM attempt_phase_reports WHERE attempt_id=a.id)=1
			AND NOT EXISTS(SELECT 1 FROM artifact_uploads WHERE attempt_id=a.id) FROM attempts a WHERE id=$1`, attempt).Scan(&unlaunched); err != nil || !unlaunched {
			t.Fatal("prestart crash invented execution, uploads or a permanent workload failure", unlaunched, err)
		}
	}
	download := func(name string) client.DownloadReceipt {
		t.Helper()
		destination := filepath.Join(f.root, name)
		var receipt client.DownloadReceipt
		if err := json.Unmarshal(f.runCLI(t, "artifacts", "download", submitted.ID, "result", "--output", destination, "--json"), &receipt); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(destination)
		if err != nil || string(data) != *completed.AcceptedAttemptID+"\n" || receipt.AttemptID != *completed.AcceptedAttemptID {
			t.Fatal("download did not preserve replacement source bytes", err)
		}
		return receipt
	}
	before := download("before-return.txt")
	service.target.Store(vmReconciliationTarget{previousSession: session, worker: worker, root: victim.vmRoot, attempt: attempt})
	returned := victim.restart()
	select {
	case err := <-service.observed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("returning worker did not clean before readiness", returned.logs())
	}
	for {
		var ready, clean, quota, soft bool
		var attempts, completions int
		if err := f.pool.QueryRow(ctx, `SELECT w.state='READY' AND w.current_session_id<>a.session_id,r.state='released' AND NOT a.cleanup_pending,
			w.capabilities ? 'scratch.quota',w.capabilities ? 'scratch.soft',(SELECT count(*) FROM attempts WHERE job_id=a.job_id),(SELECT count(*) FROM attempt_completions WHERE job_id=a.job_id)
			FROM attempts a JOIN workers w ON w.id=a.worker_id JOIN reservations r ON r.attempt_id=a.id WHERE a.id=$1`, attempt).
			Scan(&ready, &clean, &quota, &soft, &attempts, &completions); err != nil {
			t.Fatal(err)
		}
		if ready && clean {
			if !quota || soft || attempts != 2 || completions != 1 {
				t.Fatal("return duplicated attempts/completions or lost strict enforcement", quota, soft, attempts, completions)
			}
			break
		}
		if ctx.Err() != nil {
			t.Fatal("returning worker did not release quarantined capacity", ready, clean)
		}
		time.Sleep(50 * time.Millisecond)
	}
	var after store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "jobs", "get", submitted.ID, "--json"), &after); err != nil || after.State != "SUCCEEDED" || after.AcceptedAttemptID == nil || *after.AcceptedAttemptID != *completed.AcceptedAttemptID || !bytes.Equal(after.AcceptedManifest, completed.AcceptedManifest) {
		t.Fatal("old worker return changed the accepted result", err)
	}
	afterReceipt := download("after-return.txt")
	if afterReceipt.ArtifactID != before.ArtifactID || afterReceipt.Version != before.Version || afterReceipt.SHA256 != before.SHA256 || afterReceipt.SizeBytes != before.SizeBytes {
		t.Fatal("old worker return changed immutable artifact identity")
	}
	t.Logf("old strict worker returned after independent generation-2 success; before-start crash=%t; old physical state removed before readiness; accepted attempt=%s and exact artifact version preserved", beforeStart, *completed.AcceptedAttemptID)
}
