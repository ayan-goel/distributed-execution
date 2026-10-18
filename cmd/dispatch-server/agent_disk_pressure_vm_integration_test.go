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
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func TestIndependentLinuxWorkerDiskPressureStopsAdmissionAndRecovers(t *testing.T) {
	testIndependentLinuxWorkerAdmissionRecovery(t, "pressure-fill", "pressure-release", true, true)
}

func TestIndependentLinuxWorkerRejectsDisabledQuotaEnforcement(t *testing.T) {
	testIndependentLinuxWorkerAdmissionRecovery(t, "quota-disable", "quota-restore", false, false)
}

func TestIndependentLinuxWorkerFullDiskStopsAdmissionAndRecovers(t *testing.T) {
	testIndependentLinuxWorkerAdmissionRecovery(t, "pressure-full", "pressure-release", true, true)
}

func testIndependentLinuxWorkerAdmissionRecovery(t *testing.T, engage, release string, faultRuntimeHealthy, faultDiskPressure bool) {
	t.Helper()
	f := newIndependentSweepDaemonFixture(t)
	f.vms = f.vms[:1]
	f.job.Spec.Command, f.job.Spec.Args, f.job.Spec.Inputs, f.job.Spec.Outputs = []string{"true"}, nil, nil, nil
	daemon := f.startWorkers(t, workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects))[0]
	ctx, cancel := context.WithTimeout(f.ctx, 60*time.Second)
	defer cancel()
	waitHealth := func(fault bool) string {
		t.Helper()
		for {
			var session, state string
			var healthy, actual, quota, soft bool
			err := f.pool.QueryRow(ctx, `SELECT coalesce(current_session_id::text,''),state,runtime_healthy,disk_pressure,capabilities ? 'scratch.quota',capabilities ? 'scratch.soft' FROM workers WHERE id=$1`, daemon.workerID).
				Scan(&session, &state, &healthy, &actual, &quota, &soft)
			if err != nil {
				t.Fatal(err)
			}
			wantHealthy, wantPressure := !fault || faultRuntimeHealthy, fault && faultDiskPressure
			if session != "" && healthy == wantHealthy && actual == wantPressure && quota && !soft && (fault && state == "QUARANTINED" || !fault && state == "READY") {
				return session
			}
			if ctx.Err() != nil {
				t.Fatal("strict worker did not report expected admission health", engage, fault, state, healthy, actual, daemon.logs())
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	session := waitHealth(false)
	if output, err := f.vms[0].command(ctx, engage+" "+daemon.vmRoot).CombinedOutput(); err != nil {
		t.Fatal("cannot inject owned admission fault", err, string(output))
	} else if engage == "quota-disable" {
		var flags struct{ Accounting, Enforcement bool }
		if err := json.Unmarshal(output, &flags); err != nil || !flags.Accounting || flags.Enforcement {
			t.Fatal("quota fault did not disable enforcement while retaining accounting", err, string(output))
		}
	} else if engage == "pressure-full" {
		var reason string
		var available, blockSize, written int64
		if n, err := fmt.Sscanf(string(output), "%s %d %d %d", &reason, &available, &blockSize, &written); err != nil || n != 4 || reason != "ENOSPC" || available != 0 || blockSize <= 0 || written <= 180<<20 || written > 256<<20 {
			t.Fatal("bounded full-disk injection did not prove ENOSPC", err, string(output))
		}
		t.Logf("kernel ENOSPC after %d bytes; available blocks=%d block size=%d", written, available, blockSize)
	}
	if waitHealth(true) != session {
		t.Fatal("disk pressure changed worker session identity")
	}
	body, _, err := f.job.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(f.root, "pressure.json")
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	var submitted store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "submit", path, "--json"), &submitted); err != nil {
		t.Fatal(err)
	}
	connection, err := grpc.NewClient(daemon.endpoint, grpc.WithTransportCredentials(credentials.NewTLS(daemon.tls)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	// Exercise actual authenticated scheduling while the health claim is bad;
	// an idle agent alone cannot prove the server refuses a fresh assignment.
	for range 2 {
		rpcCtx, stop := context.WithTimeout(ctx, 5*time.Second)
		reply, err := pb.NewWorkerServiceClient(connection).AcquireWork(rpcCtx, &pb.AcquireWorkRequest{Session: &pb.WorkerSession{WorkerId: daemon.workerID, SessionId: session}, RequestId: uuid.NewString()})
		stop()
		if err != nil || reply.GetAssignment() != nil || reply.GetNoWork() != pb.NoWorkReason_WORKER_NOT_READY {
			t.Fatal("disk-pressured worker received work", reply, err)
		}
	}
	var state string
	var attempts, reservations int
	if err := f.pool.QueryRow(ctx, `SELECT state,(SELECT count(*) FROM attempts WHERE job_id=j.id),(SELECT count(*) FROM reservations r JOIN attempts a ON a.id=r.attempt_id WHERE a.job_id=j.id) FROM jobs j WHERE id=$1`, submitted.ID).
		Scan(&state, &attempts, &reservations); err != nil || state != "QUEUED" || attempts != 0 || reservations != 0 {
		t.Fatal("pressure consumed queued work or reservations", state, attempts, reservations, err)
	}
	if output, err := f.vms[0].command(ctx, release+" "+daemon.vmRoot).CombinedOutput(); err != nil {
		t.Fatal("cannot restore owned admission health", err, string(output))
	}
	var completed store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "wait", submitted.ID, "--timeout", "30s", "--poll-interval", "100ms", "--json"), &completed); err != nil || completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil {
		t.Fatal("disk recovery did not execute queued work", completed.State, err)
	}
	var worker, current string
	if err := f.pool.QueryRow(ctx, "SELECT a.worker_id::text,a.session_id::text FROM attempts a WHERE a.id=$1", *completed.AcceptedAttemptID).Scan(&worker, &current); err != nil || worker != daemon.workerID || current != session {
		t.Fatal("disk recovery did not reuse its original strict session", worker, current, err)
	}
	t.Logf("strict VM fault=%s quarantines admission; authenticated fresh acquisitions preserve queued work; restoring health resumes same-session execution", engage)
}
