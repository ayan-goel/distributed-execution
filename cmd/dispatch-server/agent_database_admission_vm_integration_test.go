//go:build integration

package main

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

func TestIndependentLinuxWorkerDatabaseOutageRefusesAdmissionAndRecovers(t *testing.T) {
	f := newIndependentSweepDaemonFixture(t)
	f.vms = f.vms[:1]
	f.job.Spec.Command, f.job.Spec.Args, f.job.Spec.Inputs, f.job.Spec.Outputs = []string{"true"}, nil, nil, nil
	pause, resume := newVMDependencyPause(t, "postgres")
	var control *controlPartitionProxy
	var direct string
	f.vmControlEndpoint = func(endpoint string) string {
		direct = endpoint
		control = newControlPartitionProxy(t, endpoint)
		return control.address
	}
	daemon := f.startWorkers(t, workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects))[0]
	ctx, cancel := context.WithTimeout(f.ctx, 40*time.Second)
	defer cancel()
	var session string
	for {
		var ready bool
		if err := f.pool.QueryRow(ctx, "SELECT coalesce(current_session_id::text,''),state='READY' AND runtime_healthy AND NOT disk_pressure AND capabilities ? 'scratch.quota' AND NOT capabilities ? 'scratch.soft' FROM workers WHERE id=$1", daemon.workerID).Scan(&session, &ready); err != nil {
			t.Fatal(err)
		}
		if ready && session != "" {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("strict idle worker never became eligible", daemon.logs())
		}
		time.Sleep(50 * time.Millisecond)
	}
	// The probe bypasses the agent-only control gate. Cutting that gate prevents
	// the normal idle poller from taking the job before actual DB unavailability.
	connection, err := grpc.NewClient(direct, grpc.WithTransportCredentials(credentials.NewTLS(daemon.tls)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	client := pb.NewWorkerServiceClient(connection)
	request := &pb.AcquireWorkRequest{Session: &pb.WorkerSession{WorkerId: daemon.workerID, SessionId: session}, RequestId: uuid.NewString()}
	probe, stop := context.WithTimeout(ctx, 5*time.Second)
	reply, err := client.AcquireWork(probe, request)
	stop()
	if err != nil || reply.GetNoWork() != pb.NoWorkReason_QUEUE_EMPTY {
		t.Fatal("direct authenticated probe did not reach eligible scheduling", reply, err)
	}
	if control.cut() == 0 {
		t.Fatal("idle admission gate did not cut a real agent connection")
	}
	submitted := submitVMFixtureJob(t, f)
	request.RequestId = uuid.NewString()
	pause()
	for range 2 {
		probe, stop := context.WithTimeout(ctx, time.Second)
		reply, err := client.AcquireWork(probe, request)
		stop()
		if reply.GetAssignment() != nil || err == nil || status.Code(err) != codes.DeadlineExceeded && status.Code(err) != codes.Unavailable {
			t.Fatal("unavailable database returned work or a misleading scheduling decision", reply, err)
		}
	}
	resume()
	var state string
	var attempts, reservations, requests int
	if err := f.pool.QueryRow(ctx, `SELECT j.state,(SELECT count(*) FROM attempts WHERE job_id=j.id),
		(SELECT count(*) FROM reservations r JOIN attempts a ON a.id=r.attempt_id WHERE a.job_id=j.id),
		(SELECT count(*) FROM worker_requests WHERE worker_id=$2 AND session_id=$3 AND request_id=$4)
		FROM jobs j WHERE j.id=$1`, submitted.ID, daemon.workerID, session, request.RequestId).
		Scan(&state, &attempts, &reservations, &requests); err != nil || state != "QUEUED" || attempts != 0 || reservations != 0 || requests != 0 {
		t.Fatal("database outage committed a hidden assignment or no-work decision", state, attempts, reservations, requests, err)
	}
	control.restore()
	var completed store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "wait", submitted.ID, "--timeout", "25s", "--poll-interval", "100ms", "--json"), &completed); err != nil || completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil {
		t.Fatal("database restoration did not run preserved queued work", err, completed.State)
	}
	var worker, current string
	var released bool
	if err := f.pool.QueryRow(ctx, `SELECT a.worker_id::text,a.session_id::text,r.state='released',
		(SELECT count(*) FROM attempts WHERE job_id=a.job_id),(SELECT count(*) FROM attempt_completions WHERE attempt_id=a.id)
		FROM attempts a JOIN reservations r ON r.attempt_id=a.id WHERE a.id=$1`, *completed.AcceptedAttemptID).
		Scan(&worker, &current, &released, &attempts, &requests); err != nil || worker != daemon.workerID || current != session || !released || attempts != 1 || requests != 1 {
		t.Fatal("database recovery duplicated execution or changed strict session", worker, current, released, attempts, requests, err)
	}
	for f.vms[0].command(ctx, "cleanup-status "+daemon.vmRoot+" "+*completed.AcceptedAttemptID).Run() != nil {
		if ctx.Err() != nil {
			t.Fatal("recovered database workload retained physical state")
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Log("actual DB pause refuses direct mTLS acquisition without durable decision or reservation; restore executes the preserved job once on the same strict worker/session with physical cleanup")
}
