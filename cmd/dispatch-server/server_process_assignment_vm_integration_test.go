//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"dispatch.local/dispatch/internal/client"
	"dispatch.local/dispatch/internal/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type processAcquisitionEvidence struct {
	request    *pb.AcquireWorkRequest
	assignment *pb.Assignment
}

func TestIndependentLinuxServerCrashAfterAssignmentCommit(t *testing.T) {
	f, _, _ := newVMDataFixture(t)
	submitted := submitVMFixtureJob(t, f)
	pki := testWorkerPKI(t)
	p := newVMServerProcess(t, f, pki)
	useServerProcessHTTP(f, p)
	var holding, replaySeen atomic.Bool
	holding.Store(true)
	var original atomic.Pointer[processAcquisitionEvidence]
	committed := make(chan *processAcquisitionEvidence, 1)
	replayed := make(chan *processAcquisitionEvidence, 1)
	release := make(chan struct{})
	endpoint := newServerProcessBridge(t, p, pki, func(ctx context.Context, method string, request, response proto.Message) error {
		if method != pb.WorkerService_AcquireWork_FullMethodName {
			return nil
		}
		body, err := proto.Marshal(response)
		var reply pb.AcquireWorkResponse
		if err != nil || proto.Unmarshal(body, &reply) != nil {
			return status.Error(codes.Internal, "cannot decode acquisition evidence")
		}
		if reply.GetAssignment() == nil {
			return nil
		}
		evidence := &processAcquisitionEvidence{proto.Clone(request).(*pb.AcquireWorkRequest), reply.GetAssignment()}
		if holding.Load() {
			if original.CompareAndSwap(nil, evidence) {
				committed <- evidence
			}
			// Hold every retry until replacement is ready. Releasing this barrier
			// must discard the old grant, never deliver authority from the dead child.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
				return status.Error(codes.Unavailable, "injected committed assignment reply loss")
			}
		}
		if first := original.Load(); first != nil && proto.Equal(first.request, evidence.request) && replaySeen.CompareAndSwap(false, true) {
			replayed <- evidence
		}
		return nil
	})
	daemon := startVMForServerProcess(t, f, p, pki, endpoint)
	ctx, cancel := context.WithTimeout(f.ctx, 60*time.Second)
	defer cancel()
	var first *processAcquisitionEvidence
	select {
	case first = <-committed:
	case <-ctx.Done():
		t.Fatal("actual server did not reach committed assignment barrier", daemon.logs())
	}
	authority := first.assignment.GetAuthority()
	if authority.GetJobId() != submitted.ID || authority.GetWorkerId() != daemon.workerID || authority.GetGeneration() != 1 || authority.GetAttemptId() == "" || authority.GetSessionId() == "" {
		t.Fatal("committed acquisition has unexpected authority")
	}
	var durable bool
	if err := f.pool.QueryRow(ctx, `SELECT a.state='ASSIGNED' AND a.container_id IS NULL AND a.exit_code IS NULL
		AND a.session_id=$3 AND r.state='active' AND j.accepted_attempt_id IS NULL
		AND (SELECT count(*) FROM attempts WHERE job_id=j.id)=1
		AND NOT EXISTS (SELECT 1 FROM attempt_phase_reports WHERE attempt_id=a.id)
		AND (SELECT count(*) FROM worker_requests WHERE worker_id=$2 AND session_id=$3 AND request_id=$4 AND attempt_id=a.id)=1
		FROM attempts a JOIN reservations r ON r.attempt_id=a.id JOIN jobs j ON j.id=a.job_id
		WHERE a.id=$1`, authority.AttemptId, daemon.workerID, authority.SessionId, first.request.RequestId).Scan(&durable); err != nil || !durable {
		t.Fatal("assignment was not committed and unstarted before crash", durable, err)
	}
	if err := f.vms[0].command(ctx, "cleanup-status "+daemon.vmRoot+" "+authority.AttemptId).Run(); err != nil {
		t.Fatal("worker created physical execution state without receiving its grant", err)
	}
	p.restart(t)
	holding.Store(false)
	close(release)
	var recovered *processAcquisitionEvidence
	select {
	case recovered = <-replayed:
	case <-ctx.Done():
		t.Fatal("replacement server did not replay the exact acquisition nonce", daemon.logs())
	}
	grant := recovered.assignment
	// A cached response cannot reset the issued lease. Signed URL expiration and
	// server time may refresh, while all immutable execution/input identity stays fixed.
	if !proto.Equal(first.request, recovered.request) || !proto.Equal(authority, grant.Authority) || first.assignment.SpecSha256 != grant.SpecSha256 || !bytes.Equal(first.assignment.CanonicalJobSpecJson, grant.CanonicalJobSpecJson) || grant.LeaseDurationMs == 0 || grant.LeaseDurationMs >= first.assignment.LeaseDurationMs || grant.PhaseRemainingMs == 0 || grant.PhaseRemainingMs >= first.assignment.PhaseRemainingMs {
		t.Fatal("restart changed acquisition identity or restarted its remaining authority")
	}
	if len(grant.Inputs) != 1 || len(first.assignment.Inputs) != 1 {
		t.Fatal("replayed assignment lost its registered input")
	}
	want, got := first.assignment.Inputs[0], grant.Inputs[0]
	if !proto.Equal(want.Archive, got.Archive) || want.DatasetId != got.DatasetId || want.DatasetName != got.DatasetName || want.MountPath != got.MountPath || !bytes.Equal(want.FileManifestJson, got.FileManifestJson) {
		t.Fatal("replayed assignment changed immutable input identity")
	}
	var completed store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "wait", submitted.ID, "--timeout", "40s", "--poll-interval", "100ms", "--json"), &completed); err != nil || completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil || *completed.AcceptedAttemptID != authority.AttemptId {
		t.Fatal("replayed assignment did not finish through its original attempt", completed.State, err, daemon.logs())
	}
	if err := f.pool.QueryRow(ctx, `SELECT a.state='SUCCEEDED' AND a.generation=1 AND a.worker_id=$2 AND a.session_id=$3 AND r.state='released'
		AND w.capabilities ? 'scratch.quota' AND NOT w.capabilities ? 'scratch.soft'
		AND (SELECT count(*) FROM attempts WHERE job_id=a.job_id)=1
		AND (SELECT count(*) FROM attempt_completions WHERE attempt_id=a.id)=1
		AND (SELECT count(*) FROM completion_artifacts WHERE attempt_id=a.id AND kind='OUTPUT')=1
		AND (SELECT count(*) FROM worker_requests WHERE worker_id=$2 AND session_id=$3 AND request_id=$4 AND attempt_id=a.id)=1
		FROM attempts a JOIN reservations r ON r.attempt_id=a.id JOIN workers w ON w.id=a.worker_id WHERE a.id=$1`, authority.AttemptId, daemon.workerID, authority.SessionId, first.request.RequestId).Scan(&durable); err != nil || !durable {
		t.Fatal("crash replay duplicated execution, changed incarnation or retained capacity", durable, err)
	}
	destination := filepath.Join(f.root, "replayed-assignment-result.txt")
	var receipt client.DownloadReceipt
	if err := json.Unmarshal(f.runCLI(t, "artifacts", "download", completed.ID, "result", "--output", destination, "--json"), &receipt); err != nil {
		t.Fatal(err)
	}
	if body, err := os.ReadFile(destination); err != nil || string(body) != vmDatasetContents || receipt.AttemptID != authority.AttemptId || receipt.Version == "" || receipt.Version == "null" {
		t.Fatal("crash replay changed exact accepted output", err)
	}
	for f.vms[0].command(ctx, "cleanup-status "+daemon.vmRoot+" "+authority.AttemptId).Run() != nil {
		select {
		case <-ctx.Done():
			t.Fatal("replayed execution retained physical state")
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Logf("actual server killed after durable assignment before receipt; same nonce/attempt recovered with lease %d -> %d ms; exact input/output and strict cleanup verified", first.assignment.LeaseDurationMs, grant.LeaseDurationMs)
}
