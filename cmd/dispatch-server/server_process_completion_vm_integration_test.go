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

type processCompletionEvidence struct {
	request *pb.CompleteAttemptRequest
	reply   *pb.CompleteAttemptResponse
}

func TestIndependentLinuxServerCrashAfterCompletionCommit(t *testing.T) {
	f, _, _ := newVMDataFixture(t)
	submitted := submitVMFixtureJob(t, f)
	pki := testWorkerPKI(t)
	p := newVMServerProcess(t, f, pki)
	useServerProcessHTTP(f, p)
	var holding, replaySeen atomic.Bool
	holding.Store(true)
	var original atomic.Pointer[processCompletionEvidence]
	committed := make(chan *processCompletionEvidence, 1)
	replayed := make(chan *processCompletionEvidence, 1)
	release := make(chan struct{})
	endpoint := newServerProcessBridge(t, p, pki, func(ctx context.Context, method string, request, response proto.Message) error {
		if method != pb.WorkerService_CompleteAttempt_FullMethodName {
			return nil
		}
		body, err := proto.Marshal(response)
		var reply pb.CompleteAttemptResponse
		if err != nil || proto.Unmarshal(body, &reply) != nil {
			return status.Error(codes.Internal, "cannot decode completion evidence")
		}
		evidence := &processCompletionEvidence{proto.Clone(request).(*pb.CompleteAttemptRequest), &reply}
		if holding.Load() {
			if original.CompareAndSwap(nil, evidence) {
				committed <- evidence
			}
			// Accepted success is already public, but the worker must not receive
			// this acknowledgement from the child that will be killed.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
				return status.Error(codes.Unavailable, "injected committed completion reply loss")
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
	var first *processCompletionEvidence
	select {
	case first = <-committed:
	case <-ctx.Done():
		t.Fatal("actual server did not reach committed completion barrier", daemon.logs())
	}
	authority := first.request.GetAuthority()
	if authority.GetJobId() != submitted.ID || authority.GetWorkerId() != daemon.workerID || authority.GetGeneration() != 1 || first.reply.Decision != pb.Decision_ACCEPTED || first.reply.State != pb.AttemptState_SUCCEEDED || len(first.reply.AcceptedManifestJson) == 0 {
		t.Fatal("withheld completion was not accepted success for the original worker")
	}
	var durable bool
	var savedManifest []byte
	if err := f.pool.QueryRow(ctx, `SELECT j.state='SUCCEEDED' AND j.accepted_attempt_id=a.id AND a.state='SUCCEEDED'
		AND a.worker_id=$2 AND a.session_id=$3 AND r.state='released' AND a.exit_code=0
		AND c.completion_id=$4 AND c.payload_digest=$5
		AND w.capabilities ? 'scratch.quota' AND NOT w.capabilities ? 'scratch.soft'
		AND (SELECT count(*) FROM attempts WHERE job_id=j.id)=1
		AND (SELECT count(*) FROM completion_artifacts WHERE attempt_id=a.id AND kind='OUTPUT')=1,
		c.manifest_json FROM jobs j JOIN attempts a ON a.job_id=j.id JOIN attempt_completions c ON c.attempt_id=a.id
		JOIN reservations r ON r.attempt_id=a.id JOIN workers w ON w.id=a.worker_id WHERE j.id=$1`, submitted.ID, daemon.workerID, authority.SessionId, first.request.CompletionId, first.request.PayloadSha256).Scan(&durable, &savedManifest); err != nil || !durable || !bytes.Equal(savedManifest, first.reply.AcceptedManifestJson) {
		t.Fatal("withheld completion was not durably accepted before server crash", durable, err)
	}
	// Snapshot committed history and immutable version bindings, not live worker
	// heartbeat metadata. Replaying success must not append or replace any of them.
	snapshot := func() string {
		t.Helper()
		var saved string
		if err := f.pool.QueryRow(ctx, `SELECT jsonb_build_object('job',to_jsonb(j),'attempt',to_jsonb(a),
			'completion',to_jsonb(c),'reservation',to_jsonb(r),
			'events',(SELECT jsonb_agg(to_jsonb(e) ORDER BY e.sequence) FROM job_events e WHERE e.job_id=j.id),
			'artifacts',(SELECT jsonb_agg(to_jsonb(ca)||to_jsonb(ar) ORDER BY ar.id) FROM completion_artifacts ca JOIN artifacts ar ON ar.id=ca.artifact_id WHERE ca.attempt_id=a.id))::text
			FROM jobs j JOIN attempts a ON a.id=j.accepted_attempt_id JOIN attempt_completions c ON c.attempt_id=a.id
			JOIN reservations r ON r.attempt_id=a.id WHERE j.id=$1`, submitted.ID).Scan(&saved); err != nil {
			t.Fatal("cannot snapshot accepted completion", err)
		}
		return saved
	}
	before := snapshot()
	download := func(name string) client.DownloadReceipt {
		t.Helper()
		destination := filepath.Join(f.root, name)
		var receipt client.DownloadReceipt
		if err := json.Unmarshal(f.runCLI(t, "artifacts", "download", submitted.ID, "result", "--output", destination, "--json"), &receipt); err != nil {
			t.Fatal(err)
		}
		if body, err := os.ReadFile(destination); err != nil || string(body) != vmDatasetContents || receipt.AttemptID != authority.AttemptId || receipt.Version == "" || receipt.Version == "null" {
			t.Fatal("accepted completion does not expose exact registered/accepted bytes", err)
		}
		return receipt
	}
	firstDownload := download("before-completion-replay.txt")
	p.restart(t)
	holding.Store(false)
	close(release)
	var recovered *processCompletionEvidence
	select {
	case recovered = <-replayed:
	case <-ctx.Done():
		t.Fatal("worker did not replay the sealed completion after actual server restart", daemon.logs())
	}
	if !proto.Equal(first.request, recovered.request) || !proto.Equal(first.reply, recovered.reply) {
		t.Fatal("completion replay changed the sealed request, decision or accepted manifest")
	}
	var completed store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "wait", submitted.ID, "--timeout", "10s", "--poll-interval", "100ms", "--json"), &completed); err != nil || completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil || *completed.AcceptedAttemptID != authority.AttemptId {
		t.Fatal("completion acknowledgement loss changed public job success", completed.State, err)
	}
	for f.vms[0].command(ctx, "cleanup-status "+daemon.vmRoot+" "+authority.AttemptId).Run() != nil {
		select {
		case <-ctx.Done():
			t.Fatal("completion replay did not permit physical cleanup", daemon.logs())
		case <-time.After(100 * time.Millisecond):
		}
	}
	secondDownload := download("after-completion-replay.txt")
	if firstDownload.ArtifactID != secondDownload.ArtifactID || firstDownload.Version != secondDownload.Version || firstDownload.SizeBytes != secondDownload.SizeBytes || firstDownload.SHA256 != secondDownload.SHA256 || before != snapshot() {
		t.Fatal("replayed completion mutated committed history or accepted artifact identity")
	}
	t.Log("actual server killed after accepted completion before receipt; exact sealed request and acknowledgement recovered, canonical history/version unchanged, strict physical cleanup complete")
}
