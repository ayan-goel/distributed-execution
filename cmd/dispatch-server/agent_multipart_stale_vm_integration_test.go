//go:build integration

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"dispatch.local/dispatch/internal/objectstore"
	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func TestIndependentLinuxMultipartRejectsDelayedCompletionAfterReplacement(t *testing.T) {
	f := newIndependentSweepDaemonFixture(t)
	f.job.Spec.Resources.ScratchMiB = 128
	f.job.Spec.Outputs = []spec.Output{{Name: "result", Path: "/outputs/result", Required: true, MaxBytes: 70 << 20}}
	f.job.Spec.Timeouts.FinalizationSeconds = 120
	f.job.Spec.Retry.MaxAttempts, f.job.Spec.Retry.On = 2, []string{"WORKER_LOST"}
	f.job.Spec.Retry.InitialBackoffSeconds, f.job.Spec.Retry.MaxBackoffSeconds = 1, 1
	f.job.Spec.Command = []string{"sh", "-c", `set -e; dd if=/dev/zero of=/outputs/result bs=1048576 count=65 2>/dev/null; printf '%s\n' "$DISPATCH_ATTEMPT_ID" >> /outputs/result`}
	job := submitVMFixtureJob(t, f)
	gate := &delayedSweepCompletion{WorkerServiceServer: workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects), jobID: job.ID, captured: make(chan *pb.CompleteAttemptRequest, 1)}
	reaperCtx, stopReaper := context.WithCancel(f.ctx)
	reaperDone := make(chan struct{})
	go func() {
		defer close(reaperDone)
		runLeaseReaper(reaperCtx, f.pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
	}()
	t.Cleanup(func() { stopReaper(); <-reaperDone })
	daemons := f.startWorkers(t, gate)
	ctx, cancel := context.WithTimeout(f.ctx, 100*time.Second)
	defer cancel()
	var delayed *pb.CompleteAttemptRequest
	select {
	case delayed = <-gate.captured:
	case <-ctx.Done():
		t.Fatal("large-output worker did not seal a real completion")
	}
	old := delayed.GetAuthority()
	if old.GetJobId() != job.ID || old.GetGeneration() != 1 || delayed.ExitCode == nil || delayed.GetExitCode() != 0 || !delayed.Stopped || !delayed.LogsComplete || delayed.Reason != pb.FailureReason_FAILURE_REASON_UNSPECIFIED || len(delayed.Outputs) != 1 || delayed.Outputs[0].Name != "result" {
		t.Fatal("delayed multipart request was not genuine successful execution")
	}
	var previous objectstore.Object
	var valid bool
	if err := f.pool.QueryRow(ctx, `SELECT u.object_key,ar.object_version,u.size_bytes,u.sha256,
		u.attempt_id=$2 AND u.part_count=9 AND u.part_size_bytes=8388608 AND a.state='FINALIZING'
		AND m.object_version=ar.object_version AND j.accepted_attempt_id IS NULL
		AND (SELECT count(*) FROM artifact_upload_parts WHERE upload_id=u.upload_id)=9
		AND NOT EXISTS(SELECT 1 FROM attempt_completions WHERE attempt_id=a.id)
		FROM artifacts ar JOIN artifact_uploads u USING(upload_id) JOIN artifact_multipart_completions m USING(upload_id)
		JOIN attempts a ON a.id=u.attempt_id JOIN jobs j ON j.id=a.job_id WHERE ar.id=$1`, delayed.Outputs[0].ArtifactId, old.AttemptId).
		Scan(&previous.Key, &previous.Version, &previous.Size, &previous.SHA256, &valid); err != nil || !valid {
		t.Fatal("old completion did not reference a real fully verified nine-part output", valid, err)
	}
	expected := sha256.New()
	zero := make([]byte, 1<<20)
	for range 65 {
		_, _ = expected.Write(zero)
	}
	_, _ = fmt.Fprintln(expected, old.AttemptId)
	if previous.Size != (65<<20)+int64(len(old.AttemptId)+1) || previous.SHA256 != hex.EncodeToString(expected.Sum(nil)) || f.objects.Verify(ctx, previous) != nil {
		t.Fatal("old immutable multipart object did not contain its executed source bytes")
	}
	var victim sweepTestDaemon
	var victimVM sweepVM
	for index, daemon := range daemons {
		if daemon.workerID == old.WorkerId {
			victim, victimVM = daemon, f.vms[index]
		}
	}
	var container string
	if err := f.pool.QueryRow(ctx, "SELECT container_id FROM attempts WHERE id=$1", old.AttemptId).Scan(&container); err != nil || victim.stop == nil || victim.inspect(container) != "false" {
		t.Fatal("delayed multipart result did not follow actual stopped execution", err)
	}
	victim.stop()
	var expiry, now time.Time
	if err := f.pool.QueryRow(ctx, "SELECT lease_expires_at,clock_timestamp() FROM attempts WHERE id=$1", old.AttemptId).Scan(&expiry, &now); err != nil || expiry.Sub(now) < 15*time.Second {
		t.Fatal("stale multipart gate did not preserve its natural issued lease", err)
	}
	var completed store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "wait", job.ID, "--timeout", "75s", "--poll-interval", "100ms", "--json"), &completed); err != nil || completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil || *completed.AcceptedAttemptID == old.AttemptId {
		t.Fatal("delayed multipart completion prevented independent recovery", completed.State, err)
	}
	accepted := *completed.AcceptedAttemptID
	if err := f.pool.QueryRow(ctx, `SELECT a.state='LOST' AND a.reason='WORKER_LOST' AND a.lease_expires_at=$3 AND a.finished_at>=$3
		AND n.state='SUCCEEDED' AND n.generation=2 AND n.worker_id<>a.worker_id AND r.state='quarantined' AND nr.state='released'
		AND w.capabilities ? 'scratch.quota' AND NOT w.capabilities ? 'scratch.soft'
		AND nw.capabilities ? 'scratch.quota' AND NOT nw.capabilities ? 'scratch.soft'
		AND (SELECT count(*) FROM attempts WHERE job_id=a.job_id)=2
		AND NOT EXISTS(SELECT 1 FROM attempt_completions WHERE attempt_id=a.id)
		AND (SELECT count(*) FROM attempt_completions WHERE attempt_id=n.id)=1
		AND (SELECT count(*) FROM artifact_upload_parts p JOIN artifact_uploads u USING(upload_id) WHERE u.attempt_id=n.id AND u.kind='OUTPUT')=9
		FROM attempts a JOIN attempts n ON n.id=$2 JOIN reservations r ON r.attempt_id=a.id JOIN reservations nr ON nr.attempt_id=n.id
		JOIN workers w ON w.id=a.worker_id JOIN workers nw ON nw.id=n.worker_id WHERE a.id=$1`, old.AttemptId, accepted, expiry).Scan(&valid); err != nil || !valid {
		t.Fatal("multipart replacement did not follow natural loss on another strict worker", valid, err)
	}
	// Compare database representations on both sides of stale replay so JSON
	// serialization whitespace cannot be mistaken for a canonical state change.
	snapshot := func() string {
		t.Helper()
		var saved string
		if err := f.pool.QueryRow(ctx, `SELECT jsonb_build_object('job',to_jsonb(j),
			'events',(SELECT jsonb_agg(to_jsonb(e) ORDER BY e.sequence) FROM job_events e WHERE e.job_id=j.id),
			'versions',(SELECT jsonb_agg(to_jsonb(ca)||to_jsonb(ar) ORDER BY ar.id) FROM completion_artifacts ca JOIN artifacts ar ON ar.id=ca.artifact_id WHERE ca.attempt_id=j.accepted_attempt_id))::text
			FROM jobs j WHERE id=$1`, job.ID).Scan(&saved); err != nil {
			t.Fatal("cannot snapshot accepted multipart history", err)
		}
		return saved
	}
	before := snapshot()
	first := downloadMultipartVMResult(t, f, job.ID, accepted, "multipart-before-stale-replay")
	if first.ArtifactID == delayed.Outputs[0].ArtifactId || first.SHA256 == previous.SHA256 {
		t.Fatal("replacement reused the old attempt's distinct output")
	}
	gate.mu.Lock()
	gate.allowOld = true
	evidenceErr := gate.evidenceErr
	gate.mu.Unlock()
	if evidenceErr != nil {
		t.Fatal(evidenceErr)
	}
	connection, err := grpc.NewClient(victim.endpoint, grpc.WithTransportCredentials(credentials.NewTLS(victim.tls)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	for range 3 {
		rpcCtx, done := context.WithTimeout(ctx, 5*time.Second)
		reply, err := pb.NewWorkerServiceClient(connection).CompleteAttempt(rpcCtx, delayed)
		done()
		if err != nil || reply.GetDecision() != pb.Decision_ALREADY_TERMINAL || reply.GetState() != pb.AttemptState_LOST || len(reply.GetAcceptedManifestJson()) != 0 {
			t.Fatal("fully uploaded old multipart completion was not rejected as lost", err)
		}
	}
	if before != snapshot() {
		t.Fatal("stale multipart replays changed committed history or version bindings")
	}
	var manifestBefore []byte
	if err := f.pool.QueryRow(ctx, "SELECT accepted_manifest FROM jobs WHERE id=$1", job.ID).Scan(&manifestBefore); err != nil {
		t.Fatal(err)
	}
	returned := victim.restart()
	for {
		if err := f.pool.QueryRow(ctx, `SELECT r.state='released' AND w.current_session_id<>$2 AND w.state='READY'
			FROM reservations r JOIN workers w ON w.id=r.worker_id WHERE r.attempt_id=$1`, old.AttemptId, old.SessionId).Scan(&valid); err != nil {
			t.Fatal(err)
		}
		if valid {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("stale multipart worker did not reconcile before readiness", returned.logs())
		case <-time.After(100 * time.Millisecond):
		}
	}
	if err := victimVM.command(ctx, "cleanup-status "+returned.vmRoot+" "+old.AttemptId).Run(); err != nil {
		t.Fatal("returned stale multipart worker retained physical execution", err)
	}
	for index, daemon := range daemons {
		if daemon.workerID == old.WorkerId {
			continue
		}
		for f.vms[index].command(ctx, "cleanup-status "+daemon.vmRoot+" "+accepted).Run() != nil {
			select {
			case <-ctx.Done():
				t.Fatal("accepted multipart worker retained physical execution")
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	second := downloadMultipartVMResult(t, f, job.ID, accepted, "multipart-after-stale-replay")
	var manifestAfter []byte
	if err := f.pool.QueryRow(ctx, "SELECT accepted_manifest FROM jobs WHERE id=$1 AND accepted_attempt_id=$2", job.ID, accepted).Scan(&manifestAfter); err != nil || string(manifestBefore) != string(manifestAfter) {
		t.Fatal("returning stale multipart worker changed the canonical manifest", err)
	}
	if first.ArtifactID != second.ArtifactID || first.Version != second.Version || first.SHA256 != second.SHA256 || first.SizeBytes != second.SizeBytes || f.objects.Verify(ctx, previous) != nil {
		t.Fatal("stale multipart result changed canonical history/version or destroyed old diagnostic bytes")
	}
	if err := f.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM attempts WHERE job_id=$1)=2
		AND (SELECT count(*) FROM attempt_completions WHERE job_id=$1)=1
		AND NOT EXISTS(SELECT 1 FROM attempt_completions WHERE attempt_id=$2)`, job.ID, old.AttemptId).Scan(&valid); err != nil || !valid {
		t.Fatal("stale multipart replay created a second accepted completion", valid, err)
	}
	t.Logf("fully verified old nine-part result rejected three times after independent generation 2 success; canonical history/version and %d replacement bytes unchanged, old diagnostic version and physical cleanup verified", first.SizeBytes)
}
