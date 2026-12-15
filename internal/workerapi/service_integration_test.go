//go:build integration

package workerapi

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"math"
	"net"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/telemetry"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestMTLSRegistrationHeartbeatRestartAndTakeover(t *testing.T) {
	pool := workerTestPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ca, roots := testCA(t)
	serverCert := testLeaf(t, ca, x509.ExtKeyUsageServerAuth)
	cert := testLeaf(t, ca, x509.ExtKeyUsageClientAuth)
	policy := store.WorkerProvision{Name: "rpc-host", CertificateSHA256: sha256.Sum256(cert.Certificate[0]), Resources: spec.Resources{CPUMillis: 4000, MemoryMiB: 8192, ScratchMiB: 16384}, Slots: 4, Labels: map[string]string{"os": "linux", "architecture": runtime.GOARCH}, Projects: []string{"research"}}
	id, err := store.ProvisionWorker(ctx, pool, policy)
	if err != nil {
		t.Fatal(err)
	}
	var metrics *telemetry.Metrics
	start := func() (pb.WorkerServiceClient, func()) {
		t.Helper()
		metrics = telemetry.New()
		service := NewServiceWithAssignmentObserver(pool, store.AcquisitionPolicy{}, nil, metrics.ObserveAssignmentQueueWait)
		server, err := NewServerWithObservers(pool, serverCert, roots, service, ServerObservers{RPC: metrics.ObserveWorkerRPC, Result: metrics.ObserveWorkerRejection})
		if err != nil {
			t.Fatal(err)
		}
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- server.Serve(listener) }()
		conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: roots, Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13})))
		if err != nil {
			server.Stop()
			t.Fatal(err)
		}
		stopped := false
		stop := func() {
			if stopped {
				return
			}
			stopped = true
			_ = conn.Close()
			server.Stop()
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
		t.Cleanup(stop)
		return pb.NewWorkerServiceClient(conn), stop
	}
	client, stop := start()
	r := &pb.RegisterWorkerRequest{WorkerId: id.WorkerID, RequestId: uuid.NewString(), RequestedSessionId: uuid.NewString(), ProtocolVersion: 1, Allocatable: &pb.Resources{CpuMillis: 4000, MemoryBytes: 8192 << 20, ScratchBytes: 16384 << 20}, ExecutionSlots: 4, Labels: policy.Labels, Capabilities: []string{"docker.v1", "cpu.hard", "memory.hard", "pids.hard", "scratch.quota"}}
	session, err := client.RegisterWorker(ctx, r)
	if err != nil || session.GetSessionGeneration() != 1 || !session.GetCleanupRequired() {
		t.Fatal("registration RPC failed", err)
	}
	h := &pb.HeartbeatRequest{Session: session.Session, RequestId: uuid.NewString(), ReportSequence: 1, RuntimeHealthy: true, ReconciliationComplete: true}
	if result, err := client.Heartbeat(ctx, h); err != nil || result.GetReconcile() || result.GetDrain() {
		t.Fatal("heartbeat RPC did not make host ready", err)
	}
	acquire := &pb.AcquireWorkRequest{Session: session.Session, RequestId: uuid.NewString()}
	if result, err := client.AcquireWork(ctx, acquire); err != nil || result.GetNoWork() != pb.NoWorkReason_QUEUE_EMPTY {
		t.Fatal("empty queue RPC failed", result, err)
	}
	file, err := os.Open("../../schema/examples/job.yaml")
	if err != nil {
		t.Fatal(err)
	}
	job, err := spec.DecodeJob(file)
	_ = file.Close()
	if err != nil {
		t.Fatal(err)
	}
	job.Spec.Inputs = nil
	job.Spec.Placement.Labels["architecture"] = runtime.GOARCH
	job.Spec.Image = "registry.example.org/eval@sha256:" + strings.Repeat("a", 64)
	canonical, hash, err := job.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	queued, err := store.SubmitJob(ctx, pool, uuid.NewString(), hash, job)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := client.AcquireWork(ctx, acquire); err != nil || result.GetNoWork() != pb.NoWorkReason_QUEUE_EMPTY {
		t.Fatal("no-work replay acquired a later job", result, err)
	}
	acquire.RequestId = uuid.NewString()
	assigned, err := client.AcquireWork(ctx, acquire)
	if err != nil || assigned.GetAssignment() == nil {
		t.Fatal("assignment RPC failed", assigned, err)
	}
	assignment := assigned.GetAssignment()
	if assignment.GetAuthority().GetJobId() != queued.ID || assignment.GetAuthority().GetWorkerId() != id.WorkerID || assignment.GetAuthority().GetSessionId() != session.Session.SessionId || assignment.SpecSha256 != hash || string(assignment.CanonicalJobSpecJson) != string(canonical) || assignment.LeaseDurationMs == 0 || assignment.LeaseDurationMs > 30000 || assignment.Resources.MemoryBytes != uint64(job.Spec.Resources.MemoryMiB)<<20 {
		t.Fatal("wire assignment changed authoritative data", assignment)
	}
	spoofed := proto.Clone(acquire).(*pb.AcquireWorkRequest)
	spoofed.Session.WorkerId = uuid.NewString()
	if _, err := client.AcquireWork(ctx, spoofed); status.Code(err) != codes.PermissionDenied {
		t.Fatal("cross-worker acquisition accepted", err)
	}
	for _, change := range []func(*pb.RegisterWorkerRequest){func(r *pb.RegisterWorkerRequest) { r.Allocatable.MemoryBytes = math.MaxUint64 }, func(r *pb.RegisterWorkerRequest) { r.Allocatable.MemoryBytes++ }, func(r *pb.RegisterWorkerRequest) { r.ExecutionSlots = 1001 }, func(r *pb.RegisterWorkerRequest) { r.ProtocolVersion = 2 }} {
		bad := proto.Clone(r).(*pb.RegisterWorkerRequest)
		change(bad)
		if _, err := client.RegisterWorker(ctx, bad); status.Code(err) != codes.InvalidArgument {
			t.Fatal("invalid registration crossed RPC boundary", err)
		}
	}
	badHeartbeat := proto.Clone(h).(*pb.HeartbeatRequest)
	badHeartbeat.ReportSequence = math.MaxUint64
	if _, err := client.Heartbeat(ctx, badHeartbeat); status.Code(err) != codes.InvalidArgument {
		t.Fatal("heartbeat sequence overflow accepted", err)
	}
	renewal := &pb.RenewLeasesRequest{Session: session.Session, RequestId: uuid.NewString(), Attempts: []*pb.AttemptAuthority{assignment.Authority}}
	renewed, err := client.RenewLeases(ctx, renewal)
	if err != nil || len(renewed.GetResults()) != 1 || renewed.Results[0].Decision != pb.Decision_ACCEPTED || renewed.Results[0].RemainingMs != 30000 || renewed.Results[0].PhaseRemainingMs == 0 || !proto.Equal(renewed.Results[0].Authority, assignment.Authority) {
		t.Fatal("renewal RPC lost authority", renewed, err)
	}
	var renewedExpiry time.Time
	if err = pool.QueryRow(ctx, "SELECT lease_expires_at FROM attempts WHERE id=$1", assignment.Authority.AttemptId).Scan(&renewedExpiry); err != nil {
		t.Fatal(err)
	}
	assertRPCMetric(t, metrics, "acquire_work", "OK", 3)
	assertRPCMetric(t, metrics, "acquire_work", "PermissionDenied", 1)
	assertRPCMetric(t, metrics, "renew_leases", "OK", 1)
	assertQueueWaitMetric(t, metrics, "initial", 1)
	assertQueueWaitMetric(t, metrics, "retry", 0)
	blocker, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback(context.Background())
	if _, err := blocker.Exec(ctx, "SELECT id FROM attempts WHERE id=$1 FOR UPDATE", assignment.Authority.AttemptId); err != nil {
		t.Fatal(err)
	}
	short, cancelShort := context.WithTimeout(ctx, 100*time.Millisecond)
	blockedRenewal := proto.Clone(renewal).(*pb.RenewLeasesRequest)
	blockedRenewal.RequestId = uuid.NewString()
	_, err = client.RenewLeases(short, blockedRenewal)
	cancelShort()
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatal("blocked renewal did not expire", err)
	}
	// The client can cancel its stream before the server deadline fires. Both
	// statuses describe the same failed call, depending on which signal wins.
	assertRPCMetric(t, metrics, "renew_leases", "DeadlineExceeded", 1, "Canceled")
	if err := blocker.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var afterDeadline time.Time
	var cancelledRequests int
	if err := pool.QueryRow(ctx, `SELECT lease_expires_at,
		(SELECT count(*) FROM worker_lease_requests WHERE request_id=$2)
		FROM attempts WHERE id=$1`, assignment.Authority.AttemptId, blockedRenewal.RequestId).Scan(&afterDeadline, &cancelledRequests); err != nil || !afterDeadline.Equal(renewedExpiry) || cancelledRequests != 0 {
		t.Fatal("deadline observation changed lease authority or retained a failed request", afterDeadline, cancelledRequests, err)
	}
	for _, tc := range []struct {
		change func(*pb.RenewLeasesRequest)
		code   codes.Code
	}{
		{func(r *pb.RenewLeasesRequest) { r.Attempts[0].Generation = math.MaxUint64 }, codes.InvalidArgument},
		{func(r *pb.RenewLeasesRequest) { r.Attempts = nil }, codes.InvalidArgument},
		{func(r *pb.RenewLeasesRequest) {
			for len(r.Attempts) < 65 {
				r.Attempts = append(r.Attempts, r.Attempts[0])
			}
		}, codes.InvalidArgument},
		{func(r *pb.RenewLeasesRequest) { r.Attempts = append(r.Attempts, r.Attempts[0]) }, codes.InvalidArgument},
		{func(r *pb.RenewLeasesRequest) { r.Attempts[0].WorkerId = uuid.NewString() }, codes.PermissionDenied},
		{func(r *pb.RenewLeasesRequest) { r.Attempts[0].SessionId = uuid.NewString() }, codes.PermissionDenied},
		{func(r *pb.RenewLeasesRequest) { r.Attempts[0].Generation++ }, codes.AlreadyExists},
	} {
		bad := proto.Clone(renewal).(*pb.RenewLeasesRequest)
		tc.change(bad)
		if _, err := client.RenewLeases(ctx, bad); status.Code(err) != tc.code {
			t.Fatal("invalid renewal crossed RPC boundary", err, tc.code)
		}
	}
	phase := &pb.ReportPhaseRequest{Authority: assignment.Authority, EventId: uuid.NewString(), Phase: pb.AttemptState_STARTING}
	if result, err := client.ReportPhase(ctx, phase); err != nil || result.GetDecision() != pb.Decision_ACCEPTED || result.GetState() != pb.AttemptState_STARTING {
		t.Fatal("startup phase RPC failed", result, err)
	}
	starting := proto.Clone(phase).(*pb.ReportPhaseRequest)
	phase.EventId = uuid.NewString()
	phase.Phase = pb.AttemptState_RUNNING
	phase.ContainerId = strings.Repeat("a", 64)
	if result, err := client.ReportPhase(ctx, phase); err != nil || result.GetDecision() != pb.Decision_ACCEPTED || result.GetState() != pb.AttemptState_RUNNING {
		t.Fatal("running phase RPC failed", result, err)
	}
	if result, err := client.ReportPhase(ctx, starting); err != nil || result.GetState() != pb.AttemptState_RUNNING {
		t.Fatal("startup replay regressed state", result, err)
	}
	for _, tc := range []struct {
		change func(*pb.ReportPhaseRequest)
		code   codes.Code
	}{
		{func(r *pb.ReportPhaseRequest) { r.Authority.Generation = math.MaxUint64 }, codes.InvalidArgument},
		{func(r *pb.ReportPhaseRequest) { r.Authority.WorkerId = uuid.NewString() }, codes.PermissionDenied},
		{func(r *pb.ReportPhaseRequest) { r.Phase = pb.AttemptState_SUCCEEDED }, codes.InvalidArgument},
		{func(r *pb.ReportPhaseRequest) { r.Phase = pb.AttemptState(999) }, codes.InvalidArgument},
		{func(r *pb.ReportPhaseRequest) { r.ContainerId = "short" }, codes.InvalidArgument},
		{func(r *pb.ReportPhaseRequest) { r.ContainerId = strings.Repeat("b", 64) }, codes.AlreadyExists},
		{func(r *pb.ReportPhaseRequest) { r.Phase = pb.AttemptState_FINALIZING; r.EventId = uuid.NewString() }, codes.InvalidArgument},
	} {
		bad := proto.Clone(phase).(*pb.ReportPhaseRequest)
		tc.change(bad)
		if _, err := client.ReportPhase(ctx, bad); status.Code(err) != tc.code {
			t.Fatal("invalid phase crossed RPC boundary", err, tc.code)
		}
	}
	stop()
	client, _ = start()
	if again, err := client.RegisterWorker(ctx, r); err != nil || again.GetSessionGeneration() != 1 || again.GetCleanupRequired() {
		t.Fatal("RPC restart lost reconciled session", err)
	}
	if result, err := client.ReportPhase(ctx, phase); err != nil || result.GetDecision() != pb.Decision_ACCEPTED || result.GetState() != pb.AttemptState_RUNNING {
		t.Fatal("restart lost phase replay", result, err)
	}
	code := int32(0)
	phase.EventId = uuid.NewString()
	phase.Phase = pb.AttemptState_FINALIZING
	phase.ExitCode = &code
	if result, err := client.ReportPhase(ctx, phase); err != nil || result.GetDecision() != pb.Decision_ACCEPTED || result.GetState() != pb.AttemptState_FINALIZING {
		t.Fatal("explicit zero exit was lost", result, err)
	}
	var savedExit *int32
	if err := pool.QueryRow(ctx, "SELECT exit_code FROM attempts WHERE id=$1", assignment.Authority.AttemptId).Scan(&savedExit); err != nil || savedExit == nil || *savedExit != 0 {
		t.Fatal(savedExit, err)
	}
	if replay, err := client.RenewLeases(ctx, renewal); err != nil || len(replay.GetResults()) != 1 || replay.Results[0].Decision != pb.Decision_ACCEPTED || replay.Results[0].RemainingMs > renewed.Results[0].RemainingMs {
		t.Fatal("restart lost renewal replay", replay, err)
	}
	var afterReplay time.Time
	if err = pool.QueryRow(ctx, "SELECT lease_expires_at FROM attempts WHERE id=$1", assignment.Authority.AttemptId).Scan(&afterReplay); err != nil || !afterReplay.Equal(renewedExpiry) {
		t.Fatal("RPC retry extended lease", afterReplay, err)
	}
	if replay, err := client.AcquireWork(ctx, acquire); err != nil || replay.GetAssignment().GetAuthority().GetAttemptId() != assignment.Authority.AttemptId || replay.GetAssignment().GetLeaseDurationMs() > assignment.LeaseDurationMs {
		t.Fatal("restart lost or renewed assignment", replay, err)
	}
	listing := &pb.ListAssignmentsRequest{Session: session.Session, PageSize: 1}
	if page, err := client.ListAssignments(ctx, listing); err != nil || len(page.GetAssignments()) != 1 || page.Assignments[0].GetAuthority().GetAttemptId() != assignment.Authority.AttemptId || page.Assignments[0].GetLeaseDurationMs() > assignment.LeaseDurationMs || page.NextAfterJobId != "" {
		t.Fatal("restart inventory changed authority", page, err)
	}
	badPage := proto.Clone(listing).(*pb.ListAssignmentsRequest)
	badPage.PageSize = 65
	if _, err := client.ListAssignments(ctx, badPage); status.Code(err) != codes.InvalidArgument {
		t.Fatal("unbounded page accepted", err)
	}
	badPage.PageSize = 1
	badPage.Session.WorkerId = uuid.NewString()
	if _, err := client.ListAssignments(ctx, badPage); status.Code(err) != codes.PermissionDenied {
		t.Fatal("cross-worker inventory accepted", err)
	}
	if _, err := pool.Exec(ctx, "UPDATE attempts SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", assignment.Authority.AttemptId); err != nil {
		t.Fatal(err)
	}
	if expired, err := client.AcquireWork(ctx, acquire); err != nil || expired.GetRejected() != pb.Decision_FENCED {
		t.Fatal("expired replay returned authority", expired, err)
	}
	if result, err := client.ReportPhase(ctx, phase); err != nil || result.GetDecision() != pb.Decision_FENCED {
		t.Fatal("expired phase replay accepted", result, err)
	}
	completion := validCompletionWire()
	completion.Authority = assignment.Authority
	completion.Reason = pb.FailureReason_TRANSFER_FAILED
	completion.Outputs = nil
	signWireCompletion(t, completion)
	if reply, err := client.CompleteAttempt(ctx, completion); err != nil || reply.GetDecision() != pb.Decision_FENCED {
		t.Fatal("expired completion accepted", reply, err)
	}
	if expired, err := client.RenewLeases(ctx, renewal); err != nil || len(expired.GetResults()) != 1 || expired.Results[0].Decision != pb.Decision_FENCED || expired.Results[0].RemainingMs != 0 || expired.Results[0].PhaseRemainingMs != 0 {
		t.Fatal("expired renewal returned authority", expired, err)
	}
	assertRPCMetric(t, metrics, "renew_leases", "OK", 2)
	for _, operation := range []string{"acquire_work", "report_phase", "complete_attempt", "renew_leases"} {
		assertStaleMetric(t, metrics, operation, "attempt_fenced", 1)
	}
	assertQueueWaitMetric(t, metrics, "initial", 0)
	assertQueueWaitMetric(t, metrics, "retry", 0)
	if page, err := client.ListAssignments(ctx, listing); err != nil || len(page.GetAssignments()) != 0 {
		t.Fatal("expired assignment appeared in inventory", page, err)
	}
	next := proto.Clone(r).(*pb.RegisterWorkerRequest)
	next.RequestId = uuid.NewString()
	next.RequestedSessionId = uuid.NewString()
	if _, err := client.RegisterWorker(ctx, next); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("concurrent live incarnation accepted", err)
	}
	if err := store.ApproveSessionTakeover(ctx, pool, id.WorkerID, r.RequestedSessionId, next.RequestedSessionId); err != nil {
		t.Fatal(err)
	}
	replacement, err := client.RegisterWorker(ctx, next)
	if err != nil || replacement.GetSessionGeneration() != 2 || !replacement.GetCleanupRequired() {
		t.Fatal("approved RPC takeover failed", err)
	}
	if _, err := client.Heartbeat(ctx, h); status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "SESSION_FENCED" {
		t.Fatal("old session still accepted RPCs", err)
	}
	if _, err := client.AcquireWork(ctx, acquire); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("old session replayed acquisition", err)
	}
	if _, err := client.ListAssignments(ctx, listing); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("old session recovered inventory", err)
	}
	if _, err := client.RenewLeases(ctx, renewal); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("old session replayed renewal", err)
	}
	if _, err := client.ReportPhase(ctx, phase); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("old session replayed phase", err)
	}
	for _, operation := range []string{"heartbeat", "acquire_work", "list_assignments", "renew_leases", "report_phase"} {
		assertStaleMetric(t, metrics, operation, "session_fenced", 1)
	}
	if _, err := client.Heartbeat(ctx, &pb.HeartbeatRequest{Session: replacement.Session, RequestId: uuid.NewString(), ReportSequence: 1, RuntimeHealthy: true, ReconciliationComplete: true}); err != nil {
		t.Fatal("replacement did not reconcile empty fixture inventory", err)
	}
	if _, err := pool.Exec(ctx, "UPDATE jobs SET next_eligible_at=clock_timestamp()-interval '3 seconds' WHERE id=$1", queued.ID); err != nil {
		t.Fatal(err)
	}
	retryRequest := &pb.AcquireWorkRequest{Session: replacement.Session, RequestId: uuid.NewString()}
	for range 2 {
		retried, err := client.AcquireWork(ctx, retryRequest)
		if err != nil || retried.GetAssignment().GetAuthority().GetGeneration() != 2 {
			t.Fatal("replacement did not assign/replay automatic retry", retried, err)
		}
	}
	assertQueueWaitMetric(t, metrics, "initial", 0)
	assertQueueWaitMetric(t, metrics, "retry", 1)
	if err := store.RevokeWorkerCredential(ctx, pool, id.WorkerID, id.CredentialID); err != nil {
		t.Fatal(err)
	}
	if _, err := client.RenewLeases(ctx, renewal); status.Code(err) != codes.Unauthenticated {
		t.Fatal("revoked credential replayed renewal", err)
	}
	assertRPCMetric(t, metrics, "renew_leases", "Unauthenticated", 1)
	assertStaleMetric(t, metrics, "renew_leases", "session_fenced", 1)
	if _, err := client.ReportPhase(ctx, phase); status.Code(err) != codes.Unauthenticated {
		t.Fatal("revoked credential replayed phase", err)
	}
}
