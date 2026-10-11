package telemetry

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestStaleWorkerRejectionsClassifyTypedResultsAndStableErrors(t *testing.T) {
	m := New()
	fenced := &pb.MutationResponse{Decision: pb.Decision_FENCED}
	for _, tc := range []struct {
		method   string
		response any
		err      error
	}{
		{pb.WorkerService_AcquireWork_FullMethodName, &pb.AcquireWorkResponse{Outcome: &pb.AcquireWorkResponse_Rejected{Rejected: pb.Decision_FENCED}}, nil},
		{pb.WorkerService_ReportPhase_FullMethodName, fenced, nil},
		{pb.WorkerService_RegisterLogSegment_FullMethodName, fenced, nil},
		{pb.WorkerService_CompleteAttempt_FullMethodName, &pb.CompleteAttemptResponse{Decision: pb.Decision_FENCED}, nil},
		{pb.WorkerService_RenewLeases_FullMethodName, &pb.RenewLeasesResponse{Results: []*pb.LeaseResult{{Decision: pb.Decision_FENCED}, {Decision: pb.Decision_ACCEPTED}, {Decision: pb.Decision_FENCED}, {Decision: pb.Decision_STOP_REQUESTED}, {Decision: pb.Decision_ALREADY_TERMINAL}}}, nil},
		{pb.WorkerService_Heartbeat_FullMethodName, nil, status.Error(codes.Aborted, "STALE_HEARTBEAT")},
		{pb.WorkerService_ListAssignments_FullMethodName, nil, status.Error(codes.FailedPrecondition, "SESSION_FENCED")},
		{pb.WorkerService_RegisterWorker_FullMethodName, nil, status.Error(codes.FailedPrecondition, "SESSION_FENCED")},
		{pb.WorkerService_CreateUpload_FullMethodName, nil, status.Error(codes.FailedPrecondition, "UPLOAD_FENCED")},
		{pb.WorkerService_GrantUploadPart_FullMethodName, nil, status.Error(codes.FailedPrecondition, "UPLOAD_FENCED")},
		{pb.WorkerService_FinalizeUpload_FullMethodName, nil, status.Error(codes.FailedPrecondition, "UPLOAD_FENCED")},
	} {
		m.ObserveWorkerRejection(tc.method, tc.response, tc.err)
	}
	body := scrapeStaleMetrics(t, m)
	for _, want := range []string{
		`dispatch_worker_stale_rejections_total{operation="acquire_work",reason="attempt_fenced"} 1`,
		`dispatch_worker_stale_rejections_total{operation="report_phase",reason="attempt_fenced"} 1`,
		`dispatch_worker_stale_rejections_total{operation="register_log_segment",reason="attempt_fenced"} 1`,
		`dispatch_worker_stale_rejections_total{operation="complete_attempt",reason="attempt_fenced"} 1`,
		`dispatch_worker_stale_rejections_total{operation="renew_leases",reason="attempt_fenced"} 2`,
		`dispatch_worker_stale_rejections_total{operation="heartbeat",reason="stale_heartbeat"} 1`,
		`dispatch_worker_stale_rejections_total{operation="list_assignments",reason="session_fenced"} 1`,
		`dispatch_worker_stale_rejections_total{operation="register_worker",reason="session_fenced"} 1`,
		`dispatch_worker_stale_rejections_total{operation="create_upload",reason="attempt_fenced"} 1`,
		`dispatch_worker_stale_rejections_total{operation="grant_upload_part",reason="attempt_fenced"} 1`,
		`dispatch_worker_stale_rejections_total{operation="finalize_upload",reason="attempt_fenced"} 1`,
	} {
		if !strings.Contains(body, want+"\n") {
			t.Fatal("missing stale rejection", want, body)
		}
	}
	if strings.Contains(scrapeStaleMetrics(t, New()), "dispatch_worker_stale_rejections_total{") {
		t.Fatal("registry retained old counters")
	}
}

func TestStaleWorkerRejectionsExcludeBenignOutcomesAndUnboundedLabels(t *testing.T) {
	m := New()
	for _, decision := range []pb.Decision{pb.Decision_ACCEPTED, pb.Decision_STOP_REQUESTED, pb.Decision_ALREADY_TERMINAL, pb.Decision(999)} {
		m.ObserveWorkerRejection(pb.WorkerService_ReportPhase_FullMethodName, &pb.MutationResponse{Decision: decision}, nil)
		m.ObserveWorkerRejection(pb.WorkerService_CompleteAttempt_FullMethodName, &pb.CompleteAttemptResponse{Decision: decision}, nil)
	}
	for _, err := range []error{nil, status.Error(codes.Unavailable, "SESSION_FENCED"), status.Error(codes.FailedPrecondition, "private-token"), status.Error(codes.FailedPrecondition, "UPLOAD_STOP_REQUESTED"), status.Error(codes.FailedPrecondition, "UPLOAD_ALREADY_TERMINAL"), status.Error(codes.Unauthenticated, "UNAUTHORIZED_WORKER"), status.Error(codes.DeadlineExceeded, "DEADLINE_EXCEEDED")} {
		m.ObserveWorkerRejection(pb.WorkerService_CreateUpload_FullMethodName, nil, err)
	}
	m.ObserveWorkerRejection("/private-project/path", nil, status.Error(codes.FailedPrecondition, "SESSION_FENCED"))
	m.ObserveWorkerRejection(pb.WorkerService_Heartbeat_FullMethodName, nil, status.Error(codes.FailedPrecondition, "UPLOAD_FENCED"))
	m.ObserveWorkerRejection(pb.WorkerService_ReportPhase_FullMethodName, nil, status.Error(codes.Aborted, "STALE_HEARTBEAT"))
	m.ObserveWorkerRejection(pb.WorkerService_ReportPhase_FullMethodName, (*pb.MutationResponse)(nil), nil)
	m.ObserveWorkerRejection(pb.WorkerService_RenewLeases_FullMethodName, (*pb.RenewLeasesResponse)(nil), nil)
	m.ObserveWorkerRejection(pb.WorkerService_RenewLeases_FullMethodName, &pb.RenewLeasesResponse{Results: []*pb.LeaseResult{nil}}, nil)
	m.ObserveWorkerRejection(pb.WorkerService_ReportPhase_FullMethodName, &pb.CompleteAttemptResponse{Decision: pb.Decision_FENCED}, nil)
	m.ObserveWorkerRejection(pb.WorkerService_ReportPhase_FullMethodName, &pb.MutationResponse{Decision: pb.Decision_FENCED}, status.Error(codes.Unavailable, "ignored response"))
	if body := scrapeStaleMetrics(t, m); strings.Contains(body, "dispatch_worker_stale_rejections_total{") || strings.Contains(body, "private-") {
		t.Fatal("non-stale/unbounded input became metric", body)
	}
}

func TestStaleWorkerRejectionsConcurrentObservation(t *testing.T) {
	m := New()
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.ObserveWorkerRejection(pb.WorkerService_ReportPhase_FullMethodName, &pb.MutationResponse{Decision: pb.Decision_FENCED}, nil)
		}()
	}
	wg.Wait()
	if body := scrapeStaleMetrics(t, m); !strings.Contains(body, "dispatch_worker_stale_rejections_total{operation=\"report_phase\",reason=\"attempt_fenced\"} 32\n") {
		t.Fatal(body)
	}
}

func scrapeStaleMetrics(t *testing.T, m *Metrics) string {
	t.Helper()
	w := httptest.NewRecorder()
	m.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	return w.Body.String()
}
