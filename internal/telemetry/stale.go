package telemetry

import (
	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (m *Metrics) ObserveWorkerRejection(method string, response any, err error) {
	// INVARIANT: operation and reason come only from protocol constants. Never
	// use raw RPC paths, error messages, or response identities as labels.
	var operation string
	switch method {
	case pb.WorkerService_RegisterWorker_FullMethodName:
		operation = "register_worker"
	case pb.WorkerService_Heartbeat_FullMethodName:
		operation = "heartbeat"
	case pb.WorkerService_AcquireWork_FullMethodName:
		operation = "acquire_work"
	case pb.WorkerService_ListAssignments_FullMethodName:
		operation = "list_assignments"
	case pb.WorkerService_ReportPhase_FullMethodName:
		operation = "report_phase"
	case pb.WorkerService_RenewLeases_FullMethodName:
		operation = "renew_leases"
	case pb.WorkerService_CreateUpload_FullMethodName:
		operation = "create_upload"
	case pb.WorkerService_GrantUploadPart_FullMethodName:
		operation = "grant_upload_part"
	case pb.WorkerService_FinalizeUpload_FullMethodName:
		operation = "finalize_upload"
	case pb.WorkerService_RegisterLogSegment_FullMethodName:
		operation = "register_log_segment"
	case pb.WorkerService_CompleteAttempt_FullMethodName:
		operation = "complete_attempt"
	default:
		return
	}
	if err != nil {
		s := status.Convert(err)
		reason := ""
		switch {
		case s.Code() == codes.FailedPrecondition && s.Message() == "SESSION_FENCED":
			reason = "session_fenced"
		case s.Code() == codes.Aborted && s.Message() == "STALE_HEARTBEAT" && operation == "heartbeat":
			reason = "stale_heartbeat"
		case s.Code() == codes.FailedPrecondition && s.Message() == "UPLOAD_FENCED" && (operation == "create_upload" || operation == "grant_upload_part" || operation == "finalize_upload"):
			reason = "attempt_fenced"
		}
		if reason != "" {
			m.stale.WithLabelValues(operation, reason).Inc()
		}
		return
	}
	count := 0
	switch method {
	case pb.WorkerService_AcquireWork_FullMethodName:
		if r, ok := response.(*pb.AcquireWorkResponse); ok && r.GetRejected() == pb.Decision_FENCED {
			count = 1
		}
	case pb.WorkerService_ReportPhase_FullMethodName, pb.WorkerService_RegisterLogSegment_FullMethodName:
		if r, ok := response.(*pb.MutationResponse); ok && r.GetDecision() == pb.Decision_FENCED {
			count = 1
		}
	case pb.WorkerService_CompleteAttempt_FullMethodName:
		if r, ok := response.(*pb.CompleteAttemptResponse); ok && r.GetDecision() == pb.Decision_FENCED {
			count = 1
		}
	case pb.WorkerService_RenewLeases_FullMethodName:
		if r, ok := response.(*pb.RenewLeasesResponse); ok {
			// A successful batch can mix live and fenced authority. Count only
			// rejected members, rather than treating gRPC OK as acceptance.
			for _, result := range r.GetResults() {
				if result.GetDecision() == pb.Decision_FENCED {
					count++
				}
			}
		}
	}
	if count > 0 {
		m.stale.WithLabelValues(operation, "attempt_fenced").Add(float64(count))
	}
}
