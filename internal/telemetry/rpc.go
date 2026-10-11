package telemetry

import (
	"time"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"google.golang.org/grpc/codes"
)

func (m *Metrics) ObserveWorkerRPC(method string, code codes.Code, elapsed time.Duration) {
	var operation string
	// INVARIANT: neither arbitrary RPC paths nor unknown numeric status values
	// may create labels. Error messages and request identities are never observed.
	switch method {
	case pb.WorkerService_AcquireWork_FullMethodName:
		operation = "acquire_work"
	case pb.WorkerService_RenewLeases_FullMethodName:
		operation = "renew_leases"
	default:
		return
	}
	if elapsed < 0 {
		return
	}
	if code > codes.Unauthenticated {
		code = codes.Unknown
	}
	m.workerRPC.WithLabelValues(operation, code.String()).Observe(elapsed.Seconds())
}
