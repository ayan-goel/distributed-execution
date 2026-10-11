package telemetry

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"google.golang.org/grpc/codes"
)

func TestWorkerRPCHistogramsHaveFixedBucketsAndBoundedLabels(t *testing.T) {
	m := New()
	m.ObserveWorkerRPC(pb.WorkerService_AcquireWork_FullMethodName, codes.OK, 20*time.Millisecond)
	m.ObserveWorkerRPC(pb.WorkerService_AcquireWork_FullMethodName, codes.OK, 80*time.Millisecond)
	m.ObserveWorkerRPC(pb.WorkerService_RenewLeases_FullMethodName, codes.DeadlineExceeded, 5*time.Second)
	m.ObserveWorkerRPC(pb.WorkerService_RenewLeases_FullMethodName, codes.Code(12345), time.Millisecond)
	m.ObserveWorkerRPC("/private-user-supplied-method", codes.OK, time.Second)
	m.ObserveWorkerRPC(pb.WorkerService_AcquireWork_FullMethodName, codes.OK, -time.Second)
	w := httptest.NewRecorder()
	m.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := w.Body.String()
	if w.Code != 200 {
		t.Fatal(w.Code, body)
	}
	for _, want := range []string{
		`dispatch_worker_rpc_duration_seconds_count{code="OK",operation="acquire_work"} 2`,
		`dispatch_worker_rpc_duration_seconds_sum{code="OK",operation="acquire_work"} 0.1`,
		`dispatch_worker_rpc_duration_seconds_bucket{code="OK",operation="acquire_work",le="0.025"} 1`,
		`dispatch_worker_rpc_duration_seconds_bucket{code="OK",operation="acquire_work",le="0.1"} 2`,
		`dispatch_worker_rpc_duration_seconds_count{code="DeadlineExceeded",operation="renew_leases"} 1`,
		`dispatch_worker_rpc_duration_seconds_count{code="Unknown",operation="renew_leases"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatal("missing histogram observation", want, body)
		}
	}
	for _, secret := range []string{"private-user", "Code(12345)", "request_id", "worker_id"} {
		if strings.Contains(body, secret) {
			t.Fatal("unbounded metric label", secret)
		}
	}
}

func TestWorkerRPCHistogramsAreIndependentAndConcurrent(t *testing.T) {
	m := New()
	var wg sync.WaitGroup
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.ObserveWorkerRPC(pb.WorkerService_RenewLeases_FullMethodName, codes.OK, time.Millisecond)
		}()
	}
	wg.Wait()
	w := httptest.NewRecorder()
	m.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(w.Body.String(), `dispatch_worker_rpc_duration_seconds_count{code="OK",operation="renew_leases"} 100`) {
		t.Fatal("concurrent observations were lost", w.Body.String())
	}
	w = httptest.NewRecorder()
	New().Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if strings.Contains(w.Body.String(), "dispatch_worker_rpc_duration_seconds_count{") {
		t.Fatal("new registry reused old observations")
	}
}
