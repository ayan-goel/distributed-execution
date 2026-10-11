package telemetry

import (
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestQueueWaitHistogramUsesBoundedKindsAndRejectsInvalidValues(t *testing.T) {
	m := New()
	m.ObserveAssignmentQueueWait(0.025, false)
	m.ObserveAssignmentQueueWait(0.075, false)
	m.ObserveAssignmentQueueWait(5, true)
	m.ObserveAssignmentQueueWait(4e10, true)
	for _, invalid := range []float64{-1, math.NaN(), math.Inf(1), math.Inf(-1)} {
		m.ObserveAssignmentQueueWait(invalid, false)
	}
	w := httptest.NewRecorder()
	m.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	for _, want := range []string{
		`dispatch_queue_wait_seconds_count{kind="initial"} 2`,
		`dispatch_queue_wait_seconds_sum{kind="initial"} 0.1`,
		`dispatch_queue_wait_seconds_bucket{kind="initial",le="0.01"} 0`,
		`dispatch_queue_wait_seconds_bucket{kind="initial",le="0.1"} 2`,
		`dispatch_queue_wait_seconds_bucket{kind="retry",le="5"} 1`,
		`dispatch_queue_wait_seconds_bucket{kind="retry",le="+Inf"} 2`,
		`dispatch_queue_wait_seconds_count{kind="retry"} 2`,
	} {
		if !strings.Contains(w.Body.String(), want) {
			t.Fatal("missing queue-wait measurement", want, w.Body.String())
		}
	}
}
