//go:build integration

package workerapi

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"dispatch.local/dispatch/internal/telemetry"
)

func assertQueueWaitMetric(t *testing.T, metrics *telemetry.Metrics, kind string, count int) {
	t.Helper()
	w := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	want := fmt.Sprintf("dispatch_queue_wait_seconds_count{kind=%q} %d\n", kind, count)
	if w.Code != 200 || !strings.Contains(w.Body.String(), want) {
		t.Fatal("missing committed queue-wait measurement", want, w.Code, w.Body.String())
	}
}
