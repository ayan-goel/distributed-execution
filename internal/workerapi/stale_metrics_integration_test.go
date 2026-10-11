//go:build integration

package workerapi

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/telemetry"
)

func assertStaleMetric(t *testing.T, metrics *telemetry.Metrics, operation, reason string, count int) {
	t.Helper()
	want := fmt.Sprintf("dispatch_worker_stale_rejections_total{operation=%q,reason=%q} %d\n", operation, reason, count)
	deadline := time.Now().Add(time.Second)
	for {
		w := httptest.NewRecorder()
		metrics.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if w.Code == 200 && strings.Contains(w.Body.String(), want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("missing stale rejection", want, w.Code, w.Body.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}
