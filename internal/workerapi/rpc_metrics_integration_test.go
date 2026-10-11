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

func assertRPCMetric(t *testing.T, metrics *telemetry.Metrics, operation, code string, count int, alternatives ...string) {
	t.Helper()
	var wanted []string
	for _, value := range append([]string{code}, alternatives...) {
		wanted = append(wanted, fmt.Sprintf(`dispatch_worker_rpc_duration_seconds_count{code="%s",operation="%s"} %d`, value, operation, count))
	}
	deadline := time.Now().Add(time.Second)
	for {
		w := httptest.NewRecorder()
		metrics.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if w.Code == 200 {
			for _, want := range wanted {
				if strings.Contains(w.Body.String(), want+"\n") {
					return
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("missing authenticated RPC measurement", wanted, w.Code, w.Body.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}
