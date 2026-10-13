package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"dispatch.local/dispatch/internal/store"
)

func TestPlatformCollectorExportsZeroLogEvidence(t *testing.T) {
	collector := &platformCollector{ctx: context.Background(), load: func(context.Context) (store.PlatformSnapshot, error) {
		return store.PlatformSnapshot{}, nil
	}}
	w := httptest.NewRecorder()
	New(collector).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	for _, want := range []string{
		`# TYPE dispatch_log_gap_records gauge`,
		`dispatch_log_gap_records{stream="stdout"} 0`,
		`dispatch_log_gap_records{stream="stderr"} 0`,
		`# TYPE dispatch_log_finished_attempts gauge`,
		`dispatch_log_finished_attempts{status="complete"} 0`,
		`dispatch_log_finished_attempts{status="incomplete"} 0`,
		`dispatch_log_finished_attempts{status="unreported"} 0`,
	} {
		if !strings.Contains(w.Body.String(), want) {
			t.Fatal("missing log evidence", want)
		}
	}
}
