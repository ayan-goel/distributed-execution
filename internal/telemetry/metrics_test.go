package telemetry

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func TestMetricsIndependentRegistriesExposeRuntimeWithoutPrivateLabels(t *testing.T) {
	for range 2 {
		metrics := New()
		r := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		r.Header.Set("Accept", "text/plain; version=0.0.4")
		w := httptest.NewRecorder()
		metrics.Handler().ServeHTTP(w, r)
		if w.Code != 200 || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain") ||
			!strings.Contains(w.Body.String(), "go_goroutines ") || !strings.Contains(w.Body.String(), "dispatch_server_start_time_seconds ") {
			t.Fatal("runtime metrics were unavailable", w.Code, w.Body.String())
		}
		if w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Fatal("metrics response lost boundary headers", w.Header())
		}
		for _, label := range []string{"job_id=", "attempt_id=", "project_id=", "worker_id=", "request_id=", "object_key=", "url="} {
			if strings.Contains(w.Body.String(), label) {
				t.Fatal("private or unbounded metric label", label)
			}
		}
	}
}

func TestMetricsRejectUnknownPathsAndWrites(t *testing.T) {
	handler := New().Handler()
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{http.MethodGet, "/", 404}, {http.MethodGet, "/v1/jobs", 404}, {http.MethodPost, "/metrics", 405},
	} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != tc.status {
			t.Fatal("metrics listener exposed an unexpected route", tc, w.Code)
		}
	}
}

type blockedMetricsCollector struct {
	started, release chan struct{}
	once             sync.Once
}

func (c *blockedMetricsCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- prometheus.NewDesc("dispatch_test_blocked", "Blocking fixture collector.", nil, nil)
}

func (c *blockedMetricsCollector) Collect(ch chan<- prometheus.Metric) {
	c.once.Do(func() { close(c.started) })
	<-c.release
	ch <- prometheus.MustNewConstMetric(prometheus.NewDesc("dispatch_test_blocked", "Blocking fixture collector.", nil, nil), prometheus.GaugeValue, 1)
}

func TestMetricsBoundConcurrentScrapesAndResponseTime(t *testing.T) {
	collector := &blockedMetricsCollector{started: make(chan struct{}), release: make(chan struct{})}
	defer close(collector.release)
	handler := New(collector).Handler()
	first := httptest.NewRecorder()
	done := make(chan struct{})
	go func() { handler.ServeHTTP(first, httptest.NewRequest(http.MethodGet, "/metrics", nil)); close(done) }()
	select {
	case <-collector.started:
	case <-time.After(time.Second):
		t.Fatal("collector did not start")
	}
	second := httptest.NewRecorder()
	handler.ServeHTTP(second, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if second.Code != http.StatusServiceUnavailable {
		t.Fatal("concurrent scrape bypassed bound", second.Code)
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("blocked collection held the HTTP response indefinitely")
	}
	if first.Code != http.StatusServiceUnavailable {
		t.Fatal("slow scrape did not report timeout", first.Code)
	}
}
