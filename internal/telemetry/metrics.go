package telemetry

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct{ registry *prometheus.Registry }

func New(extra ...prometheus.Collector) *Metrics {
	// Each server owns its registry. Process-global registration would mix
	// observations across embedded servers and collide during tests/restarts.
	registry := prometheus.NewRegistry()
	started := prometheus.NewGauge(prometheus.GaugeOpts{Name: "dispatch_server_start_time_seconds", Help: "Unix timestamp when this server metrics registry started."})
	started.Set(float64(time.Now().UnixNano()) / float64(time.Second))
	registry.MustRegister(started, collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	registry.MustRegister(extra...)
	return &Metrics{registry: registry}
}

func (m *Metrics) Handler() http.Handler {
	// One concurrent scrape and a short response deadline keep monitoring from
	// multiplying collection work or consuming the control plane's request slots.
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{MaxRequestsInFlight: 1, Timeout: 2 * time.Second}))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		mux.ServeHTTP(w, r)
	})
}
