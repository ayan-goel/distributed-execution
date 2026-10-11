package telemetry

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	registry  *prometheus.Registry
	workerRPC *prometheus.HistogramVec
	queueWait *prometheus.HistogramVec
	stale     *prometheus.CounterVec
}

func New(extra ...prometheus.Collector) *Metrics {
	// Each server owns its registry. Process-global registration would mix
	// observations across embedded servers and collide during tests/restarts.
	registry := prometheus.NewRegistry()
	// Millisecond buckets distinguish normal local control-plane calls, while
	// the upper buckets cover the five-second worker RPC budget and overruns.
	rpc := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "dispatch_worker_rpc_duration_seconds", Help: "Server handling duration for acquisition and batched lease renewal RPCs, including authentication; excludes network transit.",
		Buckets: []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
	}, []string{"operation", "code"})
	// Queue waits span immediate dispatch, ten-minute priority aging, and long
	// research queues. Fixed buckets bound storage; +Inf retains longer waits.
	queue := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "dispatch_queue_wait_seconds", Help: "Time from attempt eligibility to a newly committed assignment; excludes retry backoff and previous execution.",
		Buckets: []float64{0.001, 0.01, 0.1, 0.5, 1, 5, 10, 30, 60, 300, 600, 1800, 3600, 21600, 86400},
	}, []string{"kind"})
	queue.WithLabelValues("initial")
	queue.WithLabelValues("retry")
	stale := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "dispatch_worker_stale_rejections_total", Help: "Observed stale worker rejections; fenced renewal members count individually, session and heartbeat errors count per RPC.",
	}, []string{"operation", "reason"})
	started := prometheus.NewGauge(prometheus.GaugeOpts{Name: "dispatch_server_start_time_seconds", Help: "Unix timestamp when this server metrics registry started."})
	started.Set(float64(time.Now().UnixNano()) / float64(time.Second))
	registry.MustRegister(started, collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	registry.MustRegister(rpc, queue, stale)
	registry.MustRegister(extra...)
	return &Metrics{registry: registry, workerRPC: rpc, queueWait: queue, stale: stale}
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
