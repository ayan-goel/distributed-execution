package telemetry

import (
	"dispatch.local/dispatch/internal/store"
	"github.com/prometheus/client_golang/prometheus"
)

var (
	logGapDesc      = prometheus.NewDesc("dispatch_log_gap_records", "Known missing log sequence positions in retained attempt evidence; excludes unknown tails and sealed metadata.", []string{"stream"}, nil)
	logFinishedDesc = prometheus.NewDesc("dispatch_log_finished_attempts", "Finished attempts in retained metadata by accepted final log summary; unreported means no completeness claim.", []string{"status"}, nil)
)

func collectLogMetrics(ch chan<- prometheus.Metric, s store.PlatformSnapshot) {
	// Retention removes evidence, so these are gauges rather than lifetime counters.
	// Fixed streams/statuses preserve privacy and emit zeros when evidence expires.
	for _, stream := range []string{"stdout", "stderr"} {
		ch <- prometheus.MustNewConstMetric(logGapDesc, prometheus.GaugeValue, s.Logs.GapRecords[stream], stream)
	}
	for _, status := range []string{"complete", "incomplete", "unreported"} {
		ch <- prometheus.MustNewConstMetric(logFinishedDesc, prometheus.GaugeValue, float64(s.Logs.Finished[status]), status)
	}
}
