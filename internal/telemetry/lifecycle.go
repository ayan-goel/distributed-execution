package telemetry

import (
	"dispatch.local/dispatch/internal/store"
	"github.com/prometheus/client_golang/prometheus"
)

var (
	finishedDesc       = prometheus.NewDesc("dispatch_attempts_finished_total", "Committed attempt outcomes since lifecycle instrumentation; NONE means success.", []string{"reason"}, nil)
	retryDesc          = prometheus.NewDesc("dispatch_retries_scheduled_total", "Committed automatic retry decisions by failure reason, including retries not yet assigned.", []string{"reason"}, nil)
	expiredTotalDesc   = prometheus.NewDesc("dispatch_expired_leases_total", "Committed fencing transitions whose lease had expired, classified by final outcome reason.", []string{"reason"}, nil)
	lifecycleSinceDesc = prometheus.NewDesc("dispatch_lifecycle_counters_start_time_seconds", "Unix timestamp when lifecycle counter storage was installed; prior history is not backfilled.", nil, nil)
)

func collectLifecycleMetrics(ch chan<- prometheus.Metric, s store.PlatformSnapshot) {
	// Fixed reason sets bound cardinality even if an unexpected database key
	// reaches collection. Missing keys are zeros, not newly observed transitions.
	for _, group := range []struct {
		desc    *prometheus.Desc
		counts  map[string]int64
		reasons []string
	}{
		{finishedDesc, s.Finished, []string{"NONE", "WORKER_LOST", "RUNTIME_UNAVAILABLE", "TRANSFER_FAILED", "APPLICATION_EXIT", "OOM", "STARTUP_TIMEOUT", "EXECUTION_TIMEOUT", "OUTPUT_INVALID", "USER_CANCELLED", "FINALIZATION_TIMEOUT"}},
		{retryDesc, s.Retries, []string{"WORKER_LOST", "RUNTIME_UNAVAILABLE", "TRANSFER_FAILED"}},
		{expiredTotalDesc, s.LeaseExpirations, []string{"WORKER_LOST", "USER_CANCELLED", "STARTUP_TIMEOUT", "EXECUTION_TIMEOUT", "FINALIZATION_TIMEOUT"}},
	} {
		for _, reason := range group.reasons {
			ch <- prometheus.MustNewConstMetric(group.desc, prometheus.CounterValue, float64(group.counts[reason]), reason)
		}
	}
	ch <- prometheus.MustNewConstMetric(lifecycleSinceDesc, prometheus.GaugeValue, float64(s.LifecycleSince.UnixNano())/1e9)
}
