package telemetry

import (
	"context"
	"errors"

	"dispatch.local/dispatch/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

var (
	queueDesc    = prometheus.NewDesc("dispatch_queue_jobs", "Unfinished queued jobs, including disabled projects and future retry waits.", []string{"state"}, nil)
	attemptDesc  = prometheus.NewDesc("dispatch_attempts", "Recorded active attempts by phase; expired authority can remain until reaping.", []string{"state"}, nil)
	workerDesc   = prometheus.NewDesc("dispatch_workers", "Workers by recorded lifecycle state; READY alone does not establish heartbeat freshness.", []string{"state"}, nil)
	healthDesc   = prometheus.NewDesc("dispatch_worker_health_flags", "Workers with recorded health or maintenance flags; these are independent counts.", []string{"flag"}, nil)
	cpuDesc      = prometheus.NewDesc("dispatch_worker_cpu_millicores", "Advertised CPU capacity or occupied reservations, including quarantine; not observed CPU use.", []string{"kind"}, nil)
	memoryDesc   = prometheus.NewDesc("dispatch_worker_memory_bytes", "Advertised memory capacity or occupied reservations, including quarantine; not observed memory use.", []string{"kind"}, nil)
	scratchDesc  = prometheus.NewDesc("dispatch_worker_scratch_bytes", "Advertised scratch capacity or occupied reservations, including quarantine; not observed disk use.", []string{"kind"}, nil)
	slotsDesc    = prometheus.NewDesc("dispatch_worker_slots", "Advertised slots or occupied reservations, including quarantine.", []string{"kind"}, nil)
	expiredDesc  = prometheus.NewDesc("dispatch_expired_leases_pending", "Active attempts with expired leases awaiting fencing; excludes phase-only timeouts.", nil, nil)
	cleanupDesc  = prometheus.NewDesc("dispatch_attempt_cleanup_pending", "Attempts awaiting execution cleanup acknowledgement; excludes storage retention backlog.", nil, nil)
	snapshotDesc = prometheus.NewDesc("dispatch_platform_snapshot_timestamp_seconds", "Unix timestamp at the start of the successful database snapshot statement.", nil, nil)
)

type platformCollector struct {
	ctx  context.Context
	load func(context.Context) (store.PlatformSnapshot, error)
}

func NewPlatformCollector(ctx context.Context, pool *pgxpool.Pool) prometheus.Collector {
	return &platformCollector{ctx: ctx, load: func(ctx context.Context) (store.PlatformSnapshot, error) {
		return store.ReadPlatformSnapshot(ctx, pool)
	}}
}

func (c *platformCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{queueDesc, attemptDesc, workerDesc, healthDesc, cpuDesc, memoryDesc, scratchDesc, slotsDesc, expiredDesc, cleanupDesc, snapshotDesc, finishedDesc, retryDesc, expiredTotalDesc, lifecycleSinceDesc, storageCleanupDesc, inventoryDueDesc, metadataCleanupDesc, logGapDesc, logFinishedDesc} {
		ch <- d
	}
}

func (c *platformCollector) Collect(ch chan<- prometheus.Metric) {
	s, err := c.load(c.ctx)
	if err != nil {
		// INVARIANT: a failed snapshot fails the scrape, rather than advertising
		// stale/zero headroom. SQL errors may contain private connection information.
		ch <- prometheus.NewInvalidMetric(snapshotDesc, errors.New("platform state unavailable"))
		return
	}
	emit := func(d *prometheus.Desc, value float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, value, labels...)
	}
	// Fixed enums emit explicit zeros as states disappear and keep cardinality
	// independent of job/project/worker identity or user-supplied labels.
	for _, group := range []struct {
		d      *prometheus.Desc
		counts map[string]int64
		states []string
	}{
		{queueDesc, s.Queue, []string{"QUEUED", "RETRY_WAIT"}},
		{attemptDesc, s.Attempts, []string{"ASSIGNED", "STARTING", "RUNNING", "FINALIZING"}},
		{workerDesc, s.Workers, []string{"REGISTERING", "READY", "DRAINING", "SUSPECT", "OFFLINE", "QUARANTINED"}},
	} {
		for _, state := range group.states {
			emit(group.d, float64(group.counts[state]), state)
		}
	}
	for _, flag := range []struct {
		name  string
		count int64
	}{
		{"runtime_unhealthy", s.RuntimeUnhealthy}, {"reconciliation_pending", s.ReconciliationPending},
		{"disk_pressure", s.DiskPressure}, {"drain_requested", s.DrainRequested},
	} {
		emit(healthDesc, float64(flag.count), flag.name)
	}
	for _, resource := range []struct {
		d                  *prometheus.Desc
		capacity, reserved float64
	}{
		{cpuDesc, float64(s.Capacity.CPUMillis), float64(s.Reserved.CPUMillis)},
		{memoryDesc, float64(s.Capacity.MemoryMiB) * (1 << 20), float64(s.Reserved.MemoryMiB) * (1 << 20)},
		{scratchDesc, float64(s.Capacity.ScratchMiB) * (1 << 20), float64(s.Reserved.ScratchMiB) * (1 << 20)},
		{slotsDesc, float64(s.Capacity.Slots), float64(s.Reserved.Slots)},
	} {
		emit(resource.d, resource.capacity, "capacity")
		emit(resource.d, resource.reserved, "reserved")
	}
	emit(expiredDesc, float64(s.ExpiredLeases))
	emit(cleanupDesc, float64(s.CleanupPending))
	emit(snapshotDesc, float64(s.AsOf.UnixNano())/1e9)
	collectLifecycleMetrics(ch, s)
	collectCleanupMetrics(ch, s)
	collectLogMetrics(ch, s)
}
