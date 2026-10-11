# Platform metrics

## Contract and implementation order

Specification §14.3 requires queue depth/wait, assignment and renewal latency,
attempt phases, reservations, worker health, expired leases, retries/reasons,
stale reports, transfer throughput, log gaps, and cleanup backlog. R04 also includes
the §18 request-limit and operator/token audit checks. These are separate from
user-provided research results in `metrics.json`.

The endpoint exports runtime metrics and durable queue, attempt, reservation,
and recorded worker-health gauges. RPC/HTTP latency histograms, lifecycle counters,
transfer/log measurements, storage cleanup backlog, actual host CPU/memory
monitoring, and the limit/audit reconciliation remain to be implemented.
R04 remains incomplete until every required measurement has evidence.

## Listener boundary

Adding `--metrics-listen 127.0.0.1:9090` to `dispatch-server serve` enables
`GET /metrics` on a separate plaintext listener. It is disabled by default and
accepts only literal loopback addresses, including IPv6. The endpoint has no
project-token authentication because it describes the whole control plane;
only trusted host operators should reach it. Remote monitoring should use a
host-local collector or an operator-managed SSH tunnel. Do not publish or proxy
this listener to untrusted users.

The metrics listener shares startup failure and shutdown with the HTTP/worker
listeners. A bind failure prevents all listeners from being advertised. Shutdown
uses their shared ten-second budget and force-closes remaining requests.
Each server creates an isolated registry, allowing restart/tests without global
registration collisions. Metrics never contain job, attempt, project, worker,
request, object/version, URL, or user-supplied label values.

Future latency measurements will use histograms with fixed buckets and
operation/result labels drawn from finite internal enums. Resource reservations
remain distinct from actual CPU/memory measurements; reserved capacity is not
observed utilization. In-memory
request counters/histograms will reset on server restart, while database snapshots
describe current durable state.

## Current endpoint

The registry exports `dispatch_server_start_time_seconds`, Go runtime metrics,
and process metrics available on the host OS, plus these PostgreSQL gauges:

| Metric | Meaning and bounded labels |
| --- | --- |
| `dispatch_queue_jobs` | `state=QUEUED/RETRY_WAIT`; includes disabled projects and retries whose backoff has not elapsed |
| `dispatch_attempts` | `state=ASSIGNED/STARTING/RUNNING/FINALIZING`; recorded active phases, including expired authority awaiting reaping |
| `dispatch_workers` | Six recorded worker lifecycle states; READY alone does not prove current heartbeat freshness |
| `dispatch_worker_health_flags` | Independent counts for `runtime_unhealthy`, `reconciliation_pending`, `disk_pressure`, and `drain_requested` |
| `dispatch_worker_cpu_millicores` | `kind=capacity/reserved`; one millicore is one job CPU milli |
| `dispatch_worker_memory_bytes`, `dispatch_worker_scratch_bytes` | Advertised capacity or occupied reservations, converted from MiB to bytes |
| `dispatch_worker_slots` | Advertised slots or occupied reservation count |
| `dispatch_expired_leases_pending` | Active attempts with expired leases awaiting fencing; excludes phase-only timeout and already reaped attempts |
| `dispatch_attempt_cleanup_pending` | Attempts awaiting execution cleanup acknowledgement; storage retention cleanup is separate |
| `dispatch_platform_snapshot_timestamp_seconds` | Database timestamp at the start of the successful snapshot statement |

Capacity includes all registered hosts, including offline/draining hosts; it is
inventory capacity, not schedulable headroom. A host shared by multiple projects
is counted once. Reserved totals include active and quarantined reservations and
exclude released reservations. A capacity reduction can leave reserved totals
above advertised capacity; metrics preserve that evidence without clamping.
Use the state/health gauges and worker inspection for context. Actual CPU/memory
use, queue-wait latency, and job throughput are not yet measured here.

One read-only aggregate statement supplies a consistent snapshot without locking
scheduler rows. Pool acquisition and transaction work share a 1.5-second context
deadline; PostgreSQL also enforces a 1.25-second statement timeout. A failed read
fails the whole scrape with HTTP 500 and a generic error. It never publishes
partial zeros or reuses a stale snapshot. Fixed state series emit zeros after
transitions, so old phases disappear from counts without retaining old samples.

After enabling the flag on an otherwise configured server:

```sh
curl --fail http://127.0.0.1:9090/metrics
```

A Prometheus instance running on the same host can use:

```yaml
scrape_configs:
  - job_name: dispatch
    static_configs:
      - targets: ['127.0.0.1:9090']
```

Only one scrape may collect at a time; overlapping scrapes receive HTTP 503.
Collection has a two-second response timeout and the listener a five-second
write timeout. A response timeout does not cancel the underlying collector;
the concurrency slot remains occupied until it finishes. The database collector
has its own deadlines described above. Unknown paths return
404, writes return 405, and responses disable caching and content sniffing.

Tests cover independent registries, portable runtime output, private-label
exclusion, scrape concurrency/timeout, loopback configuration, real listener
startup/shutdown, bind failure, and forced closure of active requests. Database
tests cover empty clusters, phase transitions, cancelled jobs, retries, disabled
projects, quarantine/release, reduced capacity, shared hosts, health flags,
uncommitted changes, row-lock independence, SQL timeout, and exhausted pools.
The real listener is tested through a blocked database scrape and recovery.

## Sources

- [Official Go instrumentation guide](https://prometheus.io/docs/guides/go-application/).
- [Handler and scrape limits](https://pkg.go.dev/github.com/prometheus/client_golang/prometheus/promhttp#HandlerOpts).
- [Exporter naming and labels](https://prometheus.io/docs/instrumenting/writing_exporters/).
