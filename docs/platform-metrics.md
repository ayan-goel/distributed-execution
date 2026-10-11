# Platform metrics

## Contract and implementation order

Specification §14.3 requires queue depth/wait, assignment and renewal latency,
attempt phases, reservations, worker health, expired leases, retries/reasons,
stale reports, transfer throughput, log gaps, and cleanup backlog. R04 also includes
the §18 request-limit and operator/token audit checks. These are separate from
user-provided research results in `metrics.json`.

The implemented first slice establishes an opt-in Prometheus endpoint and server runtime
metrics. Database gauges, RPC/HTTP latency histograms, lifecycle/transfer/log
measurements, and the limit/audit reconciliation follow as verified slices.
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
Creating a new
server creates an isolated registry, allowing restart/tests without global
registration collisions. Metrics never contain job, attempt, project, worker,
request, object/version, URL, or user-supplied label values.

Future latency measurements will use histograms with fixed buckets and operation/result labels drawn
from finite internal enums. Resource reservations remain distinct from actual
CPU/memory measurements; reserved capacity is not observed utilization. In-memory
request counters/histograms will reset on server restart, while database snapshots
will describe current durable state.

## Current endpoint

The registry exports `dispatch_server_start_time_seconds`, Go runtime metrics,
and process metrics available on the host OS. It does not yet query PostgreSQL or
measure job throughput, queue wait, worker utilization, or request latency.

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
the concurrency slot remains occupied until it finishes. Future database
collectors therefore need their own bounded query contexts. Unknown paths return
404, writes return 405, and responses disable caching and content sniffing.

Tests cover independent registries, portable runtime output, private-label
exclusion, scrape concurrency/timeout, loopback configuration, real listener
startup/shutdown, bind failure, and forced closure of active requests.

## Sources

- [Official Go instrumentation guide](https://prometheus.io/docs/guides/go-application/).
- [Handler and scrape limits](https://pkg.go.dev/github.com/prometheus/client_golang/prometheus/promhttp#HandlerOpts).
- [Exporter naming and labels](https://prometheus.io/docs/instrumenting/writing_exporters/).
