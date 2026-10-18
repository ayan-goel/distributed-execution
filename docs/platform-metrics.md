# Platform metrics

## Contract and implementation order

Specification §14.3 requires queue depth/wait, assignment and renewal latency,
attempt phases, reservations, worker health, expired leases, retries/reasons,
stale reports, transfer throughput, log gaps, and cleanup backlog. R04 also includes
the §18 request-limit and operator/token audit checks. These are separate from
user-provided research results in `metrics.json`.

The endpoint exports runtime metrics and durable queue, attempt, reservation,
and recorded worker-health gauges, plus acquisition/renewal RPC latency and
per-attempt queue-wait histograms, stale worker rejection counters, and durable
attempt outcome/retry/lease-expiry totals, storage/metadata cleanup backlog, and
retained log-gap/completeness evidence.
Transfer payload counters use a separate optional [worker endpoint](worker-metrics.md)
because payloads go directly between workers and storage. That endpoint also
measures actual Linux host CPU/memory separately from reservations. The
[security guide](security.md) records verified request limits and transactional
audit coverage. R04's implementation/verification gate is complete; dedicated-host
fault coverage and measured performance targets remain in R05 and R08.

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

Latency histograms use fixed buckets and labels drawn from finite internal enums.
Resource reservations remain distinct from actual CPU/memory measurements;
reserved capacity is not observed utilization. In-memory histograms reset on
server restart, as do stale-rejection counters. Database snapshots describe
current durable state, including lifecycle totals that survive server restart.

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
| `dispatch_storage_cleanup_pending` | Five fixed classes of admitted deletion/abort targets awaiting confirmation |
| `dispatch_cleanup_inventory_due` | Three fixed classes of sealed storage keys due for initial or repeat inventory |
| `dispatch_metadata_compactions_pending` | Sealed standalone-job/whole-sweep scopes without a final compaction receipt |
| `dispatch_log_gap_records` | `stream=stdout/stderr`; known missing sequence positions in retained attempt evidence |
| `dispatch_log_finished_attempts` | `status=complete/incomplete/unreported`; finished attempts in unsealed metadata scopes |
| `dispatch_platform_snapshot_timestamp_seconds` | Database timestamp at the start of the successful snapshot statement |

Capacity includes all registered hosts, including offline/draining hosts; it is
inventory capacity, not schedulable headroom. A host shared by multiple projects
is counted once. Reserved totals include active and quarantined reservations and
exclude released reservations. A capacity reduction can leave reserved totals
above advertised capacity; metrics preserve that evidence without clamping.
Use the state/health gauges and worker inspection for context. Actual CPU/memory
use is measured on the worker endpoint; this server snapshot does not measure
observed utilization or job throughput.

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

## Acquisition and lease-renewal latency

`dispatch_worker_rpc_duration_seconds` exports classic histogram `_bucket`,
`_sum`, and `_count` series. `operation` is `acquire_work` or `renew_leases`;
`code` is a canonical gRPC status name. Unknown numeric codes become `Unknown`,
and other RPC methods do not create series. Request IDs, error messages, and
raw method paths are never labels. Series appear after their first observation.

Timing starts when the server interceptor receives a decoded RPC and ends when
authentication and the service handler return. It includes capacity checks,
certificate identity lookup, validation, database work, and assignment input
grant signing. It excludes the TLS handshake, request decoding, response encoding,
network transit, and subsequent worker image/input staging. Transport failures
that never reach the interceptor are outside this measurement.

Each call counts once, including retries/replays and empty queue responses.
A renewal batch is one call regardless of its number of attempts. `code=OK`
means the RPC returned successfully; its application decision may still be
no work, fenced, stop requested, or already terminal. These counts are not new
assignments, accepted renewals, or stale-report rejection counters. Separate
lifecycle/outcome instrumentation remains pending.

Bucket boundaries in seconds are `0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025,
0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10`, plus `+Inf`. They resolve millisecond-scale
calls and cover the five-second worker RPC budget and overruns. Observation uses
Go's monotonic elapsed time; every completed call is retained in the distribution.
The bucket layout is fixed across server instances so their histograms aggregate.

For the approximate p95 of successful calls by operation over five minutes:

```promql
histogram_quantile(0.95,
  sum by (le, operation) (
    rate(dispatch_worker_rpc_duration_seconds_bucket{code="OK"}[5m])
  )
)
```

Check `_count` for sample volume. Quantiles interpolate within buckets, so sparse
traffic and coarse buckets limit precision; this is not an exact per-call trace.
See the [Prometheus histogram guidance](https://prometheus.io/docs/practices/histograms/).
Histograms are held only when `--metrics-listen` is enabled and reset on server
restart; durable platform gauges still reconstruct state from PostgreSQL.

Tests cover bucket/count/sum values, fixed labels, concurrent observation, isolated
registries, real mTLS acquisition/renewal/replay/fencing/revocation, a deadline
while a renewal waits on an attempt lock, and command-level scrape/restart wiring.
The blocked renewal leaves its lease and durable request history unchanged.

## Queue wait per assigned attempt

`dispatch_queue_wait_seconds{kind="initial"|"retry"}` exports classic histogram
series. `initial` covers generation one; `retry` covers later automatic attempts.
A manual retry creates a fresh job and therefore starts with `initial` again.
Both kinds emit zero counts before their first assignment.

Wait starts at the job's current `next_eligible_at` and ends at the fresh database
assignment clock sampled after ownership and accounting locks. This includes
polling and waits for project enablement, quota, placement, or worker capacity
after eligibility. It excludes previous execution and automatic retry backoff.
It does not measure transaction commit time, RPC response delivery, image staging,
or execution. Database wall-clock changes can affect the apparent wait; negative
values are clamped to zero. SQL epoch arithmetic preserves finite waits longer
than Go's duration range.

Only a new assignment whose commit returns successfully is observed. No-work
polls, acquisition replays, inventory recovery, fenced results, and rolled-back
transactions add no observations. Recording occurs before input-grant signing,
so a failed signing reply still records the committed assignment and its replay
does not add another sample. Histograms describe assigned attempts; jobs still
waiting are represented by queue-depth gauges instead.

These are best-effort in-memory operational measurements. A process crash or an
uncertain commit reply before the callback can lose a sample. Restart resets
the distribution; recovery/replays do not reconstruct historical observations.
Job and attempt history in PostgreSQL remains authoritative.

Bucket boundaries in seconds are `0.001, 0.01, 0.1, 0.5, 1, 5, 10, 30, 60, 300,
600, 1800, 3600, 21600, 86400`, plus `+Inf`. They cover immediate assignments,
ten-minute priority aging, and longer research queues without unbounded series.
Waits longer than a day remain in the sum/count and `+Inf` bucket. Negative,
NaN, and infinite observations are rejected by the collector. The only label
comes from attempt generation; job, project, and worker identities are excluded.

For approximate p95 queue wait by attempt kind over fifteen minutes:

```promql
histogram_quantile(0.95,
  sum by (le, kind) (rate(dispatch_queue_wait_seconds_bucket[15m]))
)
```

Check counts and queue depth alongside this estimate. Bucket interpolation and
low sample volume limit precision, and the distribution includes only assigned
attempts. Tests cover concurrent same-request acquisition, rollback, empty polls,
backoff exclusion, automatic retry, very old finite eligibility, signing failure,
replay/inventory recovery, real mTLS traffic, and command-level scrape/restart.

## Stale worker rejections

`dispatch_worker_stale_rejections_total{operation,reason}` counts explicit
stale-authority and out-of-order heartbeat rejections at the worker RPC boundary.
The result observer runs after the existing authentication/service handler and
reads both typed responses and stable protocol errors. A gRPC `OK` response can
still reject authority. Observation does not alter execution state or replies.

| Reason | Counted evidence |
| --- | --- |
| `attempt_fenced` | Typed `FENCED` acquisition, phase, log registration, completion, or renewal result; `UPLOAD_FENCED` error for upload creation, part grants, or finalization |
| `session_fenced` | `FailedPrecondition` with the exact `SESSION_FENCED` protocol reason; one per rejected RPC |
| `stale_heartbeat` | `Aborted` with `STALE_HEARTBEAT` from a heartbeat older than the latest accepted report sequence |

`operation` is one of `register_worker`, `heartbeat`, `acquire_work`,
`list_assignments`, `report_phase`, `renew_leases`, `create_upload`,
`grant_upload_part`, `finalize_upload`, `register_log_segment`, or
`complete_attempt`. Only fixed method/error/decision combinations create series.
Unknown paths, arbitrary error messages, IDs, and signed URLs never become labels.
Series appear after their first rejection.

For a renewal batch, `attempt_fenced` counts each fenced member, including mixed
batches with accepted members. A session error rejects the whole batch and adds
one `session_fenced` observation. Do not interpret the sum as a count of rejected
RPC calls or unique jobs. Repeated stale requests/replays count each rejection.
Accepted and `ALREADY_TERMINAL` replays, `STOP_REQUESTED`, heartbeat stop commands,
same-sequence request conflicts, invalid requests, authentication failures,
storage failures, and RPC deadlines do not increase these counters. They have
different meanings and cannot be classified as stale authority merely from an
unsuccessful gRPC status.

For the observed rejection rate by operation/reason over five minutes:

```promql
sum by (operation, reason) (rate(dispatch_worker_stale_rejections_total[5m]))
```

These counters are collected only when metrics are enabled, reset at server
restart, and do not reconstruct past rejections. They describe server-observed
outcomes, including replies that a client may not receive. A crash before
observation can lose a sample. Tests cover fixed labels, mixed renewal results,
nil/mismatched responses, benign outcomes, wrong error codes, concurrent updates,
isolated registries, real expired authority and session takeover, credential
revocation exclusion, actual stale heartbeat traffic, and listener restart.

## Durable lifecycle counters

Migration `0035` adds a fixed-size counter table. Completion, lease/phase reaping,
and session recovery update totals in the same transaction as attempt outcomes,
retry decisions, reservations, and events. Rolled-back transitions leave
counts unchanged. If a commit acknowledgement is lost, totals follow the actual
database outcome. Concurrent completion replays and repeated reaper/recovery
runs cannot count the same committed transition again. These counters are
maintained even when the metrics listener is disabled.

| Metric | Meaning |
| --- | --- |
| `dispatch_attempts_finished_total{reason}` | Committed attempt outcomes; `NONE` means success, otherwise the recorded failure/cancellation reason |
| `dispatch_retries_scheduled_total{reason}` | Automatic retry decisions entering `RETRY_WAIT`, including backoff and retries never subsequently assigned |
| `dispatch_expired_leases_total{reason}` | Fencing transitions whose lease was expired at the database fencing-decision clock, classified by final outcome reason |
| `dispatch_lifecycle_counters_start_time_seconds` | Installation time of counter storage; earlier history is not backfilled |

Finished-attempt reasons are `NONE`, `WORKER_LOST`, `RUNTIME_UNAVAILABLE`,
`TRANSFER_FAILED`, `APPLICATION_EXIT`, `OOM`, `STARTUP_TIMEOUT`,
`EXECUTION_TIMEOUT`, `OUTPUT_INVALID`, `USER_CANCELLED`, and
`FINALIZATION_TIMEOUT`. Retry reasons are the three supported automatic retry
classes: `WORKER_LOST`, `RUNTIME_UNAVAILABLE`, and `TRANSFER_FAILED`. Lease-expiry
reasons are `WORKER_LOST`, `USER_CANCELLED`, and the three timeout classes.
The schema permits at most nineteen counter rows, and the collector emits all
nineteen series, including zeros. User-provided identifiers and reasons cannot
expand this set.

A phase timeout can terminalize an attempt while its lease is still live; that
increments the finished count and leaves lease-expiry totals unchanged. If both
deadlines have passed, the lease-expiry counter increments even when the earlier
phase deadline determines the timeout reason. An approved takeover of a live
session can record `WORKER_LOST` and schedule retry without being lease expiry.
`dispatch_expired_leases_pending` separately counts expired active authority not
yet reaped; a pending count is not a completed fencing transition.

Retry totals count scheduling decisions, so later cancellation does not subtract
them. Manual job/sweep retries create fresh jobs and do not increment automatic
retry totals. Queue-only cancellation creates no attempt outcome. Accepted
completion replays, stale reports, phase/renewal updates, and cleanup
acknowledgements create no additional lifecycle observations.

The scrape reads these bounded rows within the same read-only statement and
deadline as the durable gauges. It does not scan historical events or take
scheduler row locks. Counter writes precede completion's final authority clock;
waiting on a counter lock cannot let an expired completion publish. Metadata
expiry and compaction preserve totals even after job events are reclaimed.

Server restart and monitoring disable/enable preserve totals and the installation
timestamp. Installing this migration starts counters at zero without inventing
counts from incomplete historical evidence. Downgrade drops only operational
counter storage; execution/results/cleanup authority are unchanged. Re-upgrade
starts a new zero-count epoch. A database restore can also move totals backwards;
interpret changes alongside the counter installation timestamp and recovery
history. PostgreSQL lifecycle records remain the source of execution authority.

For the automatic retry scheduling rate by reason over five minutes:

```promql
sum by (reason) (rate(dispatch_retries_scheduled_total[5m]))
```

Tests cover concurrent completion and reaper calls, replay, success, retryable
and permanent failures, retry exhaustion, cancellation, phase/lease ordering,
live takeover, event rollback, expiry while blocked on reference/counter locks,
metadata compaction, bounded storage/labels, snapshot isolation, populated schema
upgrade/downgrade, monitoring disabled at startup, and actual scrape/restart.

## Cleanup backlog

Cleanup gauges reconstruct committed progress from PostgreSQL, even when retention
is disabled or storage is unavailable. They use the same snapshot, deadlines,
failure handling, and private-label boundary as other durable gauges. They add no
storage calls, lifecycle writes, migrations, or new deletion authority.

`dispatch_storage_cleanup_pending{kind}` has five classes:

| Kind | Counted unit |
| --- | --- |
| `artifact_versions` | Artifact tombstones without confirmed exact-version deletion |
| `dataset_versions` | Explicitly removed dataset tombstones without confirmed deletion |
| `multipart_aborts` | Discovered backend upload identities without confirmed abort |
| `artifact_orphan_versions` | Discovered extra artifact versions without confirmed deletion |
| `dataset_orphan_versions` | Discovered extra dataset versions without confirmed deletion |

Artifact and removed-dataset counts include their two-minute grant grace. These
are pending obligations, not immediately executable targets. Failed or uncertain
storage/database acknowledgements remain pending; confirmed acknowledgements
remove them. Registered datasets and protected accepted versions do not acquire
orphan tombstones. Disabled projects remain included.

Discovery is separate: `dispatch_cleanup_inventory_due{kind}` counts sealed keys
with no scan record or a scan deadline at/before the snapshot clock. Kinds are
`multipart`, `artifact_orphans`, and `dataset_orphans`; the last excludes keys
still in post-seal grace. A failed scan remains due; a completed inventory defers
the next scan for one minute. A partial inventory remains due. Pending deletions
or aborts can exist while the next inventory is deferred.

These metrics do not estimate undiscovered uploads/versions, object bytes, or
objects that have not yet been admitted to retention. A bound multipart identity
enters the abort count when the executor seeds its durable abort record. A known
orphan version enters the version count when persisted as a candidate. Before
discovery, its sealed key can already be counted as inventory due. Periodic scans
can become due again after all known targets were acknowledged, and rediscovery
can reopen a multipart abort. Do not sum keys, versions, uploads, and metadata
scopes into an object count.

`dispatch_metadata_compactions_pending` counts sealed scopes without the final
compaction receipt. A whole sweep counts once, regardless of child count or
remaining payload batches. Partial compaction stays pending; live/unsealed jobs
are excluded. Logical compaction does not measure PostgreSQL disk reclamation.
All nine series emit explicit zeros and reconstruct state after server restart.

Tests cover grace, deletion/abort failure and retry, durable pending progress,
inventory discovery/rescan, protected versions, disabled projects, partial/final
metadata compaction, uncommitted acknowledgements, empty databases, fixed labels,
and blocked cleanup reads through the actual metrics listener.
The latest cleanup-metrics gate used isolated native PostgreSQL 17.9 instances;
Docker-dependent runtime/storage tests remain separate release gates. The normal
Docker database fixture is still pinned to PostgreSQL 17.11.

## Retained log evidence

`dispatch_log_gap_records{stream="stdout"|"stderr"}` counts missing sequence
positions, summing each inclusive gap's length. It does not count bytes, text
lines, gap ranges, or log objects. Before completion, verified registered log
segments supply the known gaps. An accepted completion's frozen gap summary
replaces its segment counts: completion validation requires coverage of every
registered gap, and the summary can also describe dropped tails or an entirely
dropped stream. Exact segment/completion replay does not add evidence twice.
Rejected completion claims do not change the snapshot.

`dispatch_log_finished_attempts{status}` supplies context for missing evidence:

| Status | Counted attempts |
| --- | --- |
| `complete` | Finished attempts with an accepted `logsComplete=true` summary |
| `incomplete` | Finished attempts with an accepted `logsComplete=false` summary, including unknown loss with no numbered gaps |
| `unreported` | Finished attempts without a final completeness claim, including worker loss or legacy summaries without that field |

These count attempts rather than jobs or accepted successes. Active attempts
contribute known gaps but do not enter finished counts. A job cancelled before
assignment creates no attempt. A lost worker's registered gaps remain visible;
the missing final summary is `unreported`, and the server does not invent a count
for bytes or records that never reached durable evidence. Zero known gaps alone
therefore does not prove complete logs.

Both metrics are gauges for retained evidence, not lifetime loss counters. They
include disabled projects and remain independent of artifact-object deletion.
Committed metadata-expiry seals remove the entire standalone job or sweep from
both metrics immediately, before any payload compaction. This avoids reporting
partially erased histories as complete or unreported. Counts can decrease;
`rate()` does not establish a log-loss rate. Use final manifests and retained
monitoring samples when diagnosing a particular run. Legacy summaries without
a gap array fall back to registered segment evidence.

All five series use fixed labels and explicit zeros. PostgreSQL sums gap lengths
as `numeric` before converting to Prometheus floating point, so totals across
attempts can exceed bigint without integer overflow. Integers above 2^53 may be
rounded in exported samples. The aggregate shares the existing snapshot and SQL
deadlines; it adds no storage calls, migration, or execution-authority writes.

Tests cover multiple segments/streams, inclusive ranges, final-only gaps,
completion rejection/replay, complete/incomplete summaries with no known gaps,
worker loss, large totals, object deletion, disabled projects, committed
whole-sweep expiry, partial/final compaction, fixed labels/zeros, and actual
listener failure/recovery when log reads are blocked. Native PostgreSQL 17.9
verifies these database/server paths; Docker runtime and dedicated-Linux fault
gates remain separate release requirements.

## Sources

- [Official Go instrumentation guide](https://prometheus.io/docs/guides/go-application/).
- [Handler and scrape limits](https://pkg.go.dev/github.com/prometheus/client_golang/prometheus/promhttp#HandlerOpts).
- [Exporter naming and labels](https://prometheus.io/docs/instrumenting/writing_exporters/).
