# Worker metrics

Workers transfer payloads directly to storage, so their throughput is observed
on each worker rather than inferred from accepted artifact sizes. Add the optional
setting to the existing [worker configuration](worker-agent.md):

```json
"metrics_listen": "127.0.0.1:9091"
```

Omitting the setting or using `null` disables collection and the listener. Only
literal loopback socket addresses are accepted, including `[::1]:9091`.
The listener exposes plaintext `GET /metrics` without token authentication;
keep it private to trusted host operators. Use a host-local collector or SSH
tunnel for remote monitoring. Do not publish or proxy it to untrusted clients.
Prometheus can scrape this address separately from the
[server's metrics listener](platform-metrics.md).

## Observations

`dispatch_worker_transfer_payload_bytes_total{operation}` is a process-local
counter with three fixed operation labels:

| Operation | Counted boundary |
| --- | --- |
| `artifact_upload` | Single-part OUTPUT or LOG payload bytes yielded to the HTTP request body |
| `multipart_part` | Multipart part payload bytes yielded to the HTTP request body |
| `dataset_download` | Dataset response payload bytes read from HTTP, before digest, local-write, and publication checks |

All three series emit zeros before their first observation. Upload clones share
the same counters, as do the agent's output/log transfer clients and downloader.
Repeated transfer attempts count again, including failed calls whose payload was
already yielded/read. A missing version or ETag does not undo observed bytes.
Multipart pre-hashing, local cache reuse, journal-only recovery, grant/control RPCs,
and server-side object verification do not add worker transfer bytes. Empty bodies
add zero. Upload chunks withheld by local integrity checks do not count.

These are application payload observations, not NIC/TLS/header traffic, remote
receipt acknowledgements, unique artifacts, or accepted job results. HTTP buffering
can consume upload chunks before the peer receives them. A failed upload can still
commit remotely; counters never establish storage or execution authority.
Download bytes remain counted if their digest is wrong or disk publication fails.
HTTP error response bodies are not read and are excluded.

For observed payload bytes per second by operation:

```promql
sum by (operation) (rate(dispatch_worker_transfer_payload_bytes_total[5m]))
```

Check individual scrape targets when diagnosing one worker. Counters reset when
the worker process restarts; `dispatch_worker_start_time_seconds` identifies the
monitoring epoch. Unscraped observations are not recoverable from the journal.
Independent atomic counters avoid transfer/lease locks; a scrape is not a
transactional snapshot across operations. Integer accumulation saturates at
u64's maximum instead of wrapping. Prometheus floating-point samples can round
integers above 2^53. The synchronous Rust `render()` helper renders these process
counters only; the HTTP endpoint also collects the host measurements below.

## Linux host usage

The endpoint reads the worker's Linux kernel counters independently of scheduler
reservations. It includes other processes on the host and does not attribute
usage to jobs, containers, or the worker process. Run the supported worker on its
dedicated Linux host. A containerized collector sees its mounted procfs, which
can describe the enclosing VM rather than its cgroup limits. Native macOS
development workers report `dispatch_worker_host_metrics_supported 0` and omit
the host values; supported Linux scrapes report `1`.

| Metric | Meaning |
| --- | --- |
| `dispatch_worker_host_cpu_busy_seconds_total` | Aggregate user, nice, system, IRQ and softIRQ CPU seconds since kernel boot |
| `dispatch_worker_host_logical_cpus` | Online logical CPU count from `cpuN` records |
| `dispatch_worker_host_memory_bytes{kind="total"}` | Kernel `MemTotal` converted from KiB to bytes |
| `dispatch_worker_host_memory_bytes{kind="available"}` | Kernel `MemAvailable` estimate converted from KiB to bytes |
| `dispatch_worker_host_snapshot_timestamp_seconds` | Unix time after successful source reads; the two files are not read atomically |

For host CPU execution percentage and estimated unavailable memory percentage:

```promql
100 * rate(dispatch_worker_host_cpu_busy_seconds_total[5m])
  / dispatch_worker_host_logical_cpus
100 * (1 - dispatch_worker_host_memory_bytes{kind="available"}
  / ignoring(kind) dispatch_worker_host_memory_bytes{kind="total"})
```

Apply these per scrape target. Avoid double-counting one host through multiple
worker endpoints. The CPU counter uses the runtime `_SC_CLK_TCK` conversion,
excludes idle/iowait/steal, and does not add guest time again because it is already
included in user/nice. Kernel boot resets this counter; restarting the worker does
not. CPU hotplug changes the denominator, so interpret rates around topology
changes with care. Available memory includes estimated reclaimable memory;
`total - available` is not summed process RSS or a per-job measurement.

Host input is limited to fixed `/proc/stat` and `/proc/meminfo` paths, capped at
4 MiB and 64 KiB respectively. Invalid/truncated data, duplicate required fields,
overflow, missing sources, or available memory above total fail the entire scrape
with HTTP 500 and `worker metrics unavailable`. There are no partial samples,
cached values, source paths, or OS errors in the response. Subsequent successful
reads recover automatically. Unknown/unsupported requests do not read procfs.

One blocking task per registry handles source reads outside the async lease
executor, with a 500 ms scrape deadline. The permit remains held if a timeout or
cancellation leaves the read running, so later requests fail instead of queuing
more reads. The deadline cannot interrupt a blocked kernel read. Collection is
read-only and never changes worker readiness, leases, or reservation authority.
Units and field semantics follow the [Linux procfs documentation](https://www.kernel.org/doc/html/v6.13/filesystems/proc.html).

## Lifecycle and bounds

Binding happens before worker journal/runtime startup. A bind failure exits with
a generic error before registration or local execution state changes. The
`metrics_listening` event records the bound address; it is process monitoring,
not evidence that the worker is READY. Metrics remain available while startup
waits for Docker/control connectivity. Startup failure or cancellation drops the
listener and active connection; an accept failure fails the worker run.

The HTTP path uses one active connection with a two-second deadline covering
headers and response writing. Headers are limited to 32 entries and an 8 KiB
parser buffer. Connections close after one request; overlapping clients wait in
the OS listen backlog and retain their own client deadlines. The listener creates
no per-connection HTTP tasks and makes no storage/database calls. Valid Linux
scrapes use the bounded blocking collector described above. Unknown paths return
404, other methods
405 with `Allow: GET`, and `GET /metrics` with declared bodies 400. Responses disable
caching and content sniffing. Query strings, errors, credentials, capabilities,
object identities, and workload labels are never echoed or used as metric labels.

The endpoint follows the [official Hyper HTTP/1 server pattern](https://hyper.rs/guides/1/server/hello-world/).
Hyper 1.11.1, hyper-util 0.1.20, and http-body-util 0.1.5 were already locked
transitive dependencies; direct pins reuse those versions and their MIT licenses.
The exact local crate sources establish the header/buffer options. The outer
Tokio deadline covers the whole connection, so Hyper's separate header timer is
disabled. [Reqwest streaming bodies](https://docs.rs/reqwest/0.13.5/reqwest/struct.Body.html#method.wrap_stream)
define the upload observation boundary.

Tests cover loopback-only configuration/binding, bind conflicts, private fixed
series, slow headers, response routing, cancellation, real agent startup behind
a stalled disposable Docker socket, and real loopback single/multipart upload and
dataset download counters. Host checks cover parser units/invalid inputs, bounded
reads, timeouts/cancellation/recovery, native unsupported behavior, Linux HTTP
failure/recovery, exact kernel memory totals, and CPU counter movement during a
bounded real Linux load. These fixtures do not establish real Docker execution,
S3 performance, dedicated-Linux fault behavior, or the §22 benchmark targets.
