# Worker transfer metrics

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
integers above 2^53. Actual host CPU/memory monitoring remains open in R04.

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
the OS listen backlog and retain their own client deadlines. No per-request tasks
or storage/database calls are created. Unknown paths return 404, other methods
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
dataset download counters. These fixtures do not establish real Docker execution,
S3 performance, dedicated-Linux fault behavior, or the §22 benchmark targets.
