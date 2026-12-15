# Control-plane benchmarks

`make bench` runs `TestControlPlaneBenchmark` (build tags `integration bench`)
against a disposable PostgreSQL and writes `.local/bench/results.json`. It
measures the control plane alone: the image resolver returns a pinned digest and
no container runs, as [spec §22](../spec.md#22-benchmarks-and-success-metrics)
requires for admission benchmarks.

## Workload

1. **Submission**: authenticated HTTP `POST /v1/jobs` through the real API
   handler and Go client at a fixed offered rate of 20 requests/s for 30 s. Each
   request is issued on its own tick, so slow replies do not lower the load. One
   in ten requests asks for a GPU. Every key is new (no idempotent replays).
2. **Placement**: the queue is topped up to 1,000 jobs. Twenty READY workers
   (five with four fake GPUs each) poll `AcquireWork` concurrently for 40 rounds.
   Latency is one acquisition transaction, including the cluster lock, candidate
   ranking, quota checks and device reservation.
3. **Correctness check**: no GPU device may be reserved twice.

Percentiles are nearest-rank over every sample.

## Reference run (2026-12-15)

Host: 4 vCPU Intel Xeon Platinum 8559C VM, 7 GiB RAM, Linux amd64, Go 1.27.1,
Docker 29.1.3, PostgreSQL 17.11 in Docker **on the same host** (shared CPU),
cold PostgreSQL buffer cache at start.

| §22 measurement | Target | Result |
| --- | --- | --- |
| Submission API at 20 req/s | p95 < 250 ms | p50 4.9 ms, **p95 42 ms**, p99 83 ms, max 217 ms (599 requests, 0 errors) |
| Ready-job assignment, 20 idle workers | p95 < 2 s | p50 143 ms, **p95 432 ms**, p99 629 ms, max 1.05 s (800 assignments) |
| GPU assignment (subset of the above) | | p50 127 ms, p95 368 ms (20 assignments, all 20 devices) |
| Control-plane scale | 1,000 queued, 20 workers, no correctness failures | 1,000 queued, 20 workers, 800 assigned at 61.7/s, 0 errors, 0 double-booked devices |

Assignment latency is dominated by the cluster-wide acquisition lock: twenty
pollers arriving together queue behind each other, so p95 roughly equals the
time for half the batch to commit. This matches the design choice to serialize
reservation changes in PostgreSQL rather than add a broker.

## Not measured here

These §22 rows need real workers, Docker and storage, and are recorded in other
verification documents or remain open:

- Warm startup, live log visibility and worker idle RSS: not yet benchmarked as
  distributions. Individual runs are in [practical evaluation](practical-evaluation.md).
- Loss detection and replacement admission: verified as fault gates in
  [independent workers](independent-workers.md), not as latency distributions.
- The 27-job demonstration with a killed worker: verified in
  [independent workers](independent-workers.md).
- GPU workloads on real hardware: see [GPU execution](../guides/gpu.md#hardware-verification).
