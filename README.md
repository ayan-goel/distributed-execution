# Dispatch

Dispatch runs containerized batch jobs across a pool of Linux machines, CPU or
GPU. Submit a job or a parameter sweep once; Dispatch queues it, places it on a
worker with room, retries it if a machine dies, and keeps the logs and verified
outputs tied to the exact job configuration.

It is built for research workloads: experiment sweeps, simulations, data
preprocessing and backtests, without SSH sessions, hand-picked machines or retry
scripts.

```mermaid
flowchart LR
    cli["dispatch CLI<br/>HTTP API"] -->|submit, inspect, download| server
    subgraph control["Control plane"]
        server["dispatch-server<br/>(Go)"] --> pg[("PostgreSQL<br/>queue, leases, history")]
        server --> s3[("S3 bucket<br/>versioned outputs, logs, datasets")]
    end
    server <-->|"gRPC + mTLS<br/>register, acquire, renew, complete"| w1["dispatch-worker<br/>(Rust)"]
    server <--> w2["dispatch-worker<br/>(Rust)"]
    w1 --> d1["Docker<br/>CPU jobs"]
    w2 --> d2["Docker + NVIDIA toolkit<br/>GPU jobs"]
    w1 & w2 -->|signed uploads| s3
```

## Features

- **Jobs and sweeps**: YAML/JSON specs with a published [JSON Schema](schema/job.schema.json);
  sweeps expand to up to 1,000 jobs with concurrency limits, fail-fast and CSV/JSON
  result export.
- **Durable scheduling**: every assignment, lease and completion is a PostgreSQL
  transaction. Lost workers are fenced and their jobs retried; stale results are rejected.
- **GPU execution**: whole NVIDIA devices with model, memory and compute-capability
  selectors, per-project GPU quotas, and per-attempt device isolation. See [GPU execution](docs/guides/gpu.md).
- **Resource enforcement**: CPU, memory, PID limits and ext4 project quotas for scratch;
  read-only root, no network, no capabilities.
- **Data and results**: immutable datasets, multipart outputs up to 8 GiB, exact-version
  downloads, live logs and retention policies.
- **Operations**: Prometheus metrics, audited operator commands, worker drain,
  release archives, and backup/restore scripts.

## Quickstart

Requires Linux or macOS with Docker, Go 1.27.1, Rust 1.88.0 and protoc 34.1.

```sh
make demo
```

This starts PostgreSQL and versioned S3 storage in Docker, the control plane, and
one development worker, then runs [examples/cpu/job.yaml](examples/cpu/job.yaml)
through submission, logs and a verified download (about 15 seconds once images
are cached). To drive it yourself:

```sh
bin/dispatch validate examples/cpu/job.yaml
bin/dispatch submit examples/cpu/job.yaml --idempotency-key first-run
bin/dispatch wait JOB_ID && bin/dispatch artifacts download JOB_ID result --output result.json
```

See [running Dispatch](docs/guides/running.md) for the full CLI and
[deployment](docs/guides/deployment.md) for production setup.

## Architecture

| Component | Language | Role |
| --- | --- | --- |
| `dispatch` | Go | CLI: validate, submit, wait, logs, downloads, sweeps, workers |
| `dispatch-server` | Go | HTTP API, worker gRPC service, scheduler, lease reaper, retention |
| `dispatch-worker` | Rust | Registers a host, pulls work, runs Docker, uploads outputs, journals every step |
| PostgreSQL | | Source of truth for jobs, attempts, reservations and leases |
| S3-compatible storage | | Datasets, outputs and logs, referenced by exact object version |

Workers pull work; the server never pushes. An assignment reserves CPU, memory,
scratch and specific GPU devices in one transaction and grants a time-bounded
lease. The worker renews it while the container runs and stops the container if
it cannot. More in the [specification](docs/spec.md) and [design notes](docs/README.md#design-notes).

Repository layout: `cmd/` binaries, `internal/` Go packages, `rust/` worker and
protocol crates, `proto/` the worker wire contract, `migrations/` schema,
`schema/` published JSON Schemas, `examples/` runnable jobs, `scripts/` test and
release tooling, `docs/` [documentation](docs/README.md).

## Tests

```sh
make test lint smoke      # unit tests, Go/Rust lint, binary smoke checks (~1 min)
make integration          # Docker-backed integration suites, serial (~14 min on 32 vCPUs)
make integration-parallel # the same, sharded with isolated fixtures (~5 min)
make generate-check       # generated Go/Rust protocol bindings are current
make bench                # control-plane benchmark, see docs/verification/benchmarks.md
```

CI runs the integration suites as parallel shards; see
[.github/workflows/ci.yml](.github/workflows/ci.yml).

## License

Copyright 2026 Ayan Goel. Licensed under [Apache 2.0](LICENSE). The digits example
exports its dataset attribution and CC BY 4.0 notice in `source.json`.
