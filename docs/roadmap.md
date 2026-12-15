# Roadmap: v0.1 completion and GPU execution

This branch closes the remaining v0.1 release gaps and adds integer GPU
execution (the first v0.2 item in the [specification](spec.md#2-scope-and-release-plan)).
Each chunk lands with its own tests before the next one starts.

| # | Chunk | Done when |
| --- | --- | --- |
| 0 | **CI green and fast** | Root causes of the failing `verify` workflow fixed (host-architecture fixtures, CPU-count-dependent pool size, port-reuse-dependent listener test); integration suite sharded across parallel CI jobs |
| 1 | **GPU job contract** | `resources.gpu` (`count`, `models`, `minMemoryMiB`, `minComputeCapability`) in the Go spec, JSON Schema and CLI validation; CPU job hashes unchanged |
| 2 | **GPU inventory and authorization** | Workers report devices at registration; operators authorize a per-worker GPU ceiling and a per-project GPU quota; registration rejects unauthorized or malformed inventories |
| 3 | **GPU scheduling** | Acquisition filters on free matching devices and project quota, reserves concrete device UUIDs in the assignment transaction, replays the same devices, frees them with the reservation; blockers, worker listing and metrics show GPU capacity |
| 4 | **Worker GPU runtime** | Rust discovery behind a trait (`nvidia-smi` query, static list, none), Docker `DeviceRequests` for exactly the assigned UUIDs, `NVIDIA_VISIBLE_DEVICES`/`CUDA_VISIBLE_DEVICES` isolation, startup check for the NVIDIA runtime, CPU-only fallback |
| 5 | **GPU end to end** | A submitted GPU job runs through server, real worker agent and Docker using a development fake-device mode; example job and operator docs |
| 6 | **Release tooling** | `make dist` (linux amd64/arm64 archives + checksums), tag-triggered release workflow, `make bench` with recorded conditions, backup/restore scripts with a restore check, `make demo` |
| 7 | **Cleanup** | Dead code and stray files removed, docs grouped under `docs/`, short README |

## Known limits

- No GPU hardware is available to this branch's test hosts. Discovery parsing,
  scheduling, isolation flags and the container contract are tested with fakes;
  a real NVIDIA host check is listed in [GPU execution](guides/gpu.md#hardware-verification).
- Fractional GPUs, MIG partitions and multi-node training remain out of scope.
- The second-user tutorial run (R10) needs a person other than the author.
