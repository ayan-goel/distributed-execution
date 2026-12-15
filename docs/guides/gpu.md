# GPU execution

Dispatch schedules whole NVIDIA GPUs. A job asks for a number of devices and
optional selectors; the scheduler reserves concrete device UUIDs on one worker
in the same transaction as CPU and memory, and the worker exposes only those
devices to the container.

## Job request

```yaml
resources:
  cpuMillis: 2000
  memoryMiB: 4096
  scratchMiB: 1024
  gpu:
    count: 1                       # 1–16 whole devices on one worker
    models: ["NVIDIA L4"]          # optional allow-list of nvidia-smi names
    minMemoryMiB: 16384            # optional per-device floor
    minComputeCapability: "8.0"    # optional, "major.minor"
```

Omit `gpu` for CPU jobs; their spec hashes are unchanged by GPU support. Every
selected device must satisfy every selector. Fractional GPUs, MIG slices and
multi-node jobs are not supported. `NVIDIA_*` and `CUDA_VISIBLE_DEVICES`
environment names are reserved for the worker. See
[examples/gpu/job.yaml](../../examples/gpu/job.yaml).

## Operator setup

GPU access is granted explicitly at two levels. Both default to zero.

```sh
# Project quota: total devices held by the project's active attempts.
bin/dispatch-server project gpu-quota --name research --gpus 8

# Worker ceiling: how many devices this host may report.
bin/dispatch-server worker create --name gpu-a --certificate worker.crt \
  --architecture amd64 --project research --gpus 4 ...
```

A worker that reports more devices than its ceiling, or devices without the
`gpu.nvidia` capability, fails registration. A GPU job in a project without
quota stays queued with the `PROJECT_QUOTA` blocker; one that no host can
satisfy reports `NO_RESOURCE_FIT`.

## Worker configuration

Install the NVIDIA driver and the
[NVIDIA Container Toolkit](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/install-guide.html),
then add a `gpus` block to the agent configuration
([example](../../examples/gpu/worker.json)):

```json
"gpus": {"discovery": "nvidia-smi", "nvidia_smi": "/usr/bin/nvidia-smi"}
```

| Field | Values |
| --- | --- |
| `discovery` | `nvidia-smi` runs `nvidia-smi --query-gpu=index,uuid,name,memory.total,compute_cap` once per start (20 s timeout); `static` uses `devices` |
| `nvidia_smi` | Absolute path to the tool (default `/usr/bin/nvidia-smi`) |
| `devices` | Static list: `uuid`, `index`, `model`, `memory_mib`, `compute_capability` (`"8.9"`) |
| `isolation` | `nvidia` (default) or `development-env` (see below) |

At startup the agent discovers devices, journals them with its registration,
and refuses to start if discovery fails or Docker has no `nvidia` runtime. A
host without a `gpus` block registers as CPU-only.

## Isolation

For each attempt the worker sets:

- Docker `DeviceRequests` with driver `nvidia` and exactly the reserved device
  UUIDs (never a count, which would mean "any devices").
- `NVIDIA_VISIBLE_DEVICES` and `CUDA_VISIBLE_DEVICES` to the same UUID list, and
  `DISPATCH_GPU_UUIDS` for the workload's own logging.
- `NVIDIA_VISIBLE_DEVICES=void` on CPU attempts, so a host whose default Docker
  runtime is `nvidia` cannot expose devices through an image's environment.

Container verification on adoption and recovery rejects any extra device,
driver, capability or count. Devices held by a lost or quarantined attempt stay
reserved until cleanup is proven, exactly like CPU capacity.

`development-env` sets the variables without `DeviceRequests`, so a machine
without GPUs can run the whole assignment path with static fake devices. The
strict production agent refuses it; only `run --dev-soft-scratch` accepts it.

## Inspecting capacity

`dispatch workers list` shows `gpus=` in the capacity, reserved and available
rows and one line per device with its UUID, model, memory, compute capability
and whether it is reserved. The JSON output adds `capacity.gpus` and
`gpuDevices`; both are omitted for CPU-only hosts.

## Hardware verification

Tested without GPU hardware:

- `nvidia-smi` output parsing, malformed and hung-tool handling (Rust unit tests).
- Registration bounds, operator ceilings, project quotas, selector matching,
  concurrent device reservation, replay and recovery of the same devices, and
  device release on completion (PostgreSQL integration tests).
- The Docker container contract: `DeviceRequests`, environment and verification
  (unit tests on the generated container body).
- A submitted GPU job through the real agent and Docker using `development-env`
  isolation with static devices (`TestWorkerDaemonRunsGPUJobOnReservedDevice`).

Not yet verified on real hardware:

- Docker accepting the generated `DeviceRequests` with the NVIDIA Container
  Toolkit, and the container seeing only the reserved devices.
- `nvidia-smi` field formats on current drivers beyond the captured sample.
- Docker's inspect output for `DeviceRequests` matching the adoption check.

To close these, run [examples/gpu/job.yaml](../../examples/gpu/job.yaml) twice on a
two-GPU worker with `--gpus 2` and confirm each output lists one different UUID.
