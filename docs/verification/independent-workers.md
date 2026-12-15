# Independent Linux worker gates

The release recovery and fencing gates run the actual Rust agent in two Debian
ARM64 VMs. Each VM has its own kernel, writable disk, Docker daemon, enrolled
worker identity, and ext4 quota filesystem. The host test runs the Go API/gRPC
handlers with real PostgreSQL and versioned SeaweedFS. Both VMs share the same
physical macOS host; this is independent VM evidence, not physical host-loss testing.

## Setup

Start the default quota VM, then the named second VM in separate foreground
sessions, as documented in [project-quotas.md](../guides/project-quotas.md). The wrapper
expects loopback SSH ports 22231 and 22232 and fixture keys/verified known-hosts
files under `.local/quota-vm/` and `.local/sweep-worker-2-vm/`.
Initialize the default VM first so both reuse the verified read-only base image.

Inside **each disposable VM**, install `docker.io`, `docker-cli`, and `uidmap`.
Configure the dedicated daemon with `{"userns-remap":"default"}`, restart it,
and pull the pinned Debian image used by the gate:

```sh
sudo docker pull debian@sha256:7c7b2c966bc9ee8cedfeef67e0e279108992c77681fa595db4a9d65c06ccc587
```

Build `dispatch-worker` for Linux ARM64 using the pinned Rust toolchain and Linux
protoc, as in [project-quotas.md](../guides/project-quotas.md). With both VMs live, run from the
checkout root:

```sh
sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The wrapper stages the worker and fixture helper into both VMs and starts isolated
host database/object-store services. It does not reconfigure Docker Desktop or
reuse existing databases/buckets. The Go test provisions temporary certificates;
SSH transfers them into root-only fixture directories. Reverse loopback tunnels
carry mTLS control and preserve the signed object URLs' original loopback origin.
No Docker TCP API is exposed. Each test formats only its new 256 MiB file-backed
loop device; cleanup targets its enrolled worker's containers and retains storage
if inventory, removal, or unmount fails.

## What the gates prove

`TestIndependentLinuxWorkersRecover27ChildSweep` submits a 3 × 3 × 3 matrix through
the CLI. Both workers must complete children before the test selects a fresh
RUNNING attempt and kills its agent. Docker inspection proves its container
survived the process kill. The production reaper waits for the issued lease to
expire naturally; no test shortens the database lease. The replacement runs on
the surviving VM with the next generation.

The gate verifies 27 accepted children, 28 attempts, one LOST record, no fail-fast
cancellation, strict capability claims from both successful workers, a concurrency
peak of two, released replacement capacity, and quarantined old capacity. CLI
export preserves all matrix parameters and metrics, and verified artifact download
returns the replacement's source bytes.

`TestIndependentLinuxWorkersRejectDelayedResult` separately holds a real successful
completion before acceptance. Its attempt-owned outputs already exist as verified
immutable versions. After killing that agent and allowing natural expiry and a
replacement, the gate replays the original completion with the original enrolled
certificate/session/generation. It must receive `ALREADY_TERMINAL/LOST`, with no
accepted manifest. The accepted manifest and history stay unchanged, and a verified
download contains the replacement's distinct attempt ID. The rejected old object's
diagnostic version remains intact.

The reviewed local run passed with race detection: recovery took 267.46 seconds
and delayed-result fencing took 33.55 seconds. Recovery recorded loss 1.144223
seconds after lease expiry. Evidence is under ignored
`.local/verification/sweep-vm-final.log`. These durations include deliberate
fixture sleeps and are not startup or throughput benchmarks.

These are execution acceptance fixtures with synthetic metrics, not a completed
research evaluation; the [CPU ML evaluation](practical-evaluation.md) provides that
separate evidence. Other fault cases, benchmarks, AMD64, deployment/restore checks
and the second-user tutorial remain separate release requirements.

## Strict worker restart and reconciliation

`TestIndependentLinuxWorkerRestartCleansBeforeReadiness` submits a long-running
job, kills only its actual agent, and confirms Docker keeps the container running.
It restarts that worker with the same private configuration, journal, certificates
and ext4 quota filesystem. The replacement requests a different session while the
old lease is still live; an explicit operator takeover approves that exact pair.

A read-only probe intercepts the replacement's first reconciliation-complete
heartbeat before production handling, verifying empty owned-container inventory
and an absent old quota workspace. Afterward the worker reaches READY with the
next session generation, the old session is fenced, its attempt is LOST, and its
reservation released. With one allowed attempt, this test's job ends FAILED;
there is no completion or accepted canonical result. This tests restart cleanup,
separately from the two-worker retry/fencing demonstrations above.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxWorkerRestartCleansBeforeReadiness$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The race-enabled gate passed on 2026-10-18 in 3.13 seconds. Evidence:
`.local/verification/linux-vm-restart.log`. Dependency outages and server process
restart remain distinct open faults. The [strict control-only partition](../design/worker-leases.md#dedicated-strict-linux-control-partition)
and [execution-timeout gate](../design/phase-timeouts.md#strict-linux-execution-timeout) now
also verify physical cleanup before readiness using the same journal/filesystem.

## Old worker returns after reassignment

`TestIndependentLinuxWorkerReturnsAfterReassignment` keeps the first generation
of one submitted job sleeping for 120 seconds. Killing only its agent leaves
that real container running. The production reaper waits for the original lease
to expire; generation two then succeeds on the other independent strict worker.
The frozen command emits its attempt ID, making the accepted source bytes explicit.

The old reservation stays quarantined and its orphan is still running after the
replacement succeeds. Relaunching the old worker reuses its original journal and
quota filesystem. A worker-scoped probe verifies physical container/workspace
removal before its replacement session's readiness claim. After READY and released
capacity, the accepted manifest is unchanged byte for byte; another CLI download
preserves the replacement attempt, artifact ID, exact object version, hash, length
and source bytes. History retains exactly two attempts and one completion.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxWorkerReturnsAfterReassignment$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The named race-enabled case passed on 2026-10-18 in 36.52 seconds, including
natural expiry and old-worker return. Evidence:
`.local/verification/linux-vm-old-worker-return-green.log` (the named case passes;
that combined run also contains the partition precondition failure, subsequently
fixed and verified in `linux-vm-partition-established-running.log`). No issued
lease is shortened. The separate delayed-completion gate above covers replaying
an old sealed result, which this running-orphan scenario does not manufacture.

## Repeated live cancellation and capacity reuse

`TestIndependentLinuxWorkerCancelsAndReusesCleanCapacity` submits a sleeping job
through the CLI and confirms its real strict Linux container is RUNNING. Two live
cancellation requests and three later terminal repeats preserve one CANCELLED/
USER_CANCELLED attempt, one completion acknowledgement, one stop event and one
audit record. No canonical result or retry is created. The fixture verifies strict
quota capability, reservation release and physical container/workspace removal,
then submits a successful follow-up job on the same worker without restarting it.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxWorkerCancelsAndReusesCleanCapacity$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The final race-enabled gate passed on 2026-10-18 in 11.34 seconds. Evidence:
`.local/verification/linux-vm-cancellation-final.log`. This establishes dedicated
running-job cancellation and reuse; both cancellation/completion commit orders
and pre-launch/finalizing cancellation have separate recorded test evidence.

## Submitted multipart job

To run the large-output gate with the same setup:

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxWorkerPublishesMultipartOutput$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The wrapper still identifies and stages both VMs; this test starts an agent only
on the second VM. Its submitted container creates 65 MiB of bytes plus the attempt
ID under a 128 MiB scratch quota. Default threshold/part settings select nine
parts. The gate discards committed initialization, part-two capability,
finalization, and completion replies, then checks exact replay, no repeated
acknowledged part, one backend version, released capacity, and a CLI download with
the expected full SHA-256 and byte count.

The reviewed local run passed with race detection in 9.82 seconds; evidence is in
`.local/verification/multipart-daemon-vm-green.log`. Timing includes injected
failures and backoff and is not a throughput benchmark. This gate does not kill
the daemon or prove predecessor-incarnation authority can resume after restart.
## Crash before container creation

`TestIndependentLinuxWorkerCrashesBeforeContainerStart` holds every generation-1
STARTING acknowledgement after the actual phase transaction commits. The worker
has durably claimed the assignment and prepared its strict quota workspace, but
cannot pass its normal creation gate. Before SIGKILL, independent VM inspection
requires that workspace, no enrolled Docker container and no workload output.
The database must show one STARTING report, no container ID and no exit status.

The test retains the real issued lease. Its 120-second startup budget deliberately
exceeds lease expiry so the reaper observes WORKER_LOST, rather than substituting
a permanent STARTUP_TIMEOUT. After natural expiry, a different kernel/daemon runs
the configured generation-2 retry and publishes exact attempt-identifying bytes.
The old attempt remains LOST with no later phase, upload or completion; its
reservation stays quarantined until the returning incarnation reconciles.

The returning worker reuses the original journal/filesystem. A physical probe
requires the prepared workspace and all enrolled containers to be gone before its
reconciliation-complete heartbeat restores readiness. The accepted manifest and
artifact ID/version/hash/size must remain identical before and after that return.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxWorkerCrashesBeforeContainerStart$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The actual race gate passed on 2026-10-18 in 35.26 seconds; the running-orphan
return regression also passed in 36.50 seconds. Tagged vet, shell syntax,
formatting and diff checks passed. Evidence:
`.local/verification/linux-vm-prestart-crash{,-vet}.log`. This verifies process
death after durable assignment/STARTING and before creation, not every crash point
inside Docker create/start or a server-process restart.
