# Runtime failure gates

The actual worker runs these jobs through mTLS, PostgreSQL, Docker, and versioned
local object storage. OOM, exit-137, and invalid-output jobs keep infrastructure
retries enabled with two allowed attempts. A permanent workload failure must produce one attempt, one
accepted failure completion, no canonical success, released reservations, and
local container/workspace cleanup.

## Memory exhaustion and exit 137

`TestWorkerDaemonDistinguishesOOMFromExit137` runs two bounded workloads:

| Workload | Docker exit | Docker OOMKilled | Dispatch reason |
| --- | --- | --- | --- |
| AWK array exceeds its 128 MiB memory limit | 137 | true | `OOM` |
| Shell explicitly exits 137 | 137 | false | `APPLICATION_EXIT` |

Before accepting completion, the fixture independently inspects the stopped
container and checks Docker's memory and memory-plus-swap limits both equal
134,217,728 bytes. Exit 137 alone cannot establish OOM. The allocation loop has a
finite upper bound; the job's 30-second execution budget and 60-second fixture
deadline also bound a runtime regression. Failed jobs may retain diagnostic logs,
but neither becomes the job's accepted result.

## Required output validation

`TestWorkerDaemonRejectsMissingAndUnsafeRequiredOutputs` declares one required
regular file at `/outputs/result`, limited to 4096 bytes. Each real workload exits
zero but leaves that path missing, writes 4097 bytes, creates a symlink to
`/etc/passwd`, or creates a directory. Docker independently confirms successful
process exit and no OOM in each case.

All four jobs fail permanently with `OUTPUT_INVALID`. The fixture checks that no
OUTPUT upload declaration exists, so the invalid path or bytes never cross the
output upload boundary. Normal diagnostic log delivery still runs. Container and
workspace cleanup complete without accepting a canonical result. These cases do
not establish every nested-path or concurrent filesystem mutation interleaving.

## Rejected container start

`TestWorkerDaemonReportsRejectedContainerStart` rejects only Docker's start request
with HTTP 503 at a private proxy. Creation and cleanup use the real daemon. The
worker checks ownership, removes the non-running container without force, and
independently observes absence before sealing `RUNTIME_UNAVAILABLE`. A bound
STARTING journal with no exit evidence is required; the completion records no exit
code and incomplete logs. Independent Docker inventory confirms absence before
the server accepts the failure and releases reservations.

CREATED alone cannot prove safe cleanup: a racing start, surviving container, or
unbound ambiguous creation retains uncertainty. Component tests cover lost delete
replies, a start winning the deletion race, journal guards, and exact completion
replay. The agent also handles a server cancellation decision using the existing
cancelled-completion path. This one-attempt integration gate does not establish
retry execution, lost completion replies, or cancellation races on this branch.

`TestWorkerDaemonClassifiesMissingExecutable` provides a counterexample: this
daemon starts the container and records exit 127 for a missing executable, so the
worker preserves `APPLICATION_EXIT` rather than inventing a runtime failure.

Run all eight cases with both disposable data services:

```sh
sh scripts/test-objectstore.sh sh scripts/test-store.sh \
  .tools/go/bin/go test -v -race -tags integration ./cmd/dispatch-server \
  -run '^(TestWorkerDaemonDistinguishesOOMFromExit137|TestWorkerDaemonRejectsMissingAndUnsafeRequiredOutputs|TestWorkerDaemonReportsRejectedContainerStart|TestWorkerDaemonClassifiesMissingExecutable)$' -count=1
```

These gates use one Docker Desktop Linux engine and development scratch. They
verify this daemon's memory enforcement and the worker's classification, not the
dedicated Linux-VM runtime matrix, strict scratch quotas, or host-wide exhaustion.
See [phase-timeouts.md](../design/phase-timeouts.md) and
[worker-leases.md](../design/worker-leases.md#control-channel-partition-gate) for the verified
deadline and control-disconnection cases.

## Dedicated strict Linux OOM gate

`TestIndependentLinuxWorkerDistinguishesOOMFromExit137` repeats both memory cases
on the dedicated ARM64 Linux VM with enforced ext4 scratch quotas. It submits
through the real CLI, inspects Docker exit/OOM flags and actual memory/swap limits
before accepting completion, and verifies permanent classification despite enabled
infrastructure retries. Neither failure publishes a canonical result. Reservation
release, empty enrolled-worker container inventory and removed attempt quota
workspace are all checked before success.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxWorkerDistinguishesOOMFromExit137$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The race-enabled gate passed on 2026-10-17 in 3.47 seconds: actual OOM had Docker's
OOM flag, explicit exit 137 did not, and both enforced 128 MiB memory with no extra
swap. Evidence: `.local/verification/linux-vm-oom-classification.log`. The fixture
prints only exit evidence and memory limits, excluding secret-bearing container
configuration. This closes the dedicated OOM/classification case, not host-wide
exhaustion or the other runtime/fault cases in the release checklist.

`TestIndependentLinuxWorkerRejectsInvalidOutputs` also verifies all four required
output cases on that strict VM: missing file, 4,097 bytes against a 4,096-byte
limit, symlink and directory. Each process exits zero without OOM, yet Dispatch
records one permanent `OUTPUT_INVALID` attempt, no OUTPUT upload declaration and
no accepted result. Container, quota workspace and reservations are cleaned.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxWorkerRejectsInvalidOutputs$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The four race-enabled cases passed in 5.86 seconds on 2026-10-18; both OOM/exit-137
regressions passed in the same run. Evidence:
`.local/verification/linux-vm-output-failures.log`. These prove the named unsafe
output cases, not every concurrent filesystem-mutation interleaving.

## Full disk during registered-input transfer

`TestIndependentLinuxWorkerReportsDiskFullInputTransferFailure` exhausts the strict
VM's private 256 MiB scratch filesystem after its real version-pinned dataset GET
begins. A streaming front forwards the actual storage response unchanged; the
fault is a real local write/fsync failure, not a fake transport error or object.
The bounded fill records kernel ENOSPC and zero available blocks. Independent
heartbeats report disk pressure/QUARANTINED while that GET is held, and another
submitted job remains queued.

Delivering the real archive into the full filesystem produces one explicit
TRANSFER_FAILED acknowledgement without a container ID, exit code, output or
complete-log claim. Space stays exhausted until the worker seals that failure.
Only then does the fixture remove its owned fill file. Public job/history APIs
retain one FAILED/TRANSFER_FAILED attempt and no accepted canonical result.

The queued job subsequently stages the same registered data, runs on the same
strict worker and yields exact verified source bytes. The gate checks reservation
release, removed failed workspace, empty owned container inventory, and absence of
partial `.download-*`/`.archive-*` cache files. Verified cache trees are preserved.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxWorkerReportsDiskFullInputTransferFailure$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The final race-enabled case passed on 2026-10-18 in 12.09 seconds; the healthy
real-storage-front baseline also passed in 1.45 seconds. Evidence:
`.local/verification/linux-vm-disk-input-transfer-final.log`. This proves input
transfer failure and recovery under real ENOSPC; storage-service outages remain
a separate open gate.

## Full disk during noisy log capture

`TestIndependentLinuxWorkerBoundsNoisyLogProducer` qualifies a finite 4 MiB stdout
burst on the strict VM. It writes valid output, publishes a verified ready marker,
then waits for a fixed signal sent only to its enrolled container. The healthy
run captures the whole burst with complete logs and exact CLI-downloaded output.

`TestIndependentLinuxWorkerPreservesResultAfterDiskFullLogs` exhausts the owned
256 MiB loop mount after that marker, observes real ENOSPC and disk-pressure
quarantine, then releases a producer bounded to 32 MiB. Space remains exhausted
until the worker seals its completion. A spool-write failure does not invalidate
the already-written output: the job exits zero and succeeds with explicit
`logsComplete: false` in both the acknowledgement and accepted manifest. The CLI
prints the surviving ready message and `[logs incomplete ...]`; the worker does
not invent sequence ranges for bytes it could not count.

Both gates check one attempt/completion, strict scratch capability, released
reservation, exact output bytes and removed physical container/quota workspace.
The private spool's observed allocation at sealed completion is checked against
the 64 MiB scratch limit. This is a completion snapshot, not a sampled memory or
disk peak; the producer has a finite byte budget even if a closed pipe ends it
early. The source queue separately limits retained payload to 256 × 64 KiB chunks.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxWorker(BoundsNoisyLogProducer|PreservesResultAfterDiskFullLogs)$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The race-enabled cases passed on 2026-10-18: healthy 6.52 seconds and ENOSPC 7.14
seconds. Healthy logs retained 4,197,238 bytes; ENOSPC retained the 74-byte ready
segment and reported incompleteness. Each spool snapshot was 1,024 bytes. Evidence:
`.local/verification/linux-vm-noisy-full-disk.log`. Host/Docker root exhaustion,
storage-service outages and every possible log-loss interleaving are outside this
gate.

For a real PostgreSQL availability fault during active execution, see the
[strict worker database-outage gate](../design/worker-leases.md#actual-postgresql-outage-during-execution).
It also guards the RPC-timeout cancellation path that previously exited the agent
before its local supervisor could stop the container.
The [actual S3-outage gate](../design/worker-finalization.md#actual-s3-outage-on-the-strict-linux-worker)
separately verifies finite retries/spooling, explicit transfer failure and clean
opt-in retry after storage restoration.

## Private real-Docker fault fixture

`TestIndependentLinuxWorkerExecutesThroughRuntimeProxy` qualifies the private
runtime proxy before Docker-response faults are injected. The actual strict VM
worker uses its owned `runtime.sock`; the helper forwards to that VM's real Unix
Docker socket. The helper accepts only a canonical root-owned mode-0700 fixture
directory, binds a mode-0600 Unix socket without replacing existing paths, and
never offers Docker on a TCP listener. Errors omit URLs, container configuration
and workload bodies. Helper cleanup checks both its PID and exact owned-root
command line before stopping it.

The wrapper cross-builds this standard-library-only Linux ARM64 helper from the
current checkout and stages it with verified SSH identities. Only an opted-in
fixture starts it; normal workers continue using their direct Docker socket.
The baseline must preserve Docker's upgraded attach stream, complete stdout and
stderr delivery, exact CLI-downloaded output and physical cleanup.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxWorkerExecutesThroughRuntimeProxy$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The initial actual run failed with a missing-proxy transport error. After wiring
the helper, the race-enabled baseline passed on 2026-10-18 in 4.99 seconds. Tagged
vet, shell syntax, formatting, diff checks and `make test lint smoke` passed.
Evidence: `.local/verification/linux-vm-runtime-proxy-{red,green,vet,repository}.log`.
This qualifies transparent real-Docker forwarding only. The rejected-start gate
below adds explicit start rejection; the post-commit create-reply loss gate follows it.

## Dedicated strict Linux rejected start

`TestIndependentLinuxWorkerRejectsRuntimeStart` forwards creation to the real VM
daemon, records its successful HTTP 201 response and actual container ID, then
rejects only that container's start with HTTP 503. No start request reaches Docker.
The proxy requires this fixture's worker/attempt labels and deterministic name;
foreign, malformed, oversized or unsupported fault requests cannot reach Docker.
Counter snapshots are atomic and contain no command, configuration or log data.

Before forwarding completion to production acceptance, independent Docker inventory
must show no enrolled container, while the prepared quota workspace remains and
no workload output exists. The worker reports stopped `RUNTIME_UNAVAILABLE` with
no exit code, outputs or complete-log claim. The CLI's JSON wait returns FAILED
with exit status 1. SQL verifies one STARTING report, one attempt/completion, no
upload or accepted canonical result, strict capabilities and released capacity;
physical quota-workspace removal must also finish.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxWorkerRejectsRuntimeStart$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The red transparent-proxy run did not inject a failure. The final actual race
gate passed on 2026-10-18 in 1.44 seconds; transparent execution/upgraded attachment
also passed in 5.06 seconds. Ownership/size/mode guard tests, tagged vet, shell
syntax, format/diff checks and `make test lint smoke` passed. Evidence:
`.local/verification/linux-vm-runtime-start-{red,final,guards,vet,repository}.log`.
This verifies explicit pre-start rejection and physical absence before acceptance,
not a lost successful start response or retry execution for this one-attempt job.

## Lost real Docker create reply

`TestIndependentLinuxWorkerRecoversLostDockerCreateReply` forwards an owned create
to the real VM daemon and observes its HTTP 201 and actual ID. Before any response
header/body reaches the worker, the proxy hijacks and closes that client connection.
The dropped-reply counter is recorded only after successful hijacking; a fabricated
HTTP 503 cannot satisfy this gate. Other Docker requests and object bytes remain real.

The worker recovers by deterministic name and validates that container. The proxy
must observe exactly one create request, one committed container, one dropped reply
and one forwarded start. The accepted attempt must record that same real Docker ID,
exit zero, one completion and one OUTPUT artifact, with strict capabilities and
released capacity. Verified CLI logs retain both streams without incompleteness;
download receipt and bytes identify the exact accepted immutable version. Physical
container and quota workspace cleanup must finish within a bounded wait.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxWorkerRecoversLostDockerCreateReply$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The unsupported-mode red run failed before execution. After adding actual response
loss, the strict VM race gate passed on 2026-10-18 in 4.64 seconds. Transparent
execution and rejected-start regressions passed in 5.13/1.54 seconds; all ownership,
size and mode guards passed. Evidence:
`.local/verification/linux-vm-create-reply-{red,green,guards}.log`. This proves the
named lost-create reply case, not every delayed-visibility, lost-start or process
crash interleaving. Existing component fixtures cover delayed visibility separately.
Tagged vet, formatting/diff checks and `make test lint smoke` also passed. Evidence:
`.local/verification/linux-vm-create-reply-{vet,repository}.log`.

## Lost start reply after the process exits

`TestIndependentLinuxWorkerRecoversLostStartReplyAfterExit` forwards the real start
and observes Docker's successful HTTP 204. Before dropping it, the helper makes
bounded read-only inspections through the real Unix transport and requires the
same container to be exited, stopped and exit zero. Missing stopped/exit-code
fields cannot substitute for that evidence. Only then is the client connection
hijacked and closed without delivering the start response.

The short job appends one marker to its output, so running it again would change
the verified bytes. Actual counters require one create, one forwarded/committed
start, one dropped start reply and confirmed exit before the drop. The worker must
accept the observed exit, retain complete stdout/stderr, publish one completion
and output artifact, release strict capacity and remove physical container/quota
workspace state. Its accepted container ID must equal Docker's original create.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxWorkerRecoversLostStartReplyAfterExit$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

After the unsupported-mode red run, the actual race case passed on 2026-10-18 in
1.64 seconds; transparent, lost-create and rejected-start regressions passed in
5.10/4.81/1.53 seconds. `make test lint smoke` passed. The final observer, including
explicit field-presence checks, passed in 2.06 seconds; final helper race guards,
tagged vet and format/diff checks passed. Evidence:
`.local/verification/linux-vm-start-reply-{red,green,repository,final,final-guards,final-vet}.log`.
This proves no restart for this actual ambiguous fast-exit start; it does not
promise exactly-once execution across different attempts or external side effects.
