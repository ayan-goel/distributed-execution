# Actual server process recovery

These gates build the current `cmd/dispatch-server` executable with race detection
and run it as an owned child process. SIGKILL targets only that `exec.Cmd`; the
fixture waits for actual exit before reusing its HTTP/mTLS ports. An unconfirmed
exit aborts replacement. Every restart uses the same PostgreSQL schema, versioned
bucket, certificates and endpoints, with a different observed PID.

The controller runs natively on the test host; Rust execution uses the dedicated
ARM64 Linux VM with strict ext4 quotas. This establishes executable/process recovery,
not Linux controller packaging or a TLS deployment. HTTP uses explicit loopback
development mode; worker RPCs always require mTLS. Credentials remain in the child
environment, never flags/logs. Retention is disabled to isolate recovery from cleanup.

## Qualified fixture

`TestIndependentLinuxServerProcessPreservesQueuedWork` reads the same queued job
through the actual server's authenticated HTTP API before and after SIGKILL. Its
identity/spec hash survive, no accepted result appears, and no attempt is invented.

`TestIndependentLinuxWorkerExecutesThroughServerProcess` proves the strict worker
can register, acquire, stage registered input, execute and publish through this
executable. CLI retrieval must match the registered source and accepted immutable
version. SQL verifies worker identity, one attempt/completion, strict capability
and released reservation; Docker/container quota-workspace cleanup is observed.

Jobs/datasets are prepared through the established CLI/API fixture before child
startup, avoiding registry availability as an unrelated fault. The child owns all
worker RPC transitions and subsequent HTTP wait/history/download requests.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinux(ServerProcessPreservesQueuedWork|WorkerExecutesThroughServerProcess)$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

Both actual race gates passed on 2026-10-18: queued restart 6.41 seconds and strict
worker execution 5.45 seconds. Times include rebuilding the instrumented executable
and are not throughput/startup benchmark claims. Tagged vet, formatting and diff
checks passed. Evidence: `.local/verification/server-process-baseline{,-vet}.log`.
This qualified process control and durable queue/normal execution; the active-work
and assignment-commit recovery gates are recorded separately below.
The repository `make test lint smoke` gate also passed. Evidence:
`.local/verification/server-process-baseline-repository.log`.

## Unexpired work and resumed periodic reaping

`TestIndependentLinuxServerProcessPreservesActiveWorkAndResumesReaping` prepares
three jobs, starts the strict worker through the actual server, and waits for a
fresh accepted execution-phase renewal. The first job holds its running container;
two jobs remain queued. SIGKILL then replaces the server process on the same ports.

The worker must reconnect directly, receive a renewal committed after the old
process exited, and retain the same attempt/container/session. The container stays
running, committed job-event history remains byte-identical and queued jobs have
no invented attempts. Releasing the first job lets it and the next queued job
finish through the replacement server. CLI downloads must contain their own job
IDs; the first succeeds through its original attempt.

The third job then establishes a fresh lease. Killing its actual worker leaves
the Docker container running. Without another server restart or any SQL deadline
edit, the replacement process must reap natural lease expiry as LOST/WORKER_LOST,
retain the issued deadline, and quarantine capacity after expiry. This distinguishes
resumed periodic reaping from the server's initial startup reconciliation. A new
worker incarnation cleans up and restores capacity; the earlier accepted manifests
and artifact identities remain unchanged. All three physical workspaces/containers
are checked after reconciliation.

Child race reports halt the process and also fail the parent test explicitly;
intentional SIGKILL cannot silently hide a reported race or unexpected early exit.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxServerProcessPreservesActiveWorkAndResumesReaping$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The final actual race gate passed on 2026-10-18 in 65.87 seconds, including building
the executable and waiting for the normal lease. Queued-only restart and registered
input regressions passed in 8.33/5.32 seconds. Tagged vet, formatting/diff checks
and `make test lint smoke` passed. Evidence:
`.local/verification/server-process-restart-{final,final-vet,repository}.log`.
This closes the named server-restart/reaper case on the documented host-controller/
Linux-worker topology. Post-assignment-commit reply loss is recorded below.

That next gate must hold a committed acquisition response before the worker sees
it, kill the actual server, then replay the exact request identity. Pausing storage
alone cannot position that failure: registered-input URL presigning is local and
does not make a storage RPC. It needs an explicit response-delivery barrier.

## Qualified worker response bridge

`TestIndependentLinuxWorkerExecutesThroughServerProcessBridge` runs the same strict
worker/input/output gate through a loopback mTLS bridge. It forwards generated unary
RPCs to the actual executable using their Protobuf descriptors; the child still
validates requests and owns every worker-state mutation. An optional hook runs
after the backend response returns but before the worker receives it.

The frontend verifies TLS 1.3 and pins the enrolled client's exact leaf before
delegating the test-owned copy of that same worker credential to the backend.
Another CA-valid leaf cannot gain the bridge's fixed identity. Message/header
limits match the worker listener; credentials, signed grants and message bodies
are never logged. This is a private test barrier, not a production proxy interface.

The actual race baseline passed on 2026-10-18 in 9.43 seconds, including executable
build overhead. Identity checks reject missing/unverified peers, absent/null leaves,
older TLS and a foreign leaf. Tagged vet, format/diff checks and repository
`make test lint smoke` passed. Evidence:
`.local/verification/server-process-bridge-{baseline,identity-final,vet,repository}.log`.
This qualifies full RPC forwarding and the identity boundary; the assignment-response
crash uses this fixture in the next gate.

## Crash after assignment commit, before receipt

`TestIndependentLinuxServerCrashAfterAssignmentCommit` withholds every committed
acquisition response before the strict Rust worker receives it. An independent SQL
read requires exactly one ASSIGNED attempt, its active reservation and durable
request mapping, no phase reports/container/exit, and no accepted result. The VM
must have no enrolled container or attempt workspace at this checkpoint.

The fixture SIGKILLs the actual child, confirms exit, and replaces it on the same
ports. Releasing the barrier discards the held responses with a transport error;
it never delivers an old grant. The worker must retry the exact original request
and session through the replacement executable. Job/attempt/generation and frozen
spec/input identity stay identical, while remaining lease and phase time decrease.
Refreshed signed URLs and server timestamps are allowed to change.

The original attempt must succeed with one completion and one accepted output,
released strict capacity and no duplicate attempts. CLI retrieval checks the
immutable accepted version against the registered source bytes. Physical container
and quota-workspace cleanup is observed. No database deadline/state edits, fabricated
server outcomes or production fault hooks position this crash. This establishes
acquisition recovery, not exactly-once arbitrary workload side effects.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxServerCrashAfterAssignmentCommit$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The actual race gate passed on 2026-10-18 in 12.06 seconds, including instrumented
server build. Observed remaining lease: 30,000 to 28,788 ms. Tagged vet passed.
Repository `make test lint smoke` also passed. Evidence:
`.local/verification/server-assignment-crash-{final,vet,repository}.log`.

## Crash after completion commit, before receipt

`TestIndependentLinuxServerCrashAfterCompletionCommit` holds every completion
response at the same bridge after the actual executable commits it. Independent
SQL must show SUCCEEDED, one original attempt/completion/output, the exact sealed
completion ID/hash/manifest, strict worker identity and released reservation.
A CLI download through that process already returns the accepted source bytes.

The fixture snapshots the job, attempt, completion, reservation, event history
and accepted artifact version bindings. It SIGKILLs/replaces the actual server,
then discards the held replies with a transport error. The Rust worker must replay
its entire original sealed request, not just its nonce, and receive the identical
accepted decision/state/manifest from the replacement. Physical container and
quota-workspace cleanup must follow acknowledgement. A second CLI download retains
the same attempt/artifact/version/hash/length and exact bytes; the entire committed
snapshot must remain unchanged. Public success does not depend on acknowledgement
delivery, and acknowledgement loss creates no replacement attempt or event.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxServerCrashAfterCompletionCommit$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The actual race gate passed on 2026-10-18 in 9.74 seconds, including instrumented
server build. Tagged vet, format/diff checks and `make test lint smoke` passed.
Evidence: `.local/verification/server-completion-crash{,-vet,-repository}.log`.
