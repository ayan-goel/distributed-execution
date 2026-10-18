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
This qualifies process control and durable queue/normal execution; unexpired active
work and assignment-commit response loss remain separate open recovery gates.
The repository `make test lint smoke` gate also passed. Evidence:
`.local/verification/server-process-baseline-repository.log`.
