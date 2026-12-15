# v0.1 release checklist

The contract is [the project specification](../spec.md), sections
1–26. This is the remaining work queue, reconciled against the source tree on
2026-12-15 (R08–R10 rows; GPU execution is tracked in [GPU execution](../guides/gpu.md)). The [implementation ledger](implementation.md) records historical
verification. A test's existence alone does not close its release requirement.

## Implemented core

The ledger records real CLI-to-worker execution and verified downloads, datasets,
bounded live logs, cancellation, failed/cancelled-only sweep retry, placement,
and strict ext4 scratch quotas. The latest two-VM gates establish 27-child sweep
recovery and rejection of a delayed old completion. These establish the core
execution path; they do not establish every fault or release condition below.

## Release deliverables

Close these bounded deliverables in dependency order. Add work only when it maps
to a specification requirement or a reproduced defect. Reuse passing evidence
when its scope matches; do not repeat tests merely for reassurance.

| ID | Specification | Deliverable and acceptance evidence | Current gap |
| --- | --- | --- | --- |
| R01 | §19.1, §20 | `make dev-up` starts isolated, persistent local PostgreSQL and versioned S3 dependencies; documented credentials and stop/restart path; verify both services and preserved data | Complete: [development setup](../guides/development.md); actual DB/object-version persistence across restart, credential isolation, and server startup verified |
| R02 | §13.3 | Multipart output transfers above a configurable threshold, scoped parts, exact-version verification, bounded retry, and abandoned-upload abort; real storage and worker tests | Complete: [authenticated API/journaled Rust multipart delivery](../design/multipart-uploads.md), configurable plans, exact-version verification, bounded 8 GiB policy and scheduled abandoned-upload cleanup; submitted strict Linux workloads above 64 MiB recover lost replies and [mid-part agent death](../design/multipart-uploads.md#submitted-transfer-interrupted-by-actual-agent-death), and reject [fully uploaded stale completion](../design/multipart-uploads.md#fully-uploaded-stale-multipart-result) after independent replacement, preserving exact downloads and physical cleanup |
| R03 | §13.5 | Configurable project retention, reference-aware tombstones and exact-version deletion, abandoned multipart cleanup; prove active work and registered datasets survive cleanup | Complete: [project policies and six scheduled cleanup domains](../guides/retention.md), including [bounded metadata expiry/compaction](../design/job-metadata-retention.md); full store/server regressions, real versioned-storage cleanup, restart, disabled/unconfigured modes, cancellation, whole-sweep/retry protection, and preserved live work/registered datasets verified. Dedicated-Linux deployment faults remain tracked in R05 |
| R04 | §14.3, §18 | Bounded platform metric labels, latency histograms, queue/reservation/health/retry/transfer/log-gap/cleanup measurements; verify request-rate limits and audited operator/token actions | Complete: [bounded server metrics](../guides/platform-metrics.md), [worker transfer and actual Linux host usage](../guides/worker-metrics.md), and [request-limit/audit coverage](../guides/security.md). Linux metric/load checks, concurrent HTTP admission checks, fault-injected project/token audits and full Docker integration pass; dedicated-host faults remain R05 |
| R05 | §17, §21.3 | Close the fault matrix below on the supported Linux profile, including live quota-enforcement loss and physical cleanup before restored readiness | Complete for the documented host-controller/strict-Linux-worker topology: every fault row below has observed evidence, including actual server-process crashes before assignment/completion receipt; dedicated VM runtime/cleanup gates pass. Linux controller packaging/TLS deployment remains R09 |
| R06 | §4–16, §21.1–2 | Contract audit of CLI/HTTP/gRPC, eight invariants, generated transition interleavings, DB races/rollback, schemas, replay and protocol compatibility | [Job](../design/contracts.md#published-job-schema), [server Sweep and CLI local-template schemas](../design/contracts.md#published-sweep-schemas) have offline standards/decoder/field checks. [Generated lifecycle interleavings](../design/lifecycle-model.md) cover 32 seeds against PostgreSQL with explicit one-attempt boundaries. The [CLI/HTTP/gRPC and invariant audit](contract-audit.md) maps the full surface; descriptor-complete RPC host-binding checks pass, while the durable-write rollback inventory and final evidence reconciliation remain open |
| R07 | §1, §21.4, §23 | Run one actual CPU evaluation with immutable data, a sweep, exported metrics, logs, and verified downloaded outputs without per-job SSH | Complete: [27-job CPU ML evaluation](practical-evaluation.md) on two independent strict Linux workers; all accepted/exported/downloaded metrics agree, complete logs, 54 exact-version/hash downloads and prediction-derived quality checks pass |
| R08 | §20, §22 | Reproducible `make bench` and published measurements for every §22 row with hardware, dependency versions, offered load, cache conditions, utilization, transfer/log/retry timing, and limitations | Partly complete: [`make bench`](benchmarks.md) measures submission (p95 42 ms at 20 req/s) and assignment (p95 432 ms, 20 workers, 1,000 queued) on a 4-vCPU host. Warm startup, live-log visibility and worker RSS distributions remain open |
| R09 | §19.2–3, §20 | Paired Linux binary packaging, declared architecture builds/CI, TLS deployment, drain/upgrade, combined metadata/object-version backup and isolated restore | Mostly complete: `make dist` and a tag-triggered amd64/arm64 release workflow, sharded CI, [deployment/upgrade guide](../guides/deployment.md), and `scripts/backup.sh`/`restore.sh` with an isolated restore check in CI. A packaged Linux-controller TLS deployment has not been exercised end to end |
| R10 | §20, §23, §26 | Runnable `make demo`, clean tutorial, actual second-user completion, repository/license decision, final sections 1–26 audit | `make demo` runs dependencies, server, worker and a job to a verified download; README quickstart rewritten. Actual second-user completion and the final audit remain open |

R02 precedes multipart retention in R03. R04 supplies benchmark instrumentation.
R07's practical evaluation is verified. R09/R10 consume the
completed runtime and data contracts. None of these gaps changes v0.1's CPU-only,
trusted-workload, dedicated-Linux deployment boundary.

## Required fault matrix

“Recorded” identifies existing ledger evidence, not a new test run. “Open” means
the exact fault is not yet established by the consolidated release audit.

| §17 fault | Existing evidence or required next proof |
| --- | --- |
| Submit reply lost | [100-request submission/replay audit](#submission-and-cancellation-evidence) passes: one job/key/event, one creation response, same job on lost-reply retry without registry availability, conflicting payload rejected |
| Server crashes after assignment commit | [Actual executable crash before assignment receipt](server-process-recovery.md#crash-after-assignment-commit-before-receipt) passes: durable unstarted assignment, same request/attempt after restart, reduced remaining lease, exact registered input/accepted output and strict physical cleanup |
| Worker crashes before container start | [Actual SIGKILL after committed STARTING, before creation](independent-workers.md#crash-before-container-creation) passes: prepared quota workspace/no container, natural loss and independent retry, no old execution/upload/completion, cleanup before returned readiness and unchanged accepted result |
| Runtime create reply lost | [Real Docker HTTP 201 followed by connection loss](runtime-failures.md#lost-real-docker-create-reply) passes: deterministic recovery of the same ID, exactly one create/start, complete logs, exact accepted output and physical cleanup |
| Worker disconnects while running | Verified: [strict Linux control-only partition](../design/worker-leases.md#dedicated-strict-linux-control-partition) stops the reachable Docker container before lease expiry, then natural fencing and physical cleanup precede restored READY capacity |
| Old worker returns after reassignment | Verified: [old-worker return after independent replacement success](independent-workers.md#old-worker-returns-after-reassignment) removes its still-running orphan/workspace before readiness and preserves accepted manifest/artifact versions; delayed sealed-result rejection is separately recorded |
| PostgreSQL unavailable | [Actual DB pause during execution](../design/worker-leases.md#actual-postgresql-outage-during-execution) and [idle admission/recovery](../design/worker-leases.md#idle-admission-and-database-recovery) pass: no assignment/renewed grant, local stop before expiry, natural fencing, physical cleanup and same-session queued-job recovery |
| S3 unavailable | [Actual service pause on strict Linux](../design/worker-finalization.md#actual-s3-outage-on-the-strict-linux-worker) passes: finite log/output retries, bounded retained spool, explicit TRANSFER_FAILED/incomplete logs, and opt-in generation-2 recovery with exact output and physical cleanup |
| Cancellation races completion | [Real transaction order/replay audit](#submission-and-cancellation-evidence) passes both forced orders and concurrent contention, preserving one terminal outcome/completion/history; [strict VM cancellation](independent-workers.md#repeated-live-cancellation-and-capacity-reuse) proves stop/cleanup and clean capacity reuse |
| Completion reply lost | [Actual executable crash after completion commit, before receipt](server-process-recovery.md#crash-after-completion-commit-before-receipt) passes: exact sealed request/reply after restart, accepted manifest/history/artifact versions unchanged, exact downloads before/after and physical cleanup after acknowledgement |
| Worker disk fills | [Low-space/full ENOSPC admission](../guides/project-quotas.md#disk-pressure-admission-gate), [actual input-write failure/recovery](runtime-failures.md#full-disk-during-registered-input-transfer), and [noisy-log ENOSPC](runtime-failures.md#full-disk-during-noisy-log-capture) pass: clear transfer failure, valid output preserved with explicit incomplete logs, bounded producer, physical cleanup and capacity recovery |
| Server restarts | [Actual executable SIGKILL/restart](server-process-recovery.md#unexpired-work-and-resumed-periodic-reaping) passes on the documented host-controller/strict-Linux-worker topology: queued state/history and live authority survive, both jobs complete, and later natural worker loss proves resumed periodic reaping and cleanup |

The §21.3 dedicated-VM runtime gate now verifies actual OOM versus application
exit 137, strict capabilities and physical container/workspace cleanup in
[the Linux failure gate](runtime-failures.md#dedicated-strict-linux-oom-gate).
The same gate also verifies missing, oversized, symlink and directory required
outputs with no upload or canonical publication and complete physical cleanup.
The [strict Linux execution timeout](../design/phase-timeouts.md#strict-linux-execution-timeout)
also verifies permanent classification, quarantined capacity and replacement cleanup
before readiness. The dedicated control-only partition and
[repeated live cancellation with capacity reuse](independent-workers.md#repeated-live-cancellation-and-capacity-reuse)
also pass. [Bounded noisy logs and actual ENOSPC spooling](runtime-failures.md#full-disk-during-noisy-log-capture)
pass on the strict VM. [Actual created-container start rejection](runtime-failures.md#dedicated-strict-linux-rejected-start)
also passes with physical absence before failure acceptance, no invented exit,
and released strict capacity. Existing tests on one Docker Desktop daemon can be reused
as fixtures, but cannot close that deployment-specific gate.
The [lost successful start response after actual exit](runtime-failures.md#lost-start-reply-after-the-process-exits)
also passes with one forwarded/committed start, one output marker and unchanged
real container identity; the worker does not restart the completed process.
Dedicated same-worker restart and old-worker return after reassignment both prove
physical cleanup before readiness. The dependency/runtime fault rows above are now
verified; contract, benchmark, deployment and tutorial deliverables remain separate.
The [active quota-loss gate](../guides/project-quotas.md#enforcement-loss-during-execution)
also proves real termination, startup refusal while unenforced, and cleanup before
restored strict capacity.

### Submission and cancellation evidence

`TestHTTPSubmissionRecoveryAndAuthorization` sends exactly 100 concurrent requests
with one key. Exactly one response identifies creation; all responses identify one
job. A subsequent lost-reply retry returns that same job while image resolution is
unavailable. The database contains exactly one job, idempotency record bound to that
job/key, and submission event, including after rejected conflicting/unavailable
submissions. `TestConcurrentSubmissionIsOneDurableJob` separately checks the same
100-request store boundary and frozen execution identity. These are real PostgreSQL
and authenticated handler gates, not HTTP deployment/throughput claims.

`TestCompletionCancellationOrderingAndAcknowledgement` forces both orders using
the actual cancellation/completion transactions, without seeding cancellation state
through SQL. Cancellation first rejects normal success, then accepts confirmed
cancellation with no canonical result. Success first remains successful when later
cancellation arrives. Three subsequent cancel/completion pairs preserve identical
outcomes/manifests and event sequence, one attempt/completion/completion event,
released capacity, and exactly one cancellation event/audit only when intent won.
`TestCancellationAndCompletionCommitOrder` additionally races the operations in six
real database fixtures. Concurrent identical completion and scoped HTTP cancellation
regressions also pass. The separately recorded strict VM gate proves physical stop,
cleanup and same-worker reuse; it is not represented as simultaneous RPC contention.

The targeted race suite passed on 2026-10-18: API 1.911 seconds, store 4.521 seconds.
Tagged vet, format/diff checks and `make test lint smoke` passed. Evidence:
`.local/verification/fault-matrix-submit-cancel-{final,vet,repository}.log`.
Together with the linked actual dependency/process/runtime gates, this closes the
§17/§21.3 fault audit for the documented topology. R09 still must establish packaged
Linux controller deployment, TLS operation and backup/restore.

## Final audit

Before declaring v0.1 complete, map every numbered specification requirement to
current source and observed evidence. Check all ten §21.4 gates, every §22
measurement, root tasks, declared architecture artifacts, security boundaries,
deployment/restore, practical evaluation, and second-user tutorial. Report unmet
performance targets as measured limitations; do not call unmeasured targets met.
GPU, dashboard, Python SDK, HA, and cluster-manager adapters remain deferred.
