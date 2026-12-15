# Documentation

Guides explain how to use and run Dispatch. Design notes record how each part
works and why. Verification records hold the evidence behind each release gate.

## Start here

- [Running the current control plane](guides/running.md)
- [Local development dependencies](guides/development.md)
- [Deployment, upgrades, backup and restore](guides/deployment.md)
- [GPU execution](guides/gpu.md)
- [Dispatch — Distributed Execution Platform](spec.md)
- [Roadmap: v0.1 completion and GPU execution](roadmap.md)

## Using Dispatch

- [Sweeps](guides/sweeps.md)
- [Waiting for jobs](guides/wait.md)
- [Job listing](guides/job-listing.md)
- [Job events](guides/job-events.md)
- [Project-scoped attempt history](guides/attempt-history.md)
- [CLI log inspection](guides/log-cli.md)
- [Accepted artifact downloads](guides/artifact-downloads.md)
- [Queue diagnostics implementation](guides/queue-diagnostics.md)
- [HTTP API implementation](guides/http-api.md)

## Operating Dispatch

- [Worker agent](guides/worker-agent.md)
- [Worker maintenance](guides/worker-administration.md)
- [Inspecting workers](guides/worker-listing.md)
- [Strict scratch: ext4 project quotas and Docker](guides/project-quotas.md)
- [Versioned object storage](guides/object-storage.md)
- [Retention and cleanup](guides/retention.md)
- [Security boundaries and implemented evidence](guides/security.md)
- [Platform metrics](guides/platform-metrics.md)
- [Worker metrics](guides/worker-metrics.md)

## Design notes

- [Durable job acquisition](design/acquisition.md)
- [Durable attempt upload declarations](design/artifact-uploads.md)
- [Completion identity and publication](design/completion.md)
- [Submission contracts](design/contracts.md)
- [PostgreSQL ownership foundation](design/database.md)
- [Docker runtime adapter](design/docker-runtime.md)
- [Worker execution-spec validation](design/execution-spec.md)
- [Pinned image preparation](design/image-preparation.md)
- [Job metadata retention](design/job-metadata-retention.md)
- [Generated lifecycle interleavings](design/lifecycle-model.md)
- [Live log collector](design/live-log-collector.md)
- [Segment assembly and spool loss](design/log-assembler.md)
- [Live Docker log handoff](design/log-capture.md)
- [Log segment catalog and read cursor](design/log-catalog.md)
- [Verified log client](design/log-client.md)
- [Binary log segment format](design/log-format.md)
- [Durable log transfer evidence](design/log-journal.md)
- [Private bounded log spool](design/log-spool.md)
- [Completion log summary](design/log-summary.md)
- [Multipart output transfers](design/multipart-uploads.md)
- [Worker output collection](design/output-collection.md)
- [Phase timeout recovery](design/phase-timeouts.md)
- [Bounded post-exit log publication](design/post-exit-logs.md)
- [Worker wire contract](design/protocol.md)
- [UTC timestamp serialization](design/timestamps.md)
- [Transaction rollback audit](design/transaction-rollback.md)
- [Verified artifact registration](design/verified-artifacts.md)
- [Worker output finalization](design/worker-finalization.md)
- [Durable worker attempt journal](design/worker-journal.md)
- [Durable cached-image launch](design/worker-launch.md)
- [Worker authority deadlines](design/worker-leases.md)
- [Attempt phase reporting](design/worker-phases.md)
- [Worker sessions and recovery](design/worker-sessions.md)
- [Live-container authority watchdog](design/worker-supervision.md)
- [Rust artifact transfers](design/worker-transfers.md)

## Verification records

- [v0.1 contract audit](verification/contract-audit.md)
- [Dispatch v0.1 implementation and verification ledger](verification/implementation.md)
- [Independent Linux worker gates](verification/independent-workers.md)
- [CPU ML evaluation](verification/practical-evaluation.md)
- [v0.1 release checklist](verification/release-checklist.md)
- [Runtime failure gates](verification/runtime-failures.md)
- [Actual server process recovery](verification/server-process-recovery.md)
