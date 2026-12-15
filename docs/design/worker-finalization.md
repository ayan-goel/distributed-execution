# Worker output finalization

`finalization::prepare_completion` connects an observed Docker exit to safe output
collection, journaled upload delivery, and a durable completion request. Call it
with the `FinalizingAttempt` returned by `launch::execute`, the same prepared
workspace and journal, and independently running lease renewal.

## Publication sequence

1. Match the workspace and durable assignment/exit evidence to the live attempt.
2. Collect declared outputs on a blocking I/O task, enforcing the collector's
   required-file, path, checksum, and size checks.
3. Persist each output declaration, obtain a scoped grant, PUT its verified bytes,
   and register the exact immutable version through `upload::deliver_output`.
4. Reference only acknowledged artifact IDs in the completion. Use the observed
   OOM flag for `OOM`, another nonzero exit for `APPLICATION_EXIT`, and otherwise
   the output-publication outcome. Persist the full request and digest before
   returning; zero exit alone does not establish success.
5. Call `completion::deliver_pending` to deliver that saved request and sync its
   reply. A lost reply retries the same completion; it does not collect or upload
   again. The server alone accepts the result and releases its reservation.

Before output preparation, the coordinator publishes captured log segments and
freezes their completeness/gaps. Metrics parsed from a validated `metrics` output
become canonical only after that source artifact is acknowledged. Log capture or
delivery failure remains explicit without replacing valid output with job failure.
An existing durable completion is replayed unchanged until the server responds.
Only a durable `STOP_REQUESTED` rejection permits replacing it with stopped
`USER_CANCELLED` evidence; the journal keeps the rejected request and reply.

## Authority and failures

The local finalization deadline starts before the FINALIZING report and survives
the returned attempt handle. Collection, journal writes, uploads, transient RPC
retries, and their one-second backoff share that original budget and live lease
checks. New grants cannot restart it. Fencing, cancellation, lost renewal, or
expiry cancels further preparation. Storage or server operations already in flight
may have committed; durable identities and server fencing resolve that uncertainty.

Single-part outputs have at most three delivery rounds, including grant and
artifact RPC retries. Multipart outputs allow three consecutive transient failures
at the current durable position; more acknowledged part ETags or a sealed
finalization request renew that budget. Grants and prepared checksums alone do not.
The original phase deadline and live lease still bound the whole operation, with
one second between transient failures. Retryable control errors,
transport/deadline failures, expired grants, and HTTP 408/429/5xx can retry while
authority remains live. A saved version still skips PUT on subsequent rounds.
Unknown versions and other HTTP failures stop that output without another PUT.

Missing, unreadable, unsafe, changing, or oversized declared files, and transfer
integrity failures, yield `OUTPUT_INVALID`. Exhausted transient delivery errors or
other storage failures yield `TRANSFER_FAILED`. These produce a durable stopped
failure completion with any previously acknowledged output references. Collection
validates all declared files before uploading, so a collection failure publishes
none. An observed OOM or application exit remains the primary failure reason;
a later storage outage cannot make an OOM eligible for transfer-failure retries.

Malformed grants, journal conflicts/corruption, invalid configuration, worker
authentication failures, and control-plane rejection remain coordinator errors.
They must not be converted into permission to publish a new completion. Expiry or
cancellation can still interrupt failure preparation before it is sealed.

Collection runs off the async executor so hashing cannot stall renewal. A cancelled
blocking read may finish, but performs no network or journal mutations. As with
other journal operations, a blocking write already started can finish after its
waiting future is cancelled. Preserve the journal and workspace until reconciliation.

Completion delivery is deliberately separate from live preparation. Acceptance
can make renewal report the attempt terminal before its completion acknowledgement
arrives. Replaying the saved terminal evidence remains valid after authority ends;
it grants no permission to launch, upload, or accept a stale result. The caller
owns bounded completion retries and must interpret the returned decision.

The production agent acknowledges finalization cancellation after observed
container exit. It handles stop intent during upload and after a sealed normal
completion loses the server transaction race, removes the stopped container,
delivers cancellation, and deletes the workspace before new admission. A normal
completion accepted first retains its terminal result. See
[phase deadlines](phase-timeouts.md), [lease recovery](worker-leases.md), and
[log summaries](log-summary.md) for their separate verification evidence.

## Verified scope

The real Docker/PostgreSQL/mTLS/SeaweedFS fixture acquires a CPU job with a cached
image and no inputs, executes it, and publishes its three-byte output. Success and
nonzero-exit scenarios both lose committed phase, grant, artifact, and completion
replies. Completion retry follows an explicit renewal rejection after acceptance.
Assertions check exact request replay, durable acknowledgement, one upload/artifact/
completion/event, released reservation, and verified immutable storage content.
Only success has a canonical accepted manifest.

Additional Docker scenarios omit a required output, exceed its byte limit, or
exit nonzero without producing it. A storage-outage fixture permits grant issuance
but returns HTTP 503 for every PUT; the worker stops after three delivery rounds
(a lost grant reply and two failed PUTs). Failed completion replay releases the
reservation, records the expected reason, and creates no accepted result/artifact.

Unit fixtures check fencing before I/O, cancellation during pending finalization,
and a fixed phase deadline despite continuous fresh grants. These component paths
are exercised together by `launch_probe` and connected to the production agent.
Multipart collection/publication now permits 8 GiB. A submitted strict Linux daemon
job produces 65 MiB plus its attempt ID in nine parts, recovers lost initialization,
part-capability, finalization, and completion replies, and returns the exact bytes
through CLI download. It verifies one backend version and skips the acknowledged
first part on retry. Interrupted multipart daemon execution and other deployment
faults remain tracked in the [release checklist](../verification/release-checklist.md);
[retention cleanup](../guides/retention.md) covers abandoned uploads separately.

## Actual S3 outage on the strict Linux worker

`TestIndependentLinuxWorkerStorageOutageBoundsSpoolAndRecovers` pauses the real
disposable versioned-storage service after a running job's ready segment is
registered. An authenticated S3 probe must fail. PostgreSQL, mTLS control and the
VM's Docker runtime stay available, so healthy renewal continues while storage
delivery fails. The producer then emits at most 32 MiB and exits zero with valid
output; its strict scratch quota is 64 MiB and finalization budget is 60 seconds.

The outage remains in place until completion is sealed. Real failed S3 versioning
checks prevent issuing upload grants, rather than fabricating object bytes or
HTTP responses. The first attempt exhausts bounded delivery rounds and seals
`TRANSFER_FAILED`, exit zero, stopped execution, no acknowledged output and
incomplete logs. The test counts actual grant calls: at most five LOG calls
(initial publication, live failure and final retries) and exactly three OUTPUT
calls. It observes retained private spool blocks within the strict scratch quota;
this is a completion snapshot, not a measured memory or disk peak.

After storage restoration, the job's explicit transfer-failure retry runs as
generation 2 on the same worker/session. The CLI must download that generation's
exact bytes/version. History retains the first failure, both reservations are
released, and both physical workspaces/container inventory are removed. The
failed attempt's public log catalog preserves its ready segment and incomplete
status; the accepted replacement's log status is complete. No first-attempt
output artifact becomes canonical.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxWorkerStorageOutageBoundsSpoolAndRecovers$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The initial actual race gate passed on 2026-10-18 in 47.31 seconds: failure sealed
after 39.41 seconds, observed spool 33,592,320 bytes and LOG/OUTPUT calls 5/3.
Evidence: `.local/verification/linux-vm-storage-outage.log`. This establishes the
named full-service outage and finite retry/spool behavior, not every mid-PUT,
multipart interruption or process-restart interleaving.
The final gate, including public failed-log history, complete replacement logs,
both reservation releases and strict capability checks, passed in 46.96 seconds.
Healthy noisy-log and actual ENOSPC regressions passed in 6.54 and 7.07 seconds;
tagged vet, formatting and diff checks passed. Evidence:
`.local/verification/linux-vm-storage-outage-final{,-vet}.log`.
