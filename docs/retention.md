# Retention and cleanup

Specification §13.5 requires project-configurable retention: 90 days for job
metadata, 30 days for successful artifacts, 7 days for failed-attempt artifacts,
and 24 hours for incomplete/orphan uploads after active work no longer references
them. Registered datasets survive until explicitly removed and unreferenced.

No automatic retention process is enabled yet. Exact-version storage deletion and
project policy/artifact tombstones are implemented and verified independently.
Download endpoints recognize committed tombstones and return explicit expiration.
The sequence below tracks the remaining lifecycle work.

## Implementation sequence

1. **Exact-version deletion adapter.** Require a validated key and non-null
   version, perform a scoped deletion, then confirm that exact version is absent.
   Verify replay after a lost reply, preserve other versions of the same key, and
   reject ambiguous storage failures. Use only a disposable backend for tests.
2. **Project policy and durable tombstones.** Add validated policy defaults and
   durable cleanup records. Eligibility must come from database references and
   lifecycle state, with transaction-time exclusion of active work and datasets.
   Verify migrations, rollback, policy boundaries, and concurrent publication.
3. **Artifact cleanup loop.** Claim bounded batches of eligible tombstones,
   delete their exact versions outside transactions, and acknowledge progress
   durably. Read/download APIs must expose expiration rather than fall back to a
   newer version. Verify worker restarts, failed deletion, and lost acknowledgements.
4. **Multipart and orphan reconciliation.** Abort only abandoned backend uploads
   after capabilities/active work are excluded. Resolve unknown initialization or
   binding outcomes without deleting the winning identity. Verify in-flight part
   races, replay, completed versions, and registered dataset preservation.
5. **Metadata expiry and operator controls.** Wire project configuration and the
   server lifecycle, retaining idempotency claims for their documented retry
   horizon and job retention period. Verify accepted and historical reads,
   retention changes, and one complete real-storage cleanup cycle.

Each slice includes focused regression evidence, repository checks, documentation,
and a local commit before the next begins. R03 remains open until all lifecycle
requirements and active-work/dataset preservation gates pass.

## Storage contract

Deletion must use the immutable version saved in a cleanup tombstone. A key-only
delete can create a delete marker instead of removing the intended version; it
cannot implement this protocol. The adapter does not decide whether an artifact
is eligible, infer references from storage listings, or bypass storage retention
locks. Lowering an upload-size admission cap must not strand old versions.

Source: [S3 DeleteObject version semantics](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html).

## Verified storage foundation (R03a)

`objectstore.Store.DeleteVersion` requires a validated key and non-null immutable
version. It deletes that specific version and confirms absence with an exact
version HEAD under the same bounded operation budget. Unknown replies, permission
failures, storage outages, mismatched response versions, and an unexpectedly
present version remain errors; the caller must retain its tombstone for retry.
It uses explicit configured credentials and never requests governance-lock bypass.
There is no key-only or latest-version fallback and no automatic SDK retry.

Focused tests verify identity rejection before I/O, cancellation/deadlines,
confirmed absence, unchanged objects, and uncertain/error responses. The disposable
SeaweedFS gate loses a reply after deletion commits, reconstructs the adapter with
a lower upload-size cap, and repeats the deletion. Inventory and full-byte checks
prove only the target version is gone, both other versions survive, and no delete
marker was created. Fault injection requires and records a successful DELETE
response before discarding it. The final real gate passed in 2.30 seconds with race detection;
timing is fixture evidence, not a cleanup-throughput benchmark.

Run the storage gate from the checkout root:

```sh
sh scripts/test-objectstore.sh .tools/go/bin/go test -race -tags integration \
  ./internal/objectstore -run '^TestRealVersionedStorage' -count=1 -v
```

Evidence: `.local/verification/retention-delete-{red,green,storage-final,vet,gate}.log`.
Dataset removal, metadata expiry, orphan reconciliation, and automatic
artifact/multipart cleanup remain unimplemented.

## Verified metadata foundation (R03b)

Migration 0024 adds the four project policy durations with the specification
defaults. Each accepts 1–315,360,000 seconds (ten years), rejecting zero/negative
durations and bounding interval arithmetic. The trusted
operator store action `SetRetentionPolicy` validates all fields and writes an
audit event in the same transaction. HTTP/CLI configuration is not wired yet.

`TombstoneExpiredArtifacts` selects at most 100 verified artifacts in one project.
Both the job and attempt must be terminal; an old artifact on a retry-wait or live
replacement job stays protected. Successful attempts use the successful-artifact
duration, and FAILED/LOST/CANCELLED attempts use the failed-artifact duration, measured
from `finished_at`. Missing or nonfinite finish times are excluded. Storage listing
absence is never eligibility evidence. Registered datasets live in a separate
catalog and cannot enter the artifact tombstone table.

The insertion trigger locks the job, attempt, and project policy before rechecking
state and expiry with database wall time. Policy updates and batch creation use
the existing bounded lifecycle transaction lock; no storage I/O runs under it.
Each tombstone references the immutable artifact and upload declaration, retaining
its exact key/version, selected duration, expiry, and creation time. Pending records
cannot be erased or rebound. Deletion acknowledgement may be recorded once;
completed records can later be removed with expired metadata. Policy changes
affect future decisions and do not revoke an existing tombstone.

Downgrade refuses existing tombstones or nondefault policies. The migration gate
verifies that an upgrade preserves live attempt authority and verified artifact
identity. PostgreSQL race tests cover concurrent tombstoning, policy extension,
live retry protection, dataset catalog preservation, and rejection of a late
verifier after terminal completion. These tests exercise metadata behavior with
fixture object versions; they do not establish a complete storage cleanup cycle.

Evidence: `.local/verification/retention-policy-{red,green,migration,races,store,gate}.log`.
The server does not yet schedule batches or delete tombstoned artifacts.

## Expiration-aware downloads (R03c)

Accepted-result and log-page endpoints return HTTP 410 `ARTIFACT_EXPIRED` with
`retryable=false` when any artifact in the requested response has a tombstone.
Pending deletion and acknowledged deletion have the same read behavior; extending
a policy does not revive an expired identity. Foreign jobs/attempts remain 404.
Job and attempt inspection retain their history and accepted result metadata.

Each endpoint checks the scoped artifact identities before signing, then checks
again after signing and reauthentication. A tombstone committed during signing
suppresses the entire response's capabilities. No database lock spans signing.
Empty pages still work without a signer. Expired pages return 410 even when object
storage is unconfigured. Log pages never silently omit expired ranges.

The final check is a database snapshot, not revocation of already issued URLs.
Existing bearer grants last up to 60 seconds; the cleanup runner must account for
this window before physically deleting bytes. That runner is not enabled yet.
The download client preserves the typed 410 error and creates no destination file.

Race-enabled PostgreSQL/HTTP tests cover expiration before and during signing,
pending and acknowledged tombstones, validation bounds, project isolation, missing
identities, preserved history, and token revocation. Evidence:
`.local/verification/retention-read-{red,green,focused,api,vet,gate}.log`.
