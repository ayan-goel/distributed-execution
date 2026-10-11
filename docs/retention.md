# Retention and cleanup

Specification §13.5 requires project-configurable retention: 90 days for job
metadata, 30 days for successful artifacts, 7 days for failed-attempt artifacts,
and 24 hours for incomplete/orphan uploads after active work no longer references
them. Registered datasets survive until explicitly removed and unreferenced.

No automatic retention process is enabled yet. The implementation is divided into
verified slices below; storage operations alone do not establish safe eligibility.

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
Project policies, tombstone persistence, reference checks, dataset removal,
metadata expiry, and automatic artifact/multipart cleanup remain unimplemented.
