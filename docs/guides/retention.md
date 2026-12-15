# Retention and cleanup

Specification §13.5 requires project-configurable retention: 90 days for job
metadata, 30 days for successful artifacts, 7 days for failed-attempt artifacts,
and 24 hours for incomplete/orphan uploads after active work no longer references
them. Registered datasets survive until explicitly removed and unreferenced.

With object storage configured, the server schedules artifact and multipart retention every
minute by default. Project policy commands, tombstones, expiration responses, and
bounded deletion batches are implemented. Real-storage gates verify deletion/replay,
preservation of registered dataset bytes, and server restart recovery.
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
3. **Artifact cleanup loop.** Read bounded batches of eligible tombstones,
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
Explicit dataset removal and its cleanup executor are covered in R03o–R03p;
dataset cleanup scheduling is covered in R03q and metadata expiry remains open. Scheduled multipart
reconciliation is covered in R03j; completed-object cleanup is covered in R03m–R03n.

## Verified metadata foundation (R03b)

Migration 0024 adds the four project policy durations with the specification
defaults. Each accepts 1–315,360,000 seconds (ten years), rejecting zero/negative
durations and bounding interval arithmetic. The trusted
operator store action `SetRetentionPolicy` validates all fields and writes an
audit event in the same transaction. Direct-database operator commands are
documented below; there is no project policy HTTP endpoint.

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
The server schedules these tombstoning decisions with the deletion batches below.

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
Existing bearer grants last up to 60 seconds; the cleanup runner accounts for
this window before physically deleting bytes.
The download client preserves the typed 410 error and creates no destination file.

Race-enabled PostgreSQL/HTTP tests cover expiration before and during signing,
pending and acknowledged tombstones, validation bounds, project isolation, missing
identities, preserved history, and token revocation. Evidence:
`.local/verification/retention-read-{red,green,focused,api,vet,gate}.log`.

## Replayable artifact deletion batches (R03d)

`DeleteTombstonedArtifacts` accepts a bounded batch size (1–100) and an optional
artifact UUID cursor. Only pending tombstones at least two minutes old are eligible.
This allows existing 60-second public grants plus response-delivery margin to
expire; it does not guarantee completion of transfers already in progress.

Each pass has a 30-second deadline, with at most five seconds per storage deletion.
It releases database rows and connections before calling storage. Only successful
exact-version deletion and confirmed absence permit `deleted_at` acknowledgement.
Storage errors increment the failed count and leave durable pending records.
Database/cancellation errors return without claiming durable success.

The cursor advances past attempted failures, then wraps at the end of the scan.
The caller must retain the returned cursor between passes to keep a failing first
object from blocking later ones. Restarting from an empty cursor is safe; tombstones
retain all pending work. Concurrent processors can repeat exact-version deletion;
acknowledgement is idempotent and preserves its original timestamp. There is no
exclusive claim lease or network I/O inside a database transaction.

The disposable PostgreSQL/SeaweedFS gate registers and accepts a verified output,
overwrites its key with another version, and registers an actual tar dataset. It
checks the grant grace, commits deletion while losing acknowledgement, reconstructs
the adapter, and replays the pending identity. Full-byte verification proves the
replacement version and dataset survive; inventory proves only the target version
is removed and no delete marker is created. Accepted history and the expiration
response remain intact. Fixture-only timestamp adjustment exercises grace eligibility
without waiting two minutes; it never runs against a shared database.

PostgreSQL tests cover failure/cursor wrap, progress past a failed first target,
eight concurrent processors, bounded arguments, and cancellation after confirmed
deletion but before database acknowledgement. Evidence:
`.local/verification/retention-cleanup-{red,green,races,storage-final,store,vet,gate}.log`.
These batches are connected to periodic server scheduling below. Orphan/multipart
reconciliation are covered below. Physical dataset cleanup and metadata expiry
remain required work; explicit removal is covered in R03o.

## Periodic server scheduling (R03e)

`dispatch-server serve` enables artifact retention when object storage is
configured and its startup versioning check succeeds. Settings:

| Option | Default | Accepted values |
| --- | --- | --- |
| `--retention-interval` | `1m` | `0` to disable, otherwise `1s`–`24h` |
| `--retention-batch` | `100` | `1`–`100` artifacts per project or deletion batch |

The first pass runs after one interval, after TLS validation and listener startup.
Each pass scans up to ten projects and creates at most the configured batch size
of tombstones in each. A UUID cursor cycles through all projects, including disabled
projects, so disabling admission does not strand cleanup. The metadata phase has
a ten-second budget. Deletion gets its independent 30-second budget and retains its
artifact cursor across passes. A slow metadata phase cannot consume the deletion
budget; only one retention pass runs at a time.

Storage errors leave pending records for retry. Project errors advance that cursor
and retry after wrap. Restart starts scans from the beginning and recovers durable
pending identities. Multiple servers can repeat safe exact-version deletions.
The lease reaper runs independently. Shutdown cancels and joins both maintenance
tasks before closing their shared database pool. No storage configuration or a zero
interval means neither automatic tombstoning nor deletion. Disabling scheduling
does not revive an already tombstoned artifact.

JSON events report `artifact_retention_progress` counts, `artifact_cleanup_pending`
for failed storage attempts, and `artifact_retention_failed` with a `metadata` or
`deletion` stage. They omit raw backend/database errors, object keys, signed grants,
and credentials. Backlog metrics remain part of R04.

The executable-server PostgreSQL/controlled-storage gate verifies periodic
tombstoning, grace exclusion, failure logging, restart retry, and prompt cancellation
of an in-flight deletion. The SeaweedFS gate verifies real exact-version deletion
after server restart and preservation in unconfigured/disabled modes. Fixture-only
timestamp adjustment exercises the two-minute grace without waiting in tests.
Project cursor tests cover pagination, disabled projects, and argument bounds.
Evidence: `.local/verification/retention-server-{red,green,projects,storage,regression,listeners,vet,gate}.log`.

## Project policy commands (R03f)

Operators with `DISPATCH_DATABASE_URL` access can inspect or replace a project's
policy, including for a disabled project:

```sh
bin/dispatch-server project retention get --project research
bin/dispatch-server project retention set --project research \
  --job-seconds 7776000 --success-seconds 2592000 \
  --failure-seconds 604800 --orphan-seconds 86400
```

`set` requires all four integer periods in seconds, each 1–315,360,000 inclusive.
The example restores the specification defaults. A complete replacement avoids
implicitly resetting omitted values or merging against a stale read. Both commands
output `{projectId,project,policy}` JSON; `policy` contains `jobSeconds`,
`successfulArtifactSeconds`, `failedArtifactSeconds`, and `orphanUploadSeconds`.
These are server operator commands using direct database authority, not commands
authenticated by a project bearer token.

Updates commit the policy and `RETENTION_POLICY_UPDATED` audit event together,
serializing with expiry decisions. Shortening a period can expire more artifacts
on the next scan. Extending it protects artifacts not yet tombstoned, but never
revives existing tombstones. Concurrent replacements use the last committed policy;
the setter reports the policy it committed. Output delivery can fail after commit;
use `get` to confirm state before retrying. Each successful repeated `set` creates
another audit event. Commands have a 20-second budget and redact database failures.

Successful and other terminal-attempt artifact periods affect the running cleanup
loop. The orphan period controls scheduled multipart eligibility/aborts and
completed-object cleanup (R03h–R03n below). Explicit dataset removal is covered in
R03o–R03q; job metadata expiry remains pending.

PostgreSQL command tests verify defaults, both inclusive bounds, fresh-pool
persistence, disabled projects, isolation, exact audit counts, unknown projects,
output failures after commit, and rollback/redaction after an injected database
error. A failed-attempt artifact aged eight days stays available under a ten-day
policy, expires under seven days, and remains expired after extension to ten days.
Argument tests reject missing fields, invalid periods, and unsupported commands
before opening the database. Evidence:
`.local/verification/retention-operator-{red,integration-red,green,integration-green,regression,vet,gate}.log`.

## Backend multipart discovery (R03g)

The storage adapter now supports bounded discovery of backend uploads for one
declaration's exact object key. This covers the storage side of unknown
initialization outcomes: a successful backend create can lose its reply before
the server receives an upload ID to bind or abort. R03h establishes durable
eligibility from lifecycle state; storage execution remains a separate next slice.

`ListMultipartUploadsForKey` reads one prefix page of 1–16 entries, excludes
neighboring keys from its returned candidates, and returns an opaque key/upload
marker cursor. It neither aborts uploads nor infers references from a listing.
Caller deadlines, adapter permits, 30-second operation budgets, and bounded XML
reads apply. Lowered admission size caps do not block discovery.

Both markers are replayed exactly as supplied by storage; no ordering is inferred
from IDs or keys. AWS-style paired markers and the pinned SeaweedFS upload-only
markers are covered. Continue through neighbor-only pages when a cursor remains.
Malformed/truncated, repeated, duplicate, or oversized results return no partial
candidates. A complete scan is an observation, not a permanent guarantee that a
late initialization cannot appear; reconciliation still needs durable retry/rescan
and active-work/capability exclusion. See [multipart transfers](../design/multipart-uploads.md)
for the adapter contract and backend sources.

The real versioned-storage gate loses an initialization reply only after a
successful backend response, then finds the unbound upload through two-entry pages
with fresh adapters. It aborts that fixture and another abandoned upload while
preserving a same-key upload, a neighboring upload, and both completed versions
verified by full-byte checks. The gate passed in 0.65 seconds; this is correctness
evidence, not a benchmark. Unit tests cover marker variants, neighbor-only pages,
opaque ID order, input bounds, malformed inventory, cancellation, deadline while
queued, redacted backend errors, and no implicit retries. Evidence:
`.local/verification/retention-inventory-{red,green,markers,storage-verified,vet,gate}.log`.
Scheduled multipart reconciliation and completed-object cleanup are covered below.
Dataset removal and metadata expiry remain incomplete.

## Durable multipart abort eligibility (R03h)

Migration `0025` adds immutable `multipart_cleanup_tombstones`.
`TombstoneAbandonedMultipartUploads` creates at most 100 decisions per project
transaction, after an attempt has reached `SUCCEEDED`, `FAILED`, `LOST`, or
`CANCELLED` and its orphan retention period has elapsed. Missing or nonfinite
completion timestamps cannot authorize cleanup. A two-minute minimum after the
attempt ends protects short-lived grant delivery under shorter policies; it does
not guarantee that an in-flight backend initialization has finished.

Each decision freezes the declaration's upload identity, any bound backend upload
ID, the selected policy, and completion/expiry timestamps. The declaration's object
key and initialization UUID remain immutable. Database guards recheck eligibility
under ownership, policy, and binding locks. Policy updates serialize with decisions;
extending a policy protects undecided uploads but cannot replace an existing
snapshot. An unbound declaration cannot acquire a winning binding after sealing.
Downgrade refuses to erase populated cleanup state.

An ended attempt may become eligible while its job retries: the replacement uses
a separate immutable upload key and remains protected. These decisions authorize
multipart abort only. They neither tombstone nor delete completed versions, expire
accepted artifacts, nor include registered datasets or single-part declarations.

The eligibility action performs no storage I/O. R03i below implements the executor;
connecting it to the server maintenance loop remains pending. Focused
race-enabled PostgreSQL tests cover real terminal transitions, active/replacement
protection, short policies, immutable snapshots, invalid timestamps, concurrent
policy/binding changes, project isolation, bounded batches, and migration replay.
Evidence: `.local/verification/retention-multipart-policy-{fixed,complete,regression,vet,gate}.log`.

## Replayable multipart cleanup (R03i)

`ReconcileMultipartCleanup` executes abort-only cleanup for sealed declarations.
Migration `0026` stores each declaration's backend inventory markers and revision,
plus pending backend upload IDs and their confirmation/attempt timestamps. A bound
backend ID is seeded even if listing fails. Unknown IDs discovered by listing are
committed with cursor progress before any abort request. Completed object versions
never enter this executor.

Each batch visits 1–100 declarations, reads at most one 16-entry inventory page per
visit, and attempts at most 16 pending aborts per declaration. A batch has a
30-second budget; individual list/abort calls have five seconds. No transaction or
pooled connection remains held during storage I/O. The caller's declaration cursor
advances across faults and wraps at the end. Pending IDs rotate by their last
attempt time so early failures cannot starve later candidates.

Concurrent scans use revision comparison to reject stale cursor/candidate writes.
Abort confirmation also requires the observed candidate revision: rediscovery
during an in-flight abort reopens work that the older response cannot acknowledge.
Failures and lost database replies leave the exact backend identity replayable.
An abort must confirm absence or an empty part inventory through the adapter.

Finishing an inventory resets its markers and schedules another scan after one
minute. Empty scans also repeat, since an initialization or part write may finish
late. The runner does not declare a permanently complete inventory. Restart uses
durable markers and pending IDs; concurrent runners may repeat safe scoped aborts.
Downgrade refuses to discard any scan or abort progress.

The real SeaweedFS/PostgreSQL gate discovers 18 abandoned IDs, resumes past aborted
continuation IDs, recovers replies lost after confirmed aborts, and rescans a late
byte-bearing upload. All 19 are confirmed absent. A live replacement's part, a
neighboring upload's part, and two completed same-key versions survive full checks.
The existing registered-dataset and exact-version cleanup gate also passes. Focused
tests cover cursor/revision races, cancellation, durable replay, bounds, failure
rotation, exact-key scope, and migration preservation. Evidence:
`.local/verification/retention-multipart-executor-{red,green,races,storage-verified,regression,vet,gate}.log`.

The executor is scheduled by `dispatch-server serve` as described below.
Completed-object orphan cleanup is covered in R03m–R03n. Dataset removal and metadata
expiry remain open; this does not complete R03 or v0.1.

## Scheduled multipart cleanup (R03j)

Configured object storage now enables a separate multipart maintenance loop using
the existing `--retention-interval` and `--retention-batch` settings. The default
interval is one minute; zero disables all retention maintenance.
Each loop waits one interval before its first pass. Startup validates storage,
listeners, and TLS before scheduling. Missing storage leaves cleanup catalogs alone.

Each multipart pass visits up to ten projects with a stable UUID cursor, including
disabled projects, and seals at most the configured batch size per project. This
metadata phase has ten seconds. Reconciliation then gets its own 30-second budget
and declaration cursor, preserving durable backend scan positions and abort work
across restart. The batch flag limits declarations separately from artifact
deletions; each declaration retains the executor's 16-entry/16-abort visit limits.

Artifact deletion, multipart reconciliation, completed-object cleanup, and lease
recovery run independently.
They share the bounded storage adapter/database pool rather than opening unbounded
parallel requests. Shutdown cancels and joins all maintenance loops before pool
closure. Multipart logs report stage/count fields only: no object keys, backend
IDs, signed URLs, credentials, or backend/database diagnostics.

The controlled executable-server gate verifies automatic eligibility, failed abort
retry, restart, log redaction, and cancellation during a blocked abort. The real
SeaweedFS/server gate discovers an unbound initialization, persists failed abort
work, resumes it after restart, and reclaims a late initialization on rescan.
Unconfigured storage and disabled scheduling preserve catalog state and uploads.
The one-minute rescan delay is aged only in the disposable fixture. Project tests
verify a 13-project scan, cursor wrap, and disabled-project eligibility. The existing
real artifact cleanup gate and HTTP/mTLS startup regressions also pass. Evidence:
`.local/verification/retention-multipart-server-{red,green,storage-fixed,storage-regression,regression,listeners,vet,gate}.log`.

## Completed-version discovery (R03k)

The storage adapter can inventory data versions for one immutable upload key in
pages of at most 16 combined data versions and delete markers. Each call performs
one request under the adapter's shared concurrency limit and 30-second budget,
honors earlier cancellation, and keeps the existing 64 KiB XML limit. Discovery
works independently of a reduced upload-size admission cap.

Prefix listings can include neighboring keys. Only exact-key data versions are
returned. Delete markers count toward the page bound and continuation but are
never deletion candidates. Opaque key/version markers are replayed unchanged;
marker-only and neighbor-only pages do not falsely end a scan. Malformed,
oversized, duplicate, null data-version, and unchanged-continuation responses fail
without exposing partial candidates. Diagnostics redact keys and versions.

This follows the [S3 version-listing contract](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html)
and is tested against [SeaweedFS 4.47](https://github.com/seaweedfs/seaweedfs/blob/4.47/weed/s3api/s3api_object_versioning.go).
The adapter does not infer XML ordering from the SDK's separate data/marker arrays
or require a continuation position to appear among returned entries. A position
identifying the first unreturned entry may appear on the following page.

The real backend gate inventories 18 data versions across interleaved delete
markers with four-entry pages. Full SHA-256 verification confirms all 18 versions
and a neighboring object remain unchanged; all four delete markers also remain.
Race-enabled adapter regressions, integration-tagged vet, and the repository gate
cover the slice. Evidence:
`.local/verification/retention-version-inventory-{red,green,marker-red,storage-final,regression-final,vet-final,gate-final}.log`.

Inventory alone is not deletion authorization. R03l–R03n bind discovery to durable
retention decisions, reference protection, and scheduled replayable deletion.
Dataset removal, metadata expiry, R03, and v0.1 remain incomplete.

## Completed-upload retention authority (R03l)

Migration `0027` adds an immutable seal for each ended attempt's artifact upload
key. Single-part and multipart keys become eligible after the configured orphan
period from the attempt's finite completion time, with the same two-minute grant
delivery floor used for multipart aborts. Active attempts and unexpired policies
cannot be sealed. A retry's separate upload keys remain protected, and disabled
projects can still reclaim old work.

Sealing locks the job, attempt, policy, and declaration before freezing the exact
version already verified for that upload, if any. A database publication guard
uses the same ownership lock order: publication wins first and is excluded from
orphan cleanup, or sealing wins and rejects later publication. An in-flight API
verifier still returns the existing terminal decision after the attempt ends.
The verified-version exclusion survives later removal of artifact metadata and
does not shorten normal successful/failed artifact retention or expire reads.

Per-version tombstones bind the sealed declaration's generated key and an explicit
immutable version. Candidate batches contain 1–100 versions, exclude the frozen
verified version, and deduplicate both incoming and already recorded targets.
Upload-sealing batches also contain 1–100 decisions. Policy extension does not
rewrite sealed evidence. Database triggers reject active/early/corrupt-clock seals,
verified-version candidates, target mutation, pending-record deletion, and reversal
of a confirmed deletion acknowledgement. Populated seals prevent downgrade.
Registered dataset keys use a separate namespace and cannot enter these catalogs.

Race-enabled PostgreSQL tests cover all terminal outcomes, single/multipart keys,
late verification, direct publication races, frozen exclusions after metadata
removal, policy races, short-policy floors, malformed clocks, bounded concurrent
batches, disabled projects, live replacements, dataset exclusion, migration replay,
and downgrade refusal. Evidence:
`.local/verification/retention-orphan-policy-{red,green,races,complete,race-final,regression,vet,gate}.log`.

R03m adds the replayable executor below; R03n schedules it to reclaim abandoned
completed objects automatically when storage and retention are enabled.

## Completed-object orphan cleanup executor (R03m)

Migration `0028` persists inventory positions and revisions per sealed upload,
plus deletion retry times per exact version. Each batch visits 1–100 sealed keys
under a 30-second budget. Each visit seeds at most 16 known verification/completion
versions, inventories one page of at most 16 entries, and attempts at most 16
deletions. Individual storage calls have five seconds. Storage I/O holds neither
a transaction nor a pooled database connection.

Candidate versions and the next opaque inventory position commit together before
deletion. Compare-and-swap discards stale pages. Database inserts use a consistent
unique-key order without changing storage positions. Listing outages do not block
deletion of already recorded or metadata-known targets. Failed deletions rotate
by last attempt; only confirmed exact-version absence sets `deleted_at`. Lost
replies and cancellation preserve pending work for safe replay, including with a
fresh adapter. Completed scans reset and repeat after one minute to find late
completed uploads. Populated progress prevents downgrade.

Race-enabled PostgreSQL coverage includes restart, cancellation, stale/unscoped
pages, failure rotation, overlapping discovery/deletion, one-connection pools,
and migration preservation. The real backend gate reclaims 18 unreferenced data
versions, one stored multipart completion, and a late version after injected
deletion reply loss. Exact SHA-256 verification preserves the verified artifact,
registered dataset, live replacement, and neighboring object; all four delete
markers remain. Evidence:
`.local/verification/retention-orphan-executor-{green,races,order-red,order-green,storage,regression,vet,gate}.log`.

R03n schedules this executor as described below. Dataset removal, metadata expiry,
and broader release gates remain open; R03 and v0.1 are incomplete.

## Scheduled completed-upload orphan cleanup (R03n)

Configured storage enables a third retention loop after listener and TLS
validation. It shares `--retention-interval` (default one minute) and
`--retention-batch` (default 100) with artifact and multipart cleanup. Zero disables
all three; missing storage seals no cleanup decisions. The first pass waits one
interval. Each domain has independent project/work cursors and storage budgets.

An orphan pass visits at most ten projects, including disabled projects, within
ten seconds and seals up to the configured batch per project. Reconciliation then
gets its own 30-second budget and processes up to the configured number of sealed
declarations with the executor's per-key limits. Pending versions and inventory
positions survive process restart. Shutdown cancels and joins every loop before
closing the shared pool. Logs contain stages/counts without keys, versions,
capabilities, credentials, or private storage/database diagnostics.

The controlled server gate covers automatic eligibility, failed deletion retry,
restart, redacted logs, and cancellation during blocked deletion. A 13-project
test covers disabled projects, bounded pagination, and cursor wrap. The real server
gate resumes a persisted inventory position and pending deletions after storage
failure, reclaims a late completed version after restart, and preserves verified
and neighboring bytes. Unconfigured and disabled modes preserve all fixture bytes.
The existing real artifact and multipart server gates cover coexistence. Evidence:
`.local/verification/retention-orphan-server-{red,green,regression,storage-fixed,vet,gate}.log`.

## Explicit dataset removal and reference protection (R03o)

An operator can remove an unreferenced registered dataset with
`dispatch dataset remove <dataset-id> [--json]` or `DELETE /v1/datasets/{id}`.
Migration `0029` records an irreversible removal timestamp and a nullable physical
deletion acknowledgement. Repeating removal returns the original timestamp and
does not duplicate the audit event. Dataset names and immutable registration
identity remain reserved. R03o records intent; R03p adds exact-version deletion
and R03q schedules it below.

Any retained job input blocks removal with `409 DATASET_IN_USE`, including terminal
history needed for retries. There is no force mode. Removal locks the dataset
against input admission; database triggers enforce both directions even when a
job or sweep resolved inputs earlier. These dependency writes require read-committed
isolation so a check after a lock wait sees the other writer's committed state.
Higher isolation levels fail closed rather than use a stale snapshot.

Removed datasets return `410 DATASET_REMOVED` during resolution, registration
replay, and upload-grant replay. Grant issuance rechecks after signing to detect
removal during storage I/O. Existing signed capabilities still require a grace
period in the physical cleanup executor below. Stale job and sweep admission
rolls back all children and idempotency claims. Operator authorization is checked
and held through removal; cross-project IDs remain inaccessible.

Race-enabled PostgreSQL tests cover both actual lock/commit orders, stale snapshots,
replay, audit counts, reference preservation, migration preservation, and downgrade
refusal. HTTP/CLI tests cover scoped roles, empty-body/query contracts, stable
replays, pending cleanup output, and removal during signing. Full store/API race
suites, integration vet, `make test lint smoke`, and real dataset registration
passed. Evidence:
`.local/verification/retention-dataset-removal-{regression,gate,vet,storage,sweep}.log`.

R03p–R03q add exact-version dataset deletion and server scheduling below. Metadata
expiry and broader release gates remain open; R03 and v0.1 are incomplete.

## Removed dataset cleanup executor (R03p)

`DeleteRemovedDatasets` reclaims only the registered exact object version of an
explicitly removed, unreferenced dataset. It uses the existing confirmed-absence
storage adapter. The two-minute grace covers public 60-second grants and response
delivery margin; fresh removals remain untouched. Removed names and registrations
remain reserved after deletion. Other versions at dataset keys, including
unregistered uploads, are outside this executor's authority.

Each batch accepts 1–100 targets and a canonical UUID cursor, has a 30-second
budget, and caps each storage operation at five seconds. Pending identities are
loaded and the database connection released before storage I/O. Failure advances
the scan so later datasets receive service; scan completion wraps the cursor.
Disabled projects remain eligible because their committed removal authority
survives disablement. Concurrent callers may repeat an exact deletion safely.

Only confirmed exact-version absence sets `deleted_at`. Uncertain storage replies,
cancelled database acknowledgements, and restart leave the same identity pending.
Repeated operator removal reports the confirmed timestamp once reclamation
finishes. Neither deletion nor its acknowledgement permits new dataset bindings.

Race-enabled PostgreSQL tests cover grace, failure rotation, disabled projects,
concurrent acknowledgements through a one-connection pool, lost acknowledgement,
restart, and argument limits. The real backend gate confirms deletion before
injecting reply loss, then resumes with a fresh adapter. It proves exact-version
absence while verifying retained referenced/unreferenced datasets, a later
same-key version, neighboring bytes, and retained input history. No delete marker
is added. Evidence:
`.local/verification/retention-dataset-cleanup-{red,green,storage,regression,vet,gate}.log`.

R03q schedules this executor below. Metadata expiry, unregistered dataset upload
cleanup, and broader release gates remain open; R03 and v0.1 are incomplete.

## Scheduled removed-dataset cleanup (R03q)

Configured storage and nonzero `--retention-interval` enable a fourth independent
cleanup loop after listener/TLS validation. The default interval is one minute;
the first pass waits one interval. `--retention-batch` limits each pass to 1–100
removed datasets, with its own cursor and the executor's 30-second batch/five-second
storage budgets. No eligibility scan is needed because operator removal already
commits authority. Disabled projects retain that authority. Zero interval or
missing storage disables all four domains; shutdown cancels and joins every loop
before the shared pool closes.

Failures remain pending for cursor wrap or restart. Logs contain only stages and
counts, never keys, versions, capabilities, credentials, or private diagnostics.
Physical cleanup deletes only registered versions. Other versions at dataset
keys remain outside this domain.

The executable-server test reproduced the missing loop before implementation.
It now passes grace, failed deletion, restart, blocked-storage cancellation, and
redacted logs. All four controlled retention domains passed together. The real
server gate preserves bytes with unconfigured/disabled retention, resumes pending
work after storage failure and restart, cleans a disabled project's removed
registration, and preserves an unremoved dataset and a later same-key version
without adding delete markers. All four real storage domains passed together.
Evidence:
`.local/verification/retention-dataset-server-{red,green,storage,lifecycle,vet,gate}.log`.

Metadata expiry, unregistered dataset upload cleanup, and broader release gates
remain open; R03 and v0.1 are incomplete.

## Dataset upload orphan eligibility and fencing (R03r)

Migration `0030` establishes cleanup authority for old dataset upload declarations,
including abandoned keys and extra versions at registered keys. The store sealing
action uses the project's orphan policy (default 24 hours), measured from the
immutable declaration clock, with a minimum eligibility age of two minutes. Fresh,
future, and nonfinite clocks cannot qualify. Each batch handles 1–100 declarations,
skips locked rows, and bounds database work to ten seconds with a five-second lock
timeout. Disabled projects remain eligible.

Sealing freezes the exact registered version as a permanent exclusion. An
unregistered key freezes a null exclusion and cannot later acquire a registration.
Project then upload ownership locks serialize both commit orders; read-committed
guards reject stale-snapshot dependency writes. Triggers also protect direct
database inserts. Project policy updates serialize with eligibility, and populated
seals cannot be changed or downgraded away.

Old declarations can still receive replayed grants before sealing. Therefore a
new, separate two-minute grace begins at seal time, even if the declaration is
much older. All subsequent write-grant replays return `DATASET_UPLOAD_EXPIRED`,
including when sealing commits during signing. Late unregistered completion
returns the same error. Registered completion replay and name-based job admission
remain available; explicit removal still takes precedence. The CLI's grant-first
upload recovery cannot resume a sealed session.

Race-enabled PostgreSQL tests verify both actual registration/sealing lock waits,
stale-snapshot rejection, concurrent bounded batches, short policies, invalid and
forged clocks, verification races, immutable exclusions, and migration preservation.
HTTP tests prove expiry before/during signing leaks no grant and sealed completion
does not perform verification. Existing real registration and explicitly removed
dataset cleanup gates remain compatible. Evidence:
`.local/verification/retention-dataset-orphan-policy-{red,green,races,bounds,regression,storage,vet,gate}.log`.

This slice records authority and fences publication. It performs no dataset orphan
inventory or storage deletion and is not yet scheduled. Those steps, metadata
expiry, and broader release gates remain open; R03 and v0.1 are incomplete.


## Dataset orphan inventory and deletion (R03s)

`ReconcileDatasetOrphanCleanup` consumes R03r seals after their separate two-minute
post-seal grace. It accepts 1–100 declarations per batch with a 30-second overall
budget. Each key receives at most one 16-entry inventory page and 16 pending
exact-version deletion attempts, each with a five-second storage deadline. Database
connections are released before storage I/O.

Migration `0031` persists opaque scan markers, revisions, and candidate versions.
Candidates and continuation commit together under a revision compare-and-swap;
stale responses cannot introduce targets or rewind discovery. The shared artifact
and dataset page validator rejects foreign keys, malformed markers, duplicate or
invalid versions, and nonadvancing continuations. SQL insertion independently
rejects the frozen registered version and unelapsed grace. Neighboring keys and
delete markers are outside deletion authority.

Confirmed exact-version absence acknowledges a candidate. Lost storage or database
replies leave replayable work, and concurrent acknowledgements count success once.
Attempts rotate by last-attempt time, including during inventory outages, so one
failed version cannot starve later targets. Finished scans reset their markers and
rescan after one minute to discover late writes. Durable progress prevents unsafe
downgrade; registered dataset replay and admission remain available.

Race-enabled PostgreSQL tests cover cancellation, restart, single-connection I/O,
concurrent pages/acknowledgements, invalid inventory, failure rotation, and migration
preservation. The real storage gate physically deletes abandoned/extra versions,
injects lost replies after deletion, reconstructs the adapter, resumes pagination,
and discovers a late version. It proves exact absence while preserving registered
bytes, fresh uploads, neighbors, and four real delete markers. The existing artifact
orphan real-storage gate passes alongside it. Evidence:
`.local/verification/retention-dataset-orphan-executor-{red,green,races,storage,regression,vet,gate}.log`.

R03t schedules this executor below. Metadata expiry and broader release gates
remain open; R03 and v0.1 are incomplete.


## Scheduled dataset orphan cleanup (R03t)

Configured storage and nonzero `--retention-interval` enable a fifth independent
maintenance loop after listener/TLS validation. The existing default one-minute
interval and `--retention-batch` (1–100, default 100) apply. Missing storage or zero
interval performs neither dataset sealing nor cleanup. Shutdown cancels and joins
the loop before pool closure.

Eligibility visits at most ten projects per pass with its own ten-second budget
and project cursor, including disabled projects. Within each project it seals at
most the configured batch of old declarations. Durable deletion receives its own
30-second budget and upload cursor even when eligibility fails. Executor limits,
post-seal grace, registered-version exclusions, fair retries, and one-minute rescans
remain unchanged. Other cleanup domains and lease recovery have separate loops.

Logs expose only stages/counts: `dataset_orphan_retention_failed`,
`dataset_orphan_cleanup_pending`, and `dataset_orphan_retention_progress`. Object
keys, versions, credentials, and private backend diagnostics stay out of logs.

Executable-server tests verify actual automatic sealing, grace, failed deletion,
restart, blocked-I/O cancellation, redacted logs, and project cursor wrap. Real
storage tests preserve bytes/catalogs in disabled and unconfigured modes, resume
pending versions and pagination after restart, and reclaim abandoned and late
versions even for disabled projects. Exact-version absence is checked directly;
registered content, a fresh dataset, neighboring bytes, and real delete markers
remain intact. All five controlled and real storage cleanup domains pass together.
Evidence: `.local/verification/retention-dataset-orphan-server-{red,green,controlled,storage,storage-final,lifecycle,vet,gate}.log`.

Metadata expiry and broader release gates remain open; R03 and v0.1 are incomplete.


## Job metadata expiry, recovery, and compaction (R03u–R03aa)

[Job metadata retention](../design/job-metadata-retention.md) now has a database-owned terminal
clock. It starts when a job becomes terminal, stays NULL during automatic retries,
and survives replay unchanged. Legacy terminal history receives a conservative
upgrade-time backfill; later finite evidence is preserved. Migration `0033` adds
immutable standalone/whole-sweep eligibility seals, a 24-hour retry minimum, and
new-retry fencing. Artifact deletion must be acknowledged before sealing. An
already admitted retry remains replayable while its result is live; a new retry
from a sealed source returns `410 METADATA_EXPIRED`. Public point reads and matching
submission/result replays now return scoped expired responses; changed hashes
retain `409` conflicts. Listings skip expired rows and retain cursor continuation.
Multi-query histories use consistent snapshots, and downloads recheck expiry after
signing. The server schedules bounded sealing and compaction as described below;
broader v0.1 release gates remain open.

Worker completion replay also honors metadata expiry: matching saved evidence
returns `ALREADY_TERMINAL` with its retained state and no manifest. Changed
completion UUIDs/digests still conflict, and quarantined capacity remains held for
physical reconciliation. Assignment replay already rejects terminal authority
before parsing an execution spec. The Rust journal accepts the existing terminal
response without re-execution.

Migration `0034` and `CompactJobMetadata` reclaim sealed payloads in resumable
transactions, processing at most 100 variable history rows plus fixed job/input
work. Immutable job and scope receipts certify completion. Job specs, both
accepted-manifest copies, other completion manifests, events, log ranges/gaps,
queue diagnostics, and sweep templates are cleared; input references are released
without dropping a live retry's independent bindings. Identity, hashes, outcomes,
storage targets, and cleanup authority remain. Database guards reject late payload
writes and preserve canonical manifest equality. Public HTTP/CLI and worker mTLS
recovery tests also run after compaction. This is logical reclamation; PostgreSQL
vacuum and MVCC determine space reuse.

The metadata loop shares the configured retention interval/batch and starts only
with configured storage and a positive interval, after valid listener startup.
Separate UUID cursors page through at most 100 job identities each; disabled
projects remain included. Sealing has a ten-second budget and compaction its own
30-second budget, even when sealing fails. Cursors advance through visited rows
and wrap, while database seals and receipts preserve progress across restart.
Cancellation interrupts database waits and shutdown joins the loop. Stage/count
logs exclude private identities, payloads, credentials, and diagnostics. See
[metadata retention](../design/job-metadata-retention.md#automatic-maintenance-r03aa) for the
operator contract and verification evidence.
