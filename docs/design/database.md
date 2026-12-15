# PostgreSQL ownership foundation

## Schema and migration tests (D03a)

`migrations/0001_core.up.sql` defines projects, workers, historical worker sessions,
jobs, attempts, reservations, events, submission keys, and acquisition request keys.
UUIDs identify entities. UTC instants use `timestamptz`; database `clock_timestamp()`
is the time source. Resource fields are integer quantities with positive checks.

The database enforces:

- One active attempt per job with a partial unique index, and unique attempt numbers.
- Job pointers reference attempts belonging to that same job through composite keys.
- Attempt sessions belong to the correct worker. Session history survives a restart.
- At commit, current ownership agrees with the active attempt, its reservation,
  requested resources, and the attempt counter. Deferred triggers allow atomic
  insertion/update of mutually referencing rows without exposing an incomplete owner.
- A successful job references a successful attempt and a non-null accepted manifest.
- Job execution specifications and terminal outcomes are immutable. Attempt identity
  and terminal outcome cannot be rewritten; cleanup status can still be reconciled.

These constraints are a backstop. They do not yet implement authorization, lease
expiry, placement, sum-of-reservations capacity checks, or allowed transition order.
Those require the transaction operations and race tests in subsequent slices.
Artifact, dataset, and sweep tables appear in later migrations.

## Verification command

```sh
make integration
```

This starts a uniquely named disposable PostgreSQL 17.11 container using a pinned
image digest, no published ports, and no persistent volume. The script removes only
that test container on exit. Its trust authentication is confined to this isolated
test instance; it is not a deployment authentication configuration.

The suite applies all migrations in order, tests legal assignment and failure
transactions plus forbidden ownership/identity updates, rolls migrations back in
reverse order, asserts that no application tables remain, reapplies them, and reruns
the constraints. This verifies fresh installation and rollback/reapply; upgrades
between released schema versions need additional fixtures when such versions exist.

The image starts a temporary socket-only server during initialization. Readiness
checks use TCP to wait for the final server and avoid a startup race.

## Transaction discipline for subsequent operations

Assignment, cancellation, expiry, completion, and session fencing must acquire the
cluster transaction advisory lock, then jobs in sorted UUID order, then attempts,
then worker/project accounting rows. Lease renewal locks only job/attempt and never
subsequently asks for the cluster lock. Evaluate expiry with fresh DB wall time
after acquiring row locks. No external RPC or object verification occurs while these
locks are held. Configure finite statement/lock timeouts and retry by operation ID.

## Migration runner (D03b)

`store.Migrate` embeds ordered SQL in the server build. One database transaction
acquires a dedicated migration advisory lock, checks recorded SHA-256 checksums,
then applies the pending suffix and records it. A failure rolls back its DDL and
history updates together. Unknown database versions, modified applied files, or
gaps in migration history are errors. No rollback runs automatically.

The runner uses a 5-second lock timeout and 15-second per-statement timeout. Migration
SQL must remain bounded; large backfills require separately planned maintenance.
Its pgx dependency is pinned in `go.mod`/`go.sum`.

`scripts/test-store.sh` adds an isolated PostgreSQL instance on a random loopback
port with a development-only password. Go integration tests are explicitly selected
with the `integration` build tag, require `DISPATCH_TEST_DATABASE_URL`, and allocate
fresh schemas. Ordinary unit tests never silently substitute mocks for this gate.
The migration tests cover eight concurrent callers, checksum drift, rollback after
partial DDL, incremental upgrade, and rejection of an older binary against new state.

## References

- [PostgreSQL constraints](https://www.postgresql.org/docs/17/ddl-constraints.html)
- [PostgreSQL explicit locking](https://www.postgresql.org/docs/17/explicit-locking.html)

## Atomic submission (D05a)

`SubmitJob` accepts an already-resolved, validated job plus the original normalized
request hash. The project row is shared-locked while checking enabled status and
single-job CPU/memory quotas. Inserting a project/endpoint/key claim uses PostgreSQL
uniqueness to serialize conflicting requests. The winning request inserts the job
and `SUBMITTED` event in the same transaction. A losing identical request reads the
existing job; a different request hash returns `ErrConflict`.

`LookupSubmission` supports checking durable state before doing external registry
work, so retrying a lost response need not depend on registry availability. Callers
must authenticate and authorize the project before using either operation.

Queue insertion requires a SHA-256-pinned image and a registered binding for
every dataset input. It does not itself contact registries or object storage.
The HTTP API resolves images and project-owned datasets before calling it; the
transaction rechecks each dataset's project and name before committing.

The real-database suite sends 100 concurrent same-key submissions and asserts one
job/key/event, verifies request-vs-execution hashes, and injects a failure at the event
write to prove transaction rollback leaves no partial admission.

## Artifact declarations (D11b)

Migration 0009 adds immutable upload declarations, generated attempt-specific object
keys, and composite project/attempt authority foreign keys. See
[artifact upload transactions](artifact-uploads.md) for replay, locking, budget,
rollback, and populated-upgrade evidence. No object I/O occurs in these transactions.

## Verified artifact registration (D11d)

Migration 0010 separates replay-stable finalization requests from immutable verified
artifacts. One artifact version is selected per upload. See
[verified artifact registration](verified-artifacts.md) for authority checks before
and after storage verification, request budgets, and atomic event recording.

## Terminal result publication (D11g)

Migration 0011 adds immutable completion manifests and exact artifact references.
Deferred constraints bind terminal attempt/completion state and the successful
job's canonical manifest. See [completion publication](completion.md) for capacity,
retry, cancellation ordering, historical replay, and verification evidence.

## Dataset ownership foundation (D16a)

Migration 0013 adds project-scoped dataset upload declarations and immutable
dataset registrations. The generated object key contains only the project and
server-generated upload IDs. A composite foreign key binds each registered
dataset to an upload from the same project with the same name; uniqueness fixes
one registered version per project/name and one registration per upload.

This is a schema boundary, not an upload API. The next slices must validate
manifests, verify the exact object version outside the database transaction,
authorize registration, resolve names at admission, and stage inputs on workers.

`CreateDatasetUpload` now validates the project, name, size, and SHA-256 and
allocates one generated object key per `(project_id, request_id)`. It computes
the request hash on the server, so an uncertain call can replay the same
declaration but cannot bind changed bytes to that key. It permits only the
current single-part storage limit; multipart data requires a later contract.
The store operation returns metadata, not a signed capability or registered
dataset. The public upload-session endpoint now issues a short-lived capability
for that allocated key after submit authorization and rechecks token revocation
before returning it. Dataset registration remains a separate verified step.

`RegisterDataset` takes a typed `tar.v1` manifest with sorted regular-file paths
and checks its bounds before calling an exact-version object verifier. The
verifier runs outside database locks; a second transaction rechecks project
enablement and the original upload declaration before fixing the name, version,
and manifest. Same-version replay returns the prior registration, while changed
versions or manifests conflict. Worker tar extraction must independently reject
unlisted entries and verify each file before mounting it.

The public completion endpoint now supplies the real versioned object-store
verifier. It never selects the key's latest version implicitly; corrupt bytes
at the requested version leave the registration table unchanged.

`ResolveDatasetNames` reads registered names only within the calling project
and returns pinned versions and manifests in requested order. A missing name
rejects the complete lookup, including when another project owns that name.
HTTP admission binds these results into the job transaction. The worker later
receives their exact object versions and signed download grants.

## Sweep ownership foundation (D17a)

Migration 0015 adds project-scoped sweeps with a 1,000-child bound, concurrency
limit, and failure-policy checks. Each child job carries a sweep ID and stable
zero-based index. Composite foreign keys and uniqueness reject cross-project
links, orphan indices, and duplicate child positions. Sweep records and child
indices cannot change after admission. `SubmitSweepResolved`
creates the sweep, ordered children, input bindings, submission events, and
idempotency claim in one transaction. A failed quota check rolls the claim
back; concurrent same-key requests return the same child IDs. HTTP/CLI
submission, fail-fast, progress inspection, and export are now available; see
the [sweep guide](../guides/sweeps.md) for their contracts and verification scope.

Acquisition now counts each sweep's ASSIGNED through FINALIZING attempts while
ranking candidates and rechecks the count before reserving a worker. A blocked
child reports `SWEEP_CONCURRENCY`; another runnable job can backfill.

## Retry lineage foundation (D17q)

Migration 0016 adds `sweeps.parent_sweep_id` and hardens the existing
`jobs.parent_job_id`. Composite foreign keys keep both parent references in the
same project; self-parent links are rejected. Sweep records already prohibit
updates, and a new job-parent trigger prevents clearing or rebinding provenance
after insertion. These constraints preserve links, not an executable retry API.

Valid existing job parents and active attempt ownership/deadlines survive the
upgrade. A preexisting cross-project or self-parent job makes migration fail
atomically, leaving the prior schema, migration history, and rows intact.
The migration never rewrites invalid history to force an upgrade through.
Explicit development rollback removes the sweep-parent column and its links,
retains job parents, and restores the previous weaker job-parent constraint.
No rollback runs automatically.

Real PostgreSQL tests cover valid chains, cross-project/self-parent rejection,
immutable links, populated rollback/reapply, unchanged active authority, and
atomic rejection of invalid legacy data.

## Atomic failed/cancelled sweep retry (D17r)

`store.RetrySweep` holds the cluster transition lock while checking that all
source children are terminal and selecting failed/cancelled children in source
index order. It creates one linked sweep with dense child indices, fresh job
identities/attempt state, copied frozen specs and dataset bindings, and one
submission event per child. The source sweep and jobs remain unchanged. The
stored spec hash includes a server-owned immediate-parent selector, so partial
nonrectangular retries are distinguishable from the original full matrix.

The idempotency claim and every new row commit together. Durable replay precedes
mutable project policy checks; fresh retries enforce project enablement and
single-job CPU/memory quotas. No registry or object-store request occurs inside
this transaction. The caller must authorize project submit access separately;
the HTTP retry endpoint now checks this on every request, including replay.
Disabled projects and revoked tokens cannot recover a retry through HTTP; the
store-level ordering does not bypass authentication. The validated Go client and
`dispatch sweep retry` command use this endpoint with the same source/key identity.

Race-enabled PostgreSQL tests cover eight concurrent same-key calls, changed
policy replay, immutable source results, frozen dataset inputs, chained retries,
nondefault policies/priority, the 1,000-child boundary, and injected failures at
each of the sweep/job/input/event write stages. Each failed transaction leaves
the key reusable and no partial rows.

## Durable project rotation (D18a)

Migration 0017 adds `scheduler_state`: one singleton row, a nullable project UUID
cursor, and a finite database timestamp. The primary key/check permit at most one
row, and migration seeds it. Deleting an otherwise empty project clears its cursor
reference. Missing singleton state is an error during new scheduling; it is not
treated as an empty queue.

The existing cluster transition lock serializes cursor reads and updates. A new
assignment advances the cursor in the same transaction as its attempt, reservation,
job state, event, and response reference. Replays and no-work requests do not advance
it. Explicit development rollback drops only scheduler state, resetting rotation
on reapply while preserving active execution ownership and deadlines.

Real PostgreSQL tests cover singleton/FK/time constraints, populated rollback and
upgrade, cross-connection rotation, concurrent acquisitions, and rollback when an
acquisition response write fails after the cursor update.

## Explicit dataset removal (R03o)

Migration `0029` adds durable `dataset_tombstones`. Immutable registrations and
their generated upload keys remain referenced by foreign keys, preserving exact
deletion authority. Removal and its operator audit event commit together. Retained
job input references prevent removal, including terminal jobs whose inputs support
retries and history. Tombstone identity/time cannot change or disappear; confirmed
deletion cannot regress. Populated removal evidence prevents downgrade.

Input insertion takes a shared dataset row lock; removal takes an exclusive lock
before checking references. Checks after lock acquisition use fresh READ COMMITTED
snapshots. Both triggers reject other isolation levels because an older snapshot
could hide a reference or removal that committed while waiting. Application
transactions use the supported default. The trigger covers direct inserts, stale
resolved IDs, individual jobs, sweep children, and copied retry inputs.

Tests verify both actual lock/commit orders, both stale REPEATABLE READ bypasses,
unchanged registrations across upgrade, immutable removal evidence, downgrade
refusal, and rollback of rejected job/sweep admissions. R03q schedules physical
deletion without changing the removal or registration identity.

The R03p executor reads immutable registered key/version identities from pending
tombstones after the two-minute grant grace. It releases the pooled connection
before storage I/O and acknowledges only confirmed exact-version absence.
Concurrent acknowledgements preserve the first `deleted_at`. An uncertain reply
or process restart leaves durable pending authority. Dataset registration and
name reservations remain intact after reclamation; no new migration is needed.

## Dataset upload orphan authority (R03r)

Migration `0030` adds immutable `dataset_orphan_upload_tombstones`, separately from
explicit dataset removal. Sealing a declaration freezes its registered version
as a permanent exclusion (or null if never registered), project orphan policy,
declaration clock, expiry, seal time, and a two-minute post-seal cleanup grace.
The generated upload key remains pinned by foreign key. A caller cannot forge
eligibility clocks or exclusions; the insertion trigger derives them under locks.
Populated evidence prevents downgrade. Existing registrations and removal records
survive upgrade unchanged.

Both sealing and new registration lock project then upload, with read-committed
dependency checks. The first committed registration is either protected or blocked
by an earlier seal. Higher isolation levels fail closed to prevent stale-snapshot
bypasses. Policy updates serialize against sealing; later updates cannot change
frozen decisions. Disabled projects remain eligible. Store batches accept 1–100
declarations, skip locked uploads, and bound locking and statement time.

All write-grant replays check sealing, including after signing. Registered
completion replays and job admission remain available because their exact version
is protected; late unregistered completion fails before publication. This migration
records eligibility only; migration `0031` adds the executor evidence below.
R03t schedules this executor through server maintenance.


## Dataset orphan cleanup progress (R03s)

Migration `0031` adds `dataset_orphan_cleanup_scans` and
`dataset_orphan_version_tombstones`. Scan markers remain opaque and advance under a
revision compare-and-swap. A page's continuation and exact-version targets commit
in one transaction, so stale concurrent responses cannot acquire deletion authority.

Candidate insertion requires a sealed declaration, elapsed post-seal grace, and a
version distinct from its frozen registered exclusion. Database time sets discovery
clocks; candidates cannot arrive pre-acknowledged. Identity is immutable, successful
deletion cannot regress, and populated scan or candidate evidence blocks downgrade.
Pending versions retain their last-attempt clocks for fair retry rotation. Existing
registrations and sealed exclusions survive upgrade unchanged. This migration does
not schedule the executor or expire metadata.


## Job terminal clocks (R03u)

Migration `0032` adds a finite, immutable `jobs.terminal_at`, tied to terminal job
state. A database trigger stamps the first terminal transition using fresh time
and rejects later changes; live jobs, including automatic retry wait, stay NULL.
The partial project/time/ID index supports future bounded expiry scans. Legacy
terminal clocks conservatively start at upgrade or later finite historical evidence
because old records do not always prove terminalization time. Existing live
execution authority and immutable result evidence remain unchanged.

See [job metadata retention](job-metadata-retention.md) for backfill/downgrade
behavior, the implemented expiry contract, and remaining automatic scheduling
work. This migration does not expire or hide job metadata.

## Metadata eligibility seals (R03v)

Migration `0033` retains one immutable `metadata_retention_tombstones` record per
standalone job or whole sweep, keyed by scope kind and UUID to preserve the separate
job/sweep namespaces. Database triggers freeze terminal-age eligibility
and the project policy, with a 24-hour retry minimum, and defer sealing until all
verified artifacts have acknowledged exact-version deletion. Whole-sweep decisions
require every admitted child to be terminal and old enough.

Parent-job, parent-sweep, and sweep-membership inserts lock their source and reject
sealed scopes. Dependency checks require READ COMMITTED so stale snapshots cannot
hide a seal committed while waiting. The trusted store action is idempotent;
populated seals prevent downgrade. Existing identity, inputs, payloads, and cleanup
catalogs remain present. See [job metadata retention](job-metadata-retention.md)
for the scoped expired read/replay contract and remaining scheduling
work. Public multi-query histories check seals and read payloads in the same
repeatable-read snapshot; listings exclude sealed rows in their selection query.

## Metadata payload compaction (R03y)

Migration `0034` adds immutable `metadata_compacted_jobs` and
`metadata_compactions` receipts for resumable job and whole-scope compaction.
Receipt triggers verify typed scope ownership, an existing eligibility seal, and
absence of every reclaimable payload/input before certifying completion. Scope
receipts additionally require every sweep child and its cleared template.

Sealed jobs can clear specs and accepted/completion manifests while identity,
hashes, outcome, and cleanup ownership remain immutable. A deferred completion-side
constraint preserves equality with the job's accepted manifest at commit. Log
registration identity and hashes remain; sealed ranges become NULL as a pair and
gaps become empty. New registrations still require ranges. A partial index supports
pending log payload batches. Frozen input bindings can be deleted only after sealing.

Late payload inserts/updates are fenced by job locks and fresh READ COMMITTED seal
checks. Immutable receipts prevent progress regression. Downgrade refuses any
metadata seal, including partial clearing without a receipt; unsealed populated
databases can downgrade and re-upgrade without changing existing authority.
Compaction reclaims payloads logically. PostgreSQL MVCC and vacuum determine disk
space reuse; this migration does not run vacuum or schedule maintenance.

## Lifecycle metric totals (R04f)

Migration `0035` adds `platform_lifecycle_counters`, keyed by fixed kind/reason
enums with nonnegative bigint totals. The allowed combinations cap storage at
nineteen rows independently of execution history. Completion, expiry reaping,
and session recovery increment these totals inside their existing transition
transaction. Replay and transaction rollback cannot add observations.
The scrape reads the counters and migration installation clock in its existing
bounded, read-only platform snapshot; it never aggregates the full event history.

Existing live/terminal authority is unchanged, and pre-installation history is
not backfilled. Counters persist across monitoring disable/enable, server restart,
and metadata compaction. Downgrade deliberately discards operational totals only;
re-upgrade starts a new zero-count epoch. See [platform metrics](../guides/platform-metrics.md)
for reason sets, deadline classification, and retry semantics.
