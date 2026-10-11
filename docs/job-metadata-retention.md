# Job metadata retention

## Current status

The project policy stores a configurable job metadata retention period (default
90 days). Migration `0032` adds the terminal clock; migration `0033` adds durable
eligibility seals and new-retry fencing. Public reads and submission replays
honor those seals. Migration `0034` supports bounded payload compaction with
durable progress receipts. The server automatically discovers, seals, and compacts
eligible metadata when storage and a positive retention interval are configured.
Sealing and compaction are trusted store actions with no public endpoint.
Compaction removes payloads logically; PostgreSQL vacuum and MVCC govern space
reuse and eventual disk reclamation. Broader v0.1 release gates remain open.

## Terminal clock (R03u)

`jobs.terminal_at` is NULL for `QUEUED`, `ACTIVE`, `RETRY_WAIT`, and `CANCELLING`.
PostgreSQL sets it using fresh database time on the first transition to
`SUCCEEDED`, `FAILED`, or `CANCELLED`, including terminal inserts. A supplied
terminal timestamp cannot backdate that transition. Once set, the finite clock is
immutable. Completion/cancellation replay and unrelated maintenance cannot move it.
The partial `(project_id,terminal_at,id)` index supports future bounded expiry scans.

This covers queued cancellation without an attempt, sweep fail-fast, permanent
completion, lease/phase reaping, and session recovery. An old failed attempt does
not start job retention while an automatic retry remains possible. Admission age
also cannot consume the period while a job runs or waits in the queue.

Legacy terminal rows do not reliably prove terminalization time: some have no
attempt or matching terminal event, and old attempt finish clocks were not immutable.
Upgrade therefore uses the later of migration time and all finite job creation,
event, and attempt finish evidence. This deliberately extends retention rather
than reclaiming ambiguous history prematurely. Live rows remain unstamped; their
existing state, accepted results, attempts, and reservations are unchanged.

The upgrade runs existing deferred job-ownership and accepted-manifest checks
immediately during backfill, then restores deferred behavior before subsequent DDL.
Downgrade of the clock foundation requires removing migration `0033` first; that
migration refuses downgrade once any eligibility seal exists. Re-upgrade of an
unsealed database conservatively restarts legacy clocks.

## Frozen eligibility and retry fencing (R03v)

`SealJobMetadataExpiry` accepts a project and job identity. For a standalone job it
seals that job; for a sweep child it seals the entire sweep. One transaction takes
the lifecycle transition lock, locks the scope and sorted child rows, and reads the
project policy under a shared lock. PostgreSQL independently verifies the scope,
project, terminal clocks, full child count, and artifact obligations on insertion.

The effective metadata period is `max(jobSeconds,86400)`, measured from terminal
time. **The documented retry horizon is 24 hours after terminalization.** A sweep
uses its youngest child's terminal time; queued, active, cancelling, or retry-wait
children prevent sealing. Verified artifacts must all have acknowledged
exact-version deletion before metadata becomes eligible. This conservatively
extends metadata retention when custom artifact periods exceed the job period or
storage cleanup remains pending.

The compact `metadata_retention_tombstones` row freezes scope kind/ID, project,
effective period, expiry time, and database decision time. Job and sweep IDs occupy
separate namespaces, so kind participates in the primary key, lookups, and fences.
Even a deliberate cross-table UUID collision retains independent authority.
Callers cannot forge these values,
rewrite/delete the record, or move it by changing policy. Concurrent calls and
restart return the same committed record. A populated table blocks downgrade so
an older binary cannot regain retry authority from still-retained payloads.

After sealing, a new sweep retry returns authenticated HTTP `410 METADATA_EXPIRED`
with `retryable:false`; foreign projects still receive `404`. Replaying a retry
admitted before source sealing returns its original independent result. Direct
parent-job/parent-sweep inserts and new membership in a sealed sweep are also
rejected. These dependency writes require READ COMMITTED: repeatable-read snapshots
can miss a newly committed seal even after obtaining an unchanged parent's lock.

Submission keys/hashes remain retained indefinitely. Matching original job/sweep
submission replays now return an explicit expired response; changed hashes still
conflict. Seals alone reclaim no bytes and release no dataset references.

## Expired read and replay contract (R03w)

Authenticated point reads for sealed jobs, sweeps, attempts, events, artifacts,
and logs return `410 METADATA_EXPIRED` with `retryable:false`. Cancellation of a
sealed job returns the same response. Unknown and foreign identities remain `404`;
authentication and ordinary request validation still apply.

Matching original submission keys return `410` before registry or input resolution.
A changed request under a retained key still returns `409`, preserving the original
key/hash contract without creating new work. An admitted sweep retry remains
replayable after its source expires while its independent result is live; once the
result expires, replay returns `410` too.

Job listings omit sealed jobs. Their value-based creation-time/UUID cursors still
resume when the anchor expires, without requiring the anchor's payload. Multi-query
history, sweep, and log reads check expiry and read payloads in one repeatable-read
snapshot. A read started before sealing can finish with its complete old snapshot;
a fresh read receives the expired response. Download handlers recheck metadata
availability after external signing and reauthorization, alongside artifact expiry,
before returning a grant.

Sweep JSON/CSV exports propagate expiry errors before writing their buffered output.
These contracts remain effective through compaction. Sealing alone does not
schedule maintenance, reclaim payloads, or release dataset references.

## Worker completion recovery after expiry (R03x)

Matching completion replay returns `ALREADY_TERMINAL` and its saved attempt state
after a job/whole-sweep seal, without fetching the expired manifest. Changed
completion UUIDs/digests still conflict first. Credential revocation and authority
binding remain effective; replay does not change completion identity, events, or
released/quarantined reservations. The lifecycle/job locks serialize the expiry
decision with sealing. Assignment replay already rejects terminal attempts before
decoding their specs or loading input bindings.

The existing RPC and Rust journal contract accepts this manifest-free terminal
response. Definitive replies already recorded locally require no network replay.
Phase and upload recovery also check saved request hashes and terminal authority
before parsing a potentially cleared job spec. Matching requests return the
existing terminal decision; changed saved requests still conflict.

## Bounded payload compaction (R03y)

`CompactJobMetadata` advances one project-scoped, already sealed job per transaction.
It clears the job spec and both accepted-manifest copies together, then handles
at most 100 variable history rows across events, log ranges/gaps, other completion
manifests, and queue diagnostics. Fixed work also includes up to 64 frozen input
bindings and, when the last child finishes, the sweep template and name. Calls
return row counts and job/scope completion flags; repeated calls resume committed
progress across connections and return zero reclaimed rows once complete.

`metadata_compacted_jobs` receipts require every payload copy and input binding
to be cleared. A `metadata_compactions` scope receipt additionally requires all
sweep children and the sweep template to be compacted. Both receipt types are
immutable and database-timestamped. A failed transaction retains its previous
payloads and progress. Sealing hides an entire sweep throughout partial compaction.

Identity, project ownership, terminal outcome/time, hashes, lineage, sweep
membership, completion IDs/digests, log registration hashes, upload declarations,
artifact targets, and reservation/cleanup authority remain retained. Log rows
keep their registration identity while both range endpoints become NULL and gaps
become empty. Input references disappear with the job receipt; an independently
admitted live retry retains its own bindings and still blocks dataset removal.
Compaction never deletes dataset content itself.

Database guards reject new or restored payloads after sealing. Payload writes
require READ COMMITTED and lock the job before checking the seal, including a
writer that waited while sealing committed. Deferred checks preserve equality of
the accepted manifest and its completion copy. Downgrade refuses any existing
metadata seal, covering partially cleared scopes without a receipt as well as
finished compaction. Unsealed populated databases can downgrade and re-upgrade
without changing live authority or terminal evidence.

## Bounded maintenance discovery (R03z)

`ListMetadataMaintenanceJobs` scans 1–100 job identities in UUID order, including
live, recent, and already compacted jobs so those rows cannot hide later work.
The query materializes the bounded page before checking policy and typed seals.
Disabled projects remain included. Callers advance through examined identities
and wrap after the end; the query has a four-second context limit.

Only an old standalone job or index-zero sweep child proposes sealing, using the
current project period and the 24-hour retry floor. These hints are advisory:
`SealJobMetadataExpiry` still verifies every child's age, current locked policy,
and artifact obligations. Sealed jobs with unfinished payloads propose compaction;
the representative also remains pending if a final scope receipt is missing.
Finished scopes no longer propose work. No payload or execution spec is decoded.
Discovery itself does not run maintenance; the server loop below consumes its hints.

The implementation must satisfy both specification sections 13.5 and 15.2:
retention applies to completed job metadata, and replay keys remain valid for at
least the documented retry horizon and job retention period. Configuring a short
job period must not silently recreate work under an old submission key.

The architecture reclaims payloads while retaining compact authority:
job/project identity, terminal outcome/time, hashes, retry lineage, sweep membership,
worker cleanup ownership, and immutable storage cleanup targets. Foreign keys and
indefinite orphan rescans currently depend on these identities, so deleting full
job rows would erase or require relocating durable cleanup authority.

## Automatic maintenance (R03aa)

After valid listener/storage startup, the server runs metadata maintenance on the
configured `--retention-interval` (default one minute). An interval of `0s` or no
storage configuration starts no metadata maintenance. Disabled projects remain
included because their already admitted work retains cleanup obligations.

Sealing and compaction use independent UUID cursors, each scanning at most
`--retention-batch` job identities (1–100). Sealing has a ten-second pass budget;
persisted compaction receives a separate 30-second budget even if eligibility
fails. Each job compaction still obeys its 100-history-row bound. A cursor advances
only through visited IDs, including failures/ineligible rows, and wraps after the
end. Later passes revisit changed eligibility and unfinished batches. Restart
resets scan cursors while database seals, payload state, and receipts preserve
committed progress.

Younger sweep children, pending artifact acknowledgements, and policy extensions
defer sealing without an error log. Unexpected failures log
`metadata_retention_failed` with only `eligibility` or `compaction` as stage;
successful changes log `metadata_retention_progress` with counts. Identities,
payloads, credentials, and database diagnostics stay out of maintenance logs.
Shutdown cancels database work and joins this loop before closing the shared pool.
Other cleanup domains and lease recovery retain independent loops.

## Verification

Race-enabled PostgreSQL tests cover terminal success/failure, queued/retry-wait
cancellation, immutable replay, forged clocks, a provable row-lock wait, recovery,
fail-fast, and rolled-back transitions. The upgrade test includes an ambiguous
legacy cancellation with no terminal event, future evidence, and an active job
whose original authority survives upgrade and completes successfully.

Evidence: `.local/verification/retention-job-terminal-clock-{red,green,paths,final,regression,vet,gate,gate-final,lint-smoke-final}.log`.
These tests prove the clock foundation; compaction and scheduled maintenance
proofs are recorded below.

The R03v PostgreSQL tests additionally cover the retry-horizon floor, youngest
sweep child, live retry children, artifact acknowledgements, trusted clocks,
immutable policy decisions, concurrent seal replay, direct retry/membership fences,
stale-snapshot bypass reproduction and rejection, deliberate job/sweep UUID
collision, project isolation, and downgrade refusal. The HTTP test proves scoped `410` responses, admitted retry replay, and
absence of a new idempotency claim after expiry. Evidence:
`.local/verification/retention-metadata-seal-{red,green,paths,snapshot-red,namespace-red,final,regression-final,vet-final,gate-final}.log`.

R03w adds project-scoped expired reads/replays, changed-hash conflicts, retained-key
counts, live retry-result independence, typed UUID namespaces, listing continuation
past expired anchors/rows, and a barrier-controlled log read across sealing and
payload clearing. HTTP/CLI tests prove `410`/`404`/`401`, unchanged resolver/signer
counts, and empty JSON/CSV output on expiry. Full race-enabled store/API suites
passed in 110.167/12.824 seconds; integration vet and `make test lint smoke` passed.
Evidence: `.local/verification/retention-metadata-reads-{red,green,paths,final,regression,vet,gate}.log`.

R03x tests prove manifest-free expired completion replay for success, cancellation,
and failure with quarantined capacity; retained ID/digest conflicts; revoked and
forged authority rejection; terminal acquisition replay; and a confirmed advisory
lock wait during seal commit. The real mTLS path verifies the terminal response
without further storage calls. Focused store/RPC paths passed in 4.806/2.328
seconds; full race-enabled store/API/worker RPC suites passed in
187.706/17.107/23.047 seconds. Integration vet, final repository test/lint/smoke,
and read-only review passed. The first sandboxed gate could not bind local test
listeners; rerunning with listener access passed. Evidence:
`.local/verification/retention-metadata-completion-{red,green,rpc,final,regression,vet,gate,gate-final}.log`.

R03y tests cover complete payload clearing, retained worker recovery/conflicts,
100-row history batches, replay across connections, concurrent callers, rollback
on receipt failure, live retry input references, dataset removal after release,
late-writer lock waits, stale snapshots, incomplete/immutable receipts, typed UUID
isolation, canonical-copy equality, and populated upgrade/downgrade behavior.
HTTP/CLI expiry contracts and real mTLS recovery pass after payload compaction.
Full race-enabled store/API/worker RPC suites passed in 125.551/20.005/28.491
seconds. Integration vet, `make test lint smoke`, and read-only code review passed.
Evidence: `.local/verification/retention-metadata-compaction-{red,guards,api-red,green,paths,guards-final,final,public,regression,vet,gate}.log`.
These R03y checks cover trusted compaction; scheduled server checks are recorded
below. Broader v0.1 release gates remain incomplete.

R03aa controlled server tests passed in 10.194 seconds. They cover unconfigured and
disabled cleanup, disabled-project progress, partial payload batches followed by
restart, live job protection, cursor wrap after a database failure, private log
redaction, cancellation during a confirmed advisory-lock wait, whole-sweep age
gating, and independent admitted-retry replay after source compaction. Real
storage verifies metadata remains available during artifact deletion grace,
compacts after acknowledged exact-version deletion across restart, preserves the
artifact cleanup catalog, and leaves registered dataset bytes intact. All six
scheduled retention domains passed together against real versioned storage in
43.138 seconds. Evidence:
`.local/verification/retention-metadata-server-{red,green,controlled,storage,storage-all}.log`.
Full race-enabled server regression passed in 173.787 seconds; integration vet,
`make test lint smoke`, diff checks, and read-only review passed. Additional
evidence: `.local/verification/retention-metadata-server-{regression,vet,gate}.log`.
The §13.5 retention implementation is complete in the release checklist; the
dedicated-Linux fault matrix and broader v0.1 release remain open.
