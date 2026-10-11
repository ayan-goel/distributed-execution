# Job metadata retention

## Current status

The project policy stores a configurable job metadata retention period (default
90 days). Migration `0032` adds the terminal clock; migration `0033` adds durable
eligibility seals and new-retry fencing. Public reads and submission replays now
honor those seals. **Payload reclamation and maintenance scheduling are not
implemented yet.**
Sealing is currently a trusted store action with no public endpoint or automatic
caller. Seals currently hide payloads without reclaiming their stored bytes.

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
These contracts prepare for compaction; they do not schedule sealing, reclaim bytes,
or release dataset references.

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
Late database payload writes still need fencing as part of physical compaction.

## Remaining expiry work

The implementation must satisfy both specification sections 13.5 and 15.2:
retention applies to completed job metadata, and replay keys remain valid for at
least the documented retry horizon and job retention period. Configuring a short
job period must not silently recreate work under an old submission key.

The intended architecture reclaims payloads while retaining compact authority:
job/project identity, terminal outcome/time, hashes, retry lineage, sweep membership,
worker cleanup ownership, and immutable storage cleanup targets. Foreign keys and
indefinite orphan rescans currently depend on these identities, so deleting full
job rows would erase or require relocating durable cleanup authority.

Implement the following as verified slices before closing R03:

1. Fence late payload writes before reclaiming metadata. Worker completion and
   assignment recovery now tolerate expiry as described above. Preserve these
   recovery and public read/replay contracts through
   compaction. Eligibility and new-retry
   fencing are implemented above; existing descendants keep their independent
   frozen inputs and lifecycle.
2. Reclaim every payload copy: job specs, accepted/completion manifests, sweep
   templates, events, log ranges/gaps, and queue diagnostics. Release `job_inputs`
   atomically with expiry so datasets become unreferenced only after retry fencing.
   Retain reconciliation authority for quarantined reservations and cleanup targets.
3. Keep the implemented artifact-obligation gate during compaction. Pending storage
   deletion and indefinite orphan reconciliation authority must never be forgotten.
4. Schedule bounded, restart-safe maintenance and prove cancellation, concurrent
   retry/expiry commit orders, project isolation, policy changes, replay behavior,
   dataset removal after reference release, and physical payload reclamation.

## Verification

Race-enabled PostgreSQL tests cover terminal success/failure, queued/retry-wait
cancellation, immutable replay, forged clocks, a provable row-lock wait, recovery,
fail-fast, and rolled-back transitions. The upgrade test includes an ambiguous
legacy cancellation with no terminal event, future evidence, and an active job
whose original authority survives upgrade and completes successfully.

Evidence: `.local/verification/retention-job-terminal-clock-{red,green,paths,final,regression,vet,gate,gate-final,lint-smoke-final}.log`.
These tests prove the clock foundation, not metadata reclamation. R03 and v0.1
remain incomplete.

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
catalog deletion. HTTP/CLI tests prove `410`/`404`/`401`, unchanged resolver/signer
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
