# Job metadata retention

## Current status

The project policy stores a configurable job metadata retention period (default
90 days). Migration `0032` adds the terminal clock needed to apply that period.
**Job payload expiration, compact expiry markers, API expiry responses, and
maintenance scheduling are not implemented yet.** Existing job reads, retry,
submission replay, and retained metadata remain available.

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
Downgrade currently removes only this foundation; re-upgrade conservatively restarts
legacy clocks. Once expiry authority depends on these clocks, its migration must
prevent downgrade from erasing that evidence.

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

1. Freeze metadata expiry eligibility under lifecycle/policy locks. Define the
   retry horizon and the authenticated expired-job/replay response contract.
   Preserve same-key/different-hash conflicts; expired keys cannot admit new work.
2. Fence new retries and late metadata writes before reclaiming payloads. Coordinate
   sweep expiry after all children are terminal and eligible so exports and retry
   subsets cannot silently lose children. Existing descendants retain their own
   frozen inputs and independent lifecycle.
3. Reclaim every payload copy: job specs, accepted/completion manifests, sweep
   templates, events, log ranges/gaps, and queue diagnostics. Release `job_inputs`
   atomically with expiry so datasets become unreferenced only after retry fencing.
   Retain reconciliation authority for quarantined reservations and cleanup targets.
4. Preserve custom artifact retention, even when it exceeds the job period. Keep
   required artifact metadata or defer compaction until those obligations are met.
   Pending storage deletion must never be forgotten because job payloads expired.
5. Schedule bounded, restart-safe maintenance and prove cancellation, concurrent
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
