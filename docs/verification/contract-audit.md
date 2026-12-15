# v0.1 contract audit

This audit maps spec §§4–16 and §21.1–2 to implementation and verification.
It does **not** close R06 yet. Current runs are distinguished from recorded
runtime/storage evidence; a test name alone is not proof that it ran.

## Evidence collected on 2026-10-18

- `make test lint smoke`: native Go race tests, Rust tests, protocol interoperability,
  vet/format/clippy and executable smoke checks. Protocol generation drift is
  checked separately with `make generate-check`.
- A focused PostgreSQL run executes 36 top-level tests across store, HTTP API and
  worker API. Its JSON events are in
  `.local/verification/r06-contracts-database.jsonl`. The separate exact-name mTLS
  identity/revocation test is in `r06-contracts-auth.jsonl`; the original selector
  misspelled that test, so the first run does not count it.
- Protocol evolution first failed because the future-field fixture commands did
  not exist. The completed gate sends unknown varint, bytes, fixed32 and fixed64
  fields at both Assignment and nested authority levels through Go → Rust → Go.
  It first verifies those unknown fields are actually present, then compares every
  understood field against the ordinary golden. Peers may retain or discard
  unknown data. This proves compatible known data, not transparent proxying of
  future fields. Logs: `protocol-evolution-{red,green}.log`.
- The separately verified [generated lifecycle model](../design/lifecycle-model.md) explores
  768 commands across 32 seeds. It is sequential and single-attempt; database
  races and real-worker failure gates provide different evidence.

All evidence paths above are under the ignored `.local/verification/` directory.
Storage, Linux runtime, crash and multi-worker evidence below is reused from its
linked verification record rather than rerun for this audit.

## Submission and CLI contracts

| Spec requirement | Implementation and evidence |
| --- | --- |
| §4.1 strict bounded documents, argv without implicit shell, paths, sizes, deadlines and immutable hash | [Typed contract/schema checks](../design/contracts.md), `internal/spec` tests, and [execution contract](../design/execution-spec.md); published schemas are structural guidance, not admission |
| §4.1 pinned image and immutable project-owned input versions; no partial admission on unavailable validation | [Image admission](../design/image-preparation.md), [dataset submission test](../../internal/api/dataset_submission_integration_test.go), current `TestHTTPSubmissionRecoveryAndAuthorization` and `TestSubmissionRollbackAndAdmissionLimits` |
| §4.2 submit and inspect IDs, JSON separate from recovery diagnostics | [CLI tests](../../internal/cli/cli_test.go): `TestSubmitKeepsRecoveryKeyAndJSONOutputSeparate`, `TestJobInspectionJSONIncludesAcceptedResult`, `TestCancelCommandPrintsCurrentState` |
| §4.2 job discovery and ordered attempt history | [Job listing](../guides/job-listing.md), [attempt history](../guides/attempt-history.md); typed client and CLI tests verify filter/cursor validation and safe output |
| §4.2 logs/follow and accepted output downloads | [Log CLI](../guides/log-cli.md), [artifact downloads](../guides/artifact-downloads.md); native CLI/client tests plus recorded exact-version real-worker download evidence |
| §4.2 wait exit codes 0/1/2; timeout preserves job unless explicit cancellation | [Wait](../guides/wait.md), `TestWaitReturnsTerminalExitCodesAndOneFinalOutput`, timeout/interrupt tests in [wait_test.go](../../internal/cli/wait_test.go) |
| §4.2 authorized fleet listing and operator drain | [Worker listing](../guides/worker-listing.md), [administration](../guides/worker-administration.md), client/CLI and recorded scoped HTTP integration tests |
| §5 local template resolution, deterministic expansion, 1000-child cap and bounded atomic creation | [Sweep schemas](../design/contracts.md#published-sweep-schemas), [sweeps](../guides/sweeps.md), native parser tests and current `TestHTTPSweepSubmissionIsAtomicScopedAndReplayable`; [original sweep write/commit injection](../design/transaction-rollback.md) now covers all 11 boundaries in its two-child/two-input fixture |
| §5 maxConcurrent, fail-fast and failed/cancelled-only fresh retry lineage | [Sweeps](../guides/sweeps.md), [retry store tests](../../internal/store/sweep_retry_integration_test.go), current scoped retry HTTP test; retry write-stage rollback is already tested separately from original sweep creation |
| §5/14.4 finite source-bound metrics, CSV/JSON comparison | [Completion](../design/completion.md), [export CLI tests](../../internal/cli/sweep_export_test.go), recorded [27-job ML evaluation](practical-evaluation.md) with original artifacts and matching exported/downloaded metrics |

## HTTP surface (§15.1–3)

Handlers are in [`internal/api`](../../internal/api); the [HTTP contract](../guides/http-api.md)
describes response fields, status codes, role checks and cursor bounds. All token
lookups are project scoped; signed transfer links are short-lived capabilities.

| Route | Enforcement / test evidence |
| --- | --- |
| `POST /v1/jobs` | submit role, project match, idempotency/conflict and resolution-before-queue; current submission/recovery and boundary tests |
| `GET /v1/jobs` | project/state/label filtering and filter-bound cursor; current `TestHTTPJobListingScopesFiltersAndCursors` |
| `GET /v1/jobs/{id}` | scoped SQL read, accepted pointer/manifest only; current submission/read authorization, recorded [accepted-result integration](../../internal/workerapi/result_inspection_integration_test.go) |
| `POST /v1/jobs/{id}/cancel` | submit role and scoped idempotent intent; current `TestHTTPCancellationIsScopedAndIdempotent` |
| `GET /v1/jobs/{id}/attempts` | scoped ordered full history; [HTTP/CLI integration](../../internal/api/attempts_cli_integration_test.go) |
| `GET /v1/jobs/{id}/events` | scoped bounded sequence cursor; current `TestHTTPJobEventsPageRealTransitionsAndResume` |
| `GET /v1/attempts/{id}/logs` | project/stream-bound cursor and exact-version signed downloads; [log HTTP integration](../../internal/api/logs_integration_test.go) and [log contract](../design/log-client.md) |
| `GET /v1/jobs/{id}/artifacts` | accepted outputs only, exact versions and ownership; [download integration](../../internal/workerapi/download_integration_test.go) |
| `POST /v1/sweeps` | submit role, embedded template only, project-scoped separate key namespace; current atomic/scoped/replay test |
| `GET /v1/sweeps/{id}` | whole-sweep snapshot counts and bounded ordered children; current `TestHTTPSweepInspectionScopesProgressAndCursors` |
| `POST /v1/sweeps/{id}/retry` | submit role, empty body, terminal source, immutable failed/cancelled parent links; current `TestHTTPSweepRetryIsScopedAtomicAndReplayable` and [eleven write/commit faults](../design/transaction-rollback.md#failedcancelled-only-sweep-retry) |
| `POST /v1/datasets/uploads` | scoped allocated key and replay; [dataset upload integration](../../internal/api/dataset_uploads_integration_test.go) and [declaration INSERT/commit faults](../design/transaction-rollback.md#dataset-declaration-registration-and-removal) |
| `POST /v1/datasets/uploads/{id}/complete` | exact-version content/manifest verification before registration; [dataset completion integration](../../internal/api/dataset_completion_integration_test.go) and [registration INSERT/commit faults](../design/transaction-rollback.md#dataset-declaration-registration-and-removal) |
| `GET /v1/workers` | project-authorized hosts, bounded cursor and charged capacity; [worker listing integration](../../internal/api/worker_listing_integration_test.go) |
| `POST /v1/workers/{id}/drain` | operator role, authorized host, replay and audit; [drain integration](../../internal/api/worker_drain_integration_test.go) |
| `DELETE /v1/datasets/{id}` | operator role, same-project registration, retained-reference protection and replay; [removal integration](../../internal/api/dataset_removal_integration_test.go) and [tombstone/audit/commit faults](../design/transaction-rollback.md#dataset-declaration-registration-and-removal) |

Current `TestHTTPBoundariesAndSanitizedErrors` checks bounded bodies and sanitized
retryable dependency errors. Native [limit tests](../../internal/api/limits_test.go)
check correlated JSON request IDs, response headers, global concurrent rate and
in-flight caps. Auth, revocation and [security/audit evidence](../guides/security.md) remain
separate from wire-schema validation. Metadata-expired reads/replays have their
own authenticated `410` contracts in [metadata retention](../design/job-metadata-retention.md).

## Worker RPC surface (§8, §10, §16)

[`worker.proto`](../../proto/dispatch/worker/v1/worker.proto) defines all 11 RPCs.
[Wire rules](../design/protocol.md) distinguish stable request identity from renewable time.
[The mTLS interceptor](../../internal/workerapi/auth.go) binds every claimed host to a
provisioned verified certificate on each call, including live revocation.

| RPC | Contract / evidence |
| --- | --- |
| `RegisterWorker` | fixed protocol, provisioned capacities/capabilities, idempotent session and fenced takeover; [nine first-session/alias](../design/transaction-rollback.md#session-registration-and-aliases) and [20 approved live-takeover](../design/transaction-rollback.md#approved-takeover-fencing) write/commit rollback cases, current mTLS lifecycle and concurrent registration tests; other loss-outcome branches remain open |
| `Heartbeat` | monotonic report sequence, bounded inventory, readiness/stop/drain and cleanup; [11 cleanup/refresh write/commit rollback cases](../design/transaction-rollback.md#heartbeat-cleanup-and-refresh), current mTLS lifecycle and inventory tests |
| `AcquireWork` | one durable assignment or no-work result; replay never renews; [seven assignment](../design/transaction-rollback.md#work-assignment), [four no-work](../design/transaction-rollback.md#no-work-acquisition) and [13 diagnostic](../design/transaction-rollback.md#acquisition-diagnostics) write/commit rollback cases, current concurrent acquisition and nonrevival tests |
| `ListAssignments` | bounded scoped pages with remaining authority, no implicit lease renewal; [inventory store tests](../../internal/store/assignments_integration_test.go) and golden page round-trip |
| `ReportPhase` | monotonic evidence-bound phase transitions, stable event ID and unchanged lease; current lifecycle/deadline tests and [26 write/commit rollback cases](../design/transaction-rollback.md#phase-reports) |
| `RenewLeases` | independent ordered per-item decisions; [five write/commit rollback cases](../design/transaction-rollback.md#lease-renewal), current mixed-decision store test and [wire-boundary tests](../../internal/workerapi/leases_test.go); service restart/replay verified over mTLS |
| `CreateUpload` | immutable declaration, attempt-specific capability and live authority recheck; [21 declaration/initialization/binding write/commit rollback cases](../design/transaction-rollback.md#upload-declarations-and-backend-binding), recorded [upload gates](../design/artifact-uploads.md) |
| `GrantUploadPart` | immutable part size/hash binding, scoped multipart grant and replay; [checksum INSERT/commit rollback](../design/transaction-rollback.md#multipart-part-grants), recorded [multipart gates](../design/multipart-uploads.md) |
| `FinalizeUpload` | exact immutable verified version, authority rechecked after storage I/O; [six multipart-completion](../design/transaction-rollback.md#multipart-completion) and [eight verification/alias](../design/transaction-rollback.md#artifact-verification-and-aliases) write/commit faults, recorded [verification gates](../design/verified-artifacts.md) |
| `RegisterLogSegment` | verified LOG owner/stream/range identity and contiguous sequence metadata; [catalog tests](../../internal/store/log_segments_integration_test.go), [real RPC gate](../../internal/workerapi/log_segments_integration_test.go) |
| `CompleteAttempt` | atomic result/reservation/state acceptance, immutable digest replay and cancellation ordering; [eleven successful publication](../design/transaction-rollback.md#successful-result-publication) and [68 failed/cancelled standalone write/commit faults](../design/transaction-rollback.md#failed-and-cancelled-result-completion), current ordering/replay tests and recorded [lost-reply server crash](server-process-recovery.md#crash-after-completion-commit-before-receipt); [conditional sweep fail-fast write/commit faults](../design/transaction-rollback.md#conditional-sweep-fail-fast) cover both policies |

Native tests reject missing/spoofed authority. The exact-name mTLS identity test
also exercises an oversized message against the actual 4-MiB server limit.
Go/Rust golden cases verify known 64-bit fields, input identity, multipart messages
and completion-digest/rejection parity; the future-field fixture extends that gate.
`TestEveryWorkerRequestCarriesAuthenticatedHostIdentity` now derives its required
method inventory from the generated service descriptor. Every RPC, including
`GrantUploadPart`, has an exact input-type fixture and matching/spoofed/missing-host
checks. Unsupported request types are rejected. This verifies shared host binding;
it does not replace tuple/session validation or the actual mTLS gate. The test
first failed on the omitted part-grant method, then passed all 11 method cases.
Evidence: `.local/verification/r06-rpc-identity-{red,green}.log`.

## Eight ownership invariants (§7.3)

The [generated model](../design/lifecycle-model.md) checks bounded sequential interleavings.
The following independently exercised paths extend that evidence:

| Invariant | Additional evidence |
| --- | --- |
| 1. One current active attempt | partial unique index, current concurrent assignment and registration tests |
| 2. One reservation and fencing generation | composite foreign keys/deferred ownership checks, current acquisition rollback and session takeover tests |
| 3. No eligible-host reservation oversubscription | current concurrent capacity, cross-worker project quotas and backfill tests; quarantine/reconciliation in recorded [worker sessions](../design/worker-sessions.md) |
| 4. Expired/fenced reports cannot revive authority or publish | current nonrevival, expiry/reaper lock race and completion replay tests; recorded delayed old-result rejection on [independent workers](independent-workers.md) |
| 5. Canonical outputs come only from accepted success | current completion manifest/event rollback plus independently checked model manifest identity; recorded exact-version downloads |
| 6. First cancellation/success commit wins | current forced completion/cancellation orders and recorded [concurrent audit](release-checklist.md#submission-and-cancellation-evidence) |
| 7. Connection loss grants no new authority | native conservative deadline tests and recorded actual [control partition](../design/worker-leases.md#dedicated-strict-linux-control-partition); cancelled DB contexts alone do not prove this |
| 8. Upload is not job success | model declaration/verification cuts, current artifact rollback, recorded real storage verification/completion gates |

## Remaining R06 actions

1. Complete §21.2's durable-write-boundary inventory. Existing tests inject event,
   response-history, manifest and lifecycle-counter failures, but those samples do
   not prove failure at every earlier write. [Original sweep admission](../design/transaction-rollback.md)
   now passes all 11 write/deferred-commit cases, full-row rollback and same-key
   recovery/replay. [Log catalog insertion/commit](../design/transaction-rollback.md#log-catalog-registration)
   also passes with a prior range, same-request recovery and continued sequencing.
   [Single-job admission](../design/transaction-rollback.md#single-job-admission) now passes its six
   write/commit cases with original/resolved hash separation and same-key recovery.
   [Cancellation](../design/transaction-rollback.md#cancellation-intent) now passes all four
   write/commit boundaries from QUEUED/RETRY_WAIT/ACTIVE (12 cases).
   [Phase reports](../design/transaction-rollback.md#phase-reports) now pass 26 cases across
   forward and same-phase paths, including deadline/lease preservation and
   evidence-bound recovery/replay. [Lease renewal](../design/transaction-rollback.md#lease-renewal)
   passes all five occurrences in a two-lease batch with exact grant/history recovery
   and reordered replay. [Work assignment](../design/transaction-rollback.md#work-assignment)
   passes all seven assignment boundaries without blockers. [No-work acquisition](../design/transaction-rollback.md#no-work-acquisition)
   passes response/commit faults for empty queues and draining workers (four cases).
   [Diagnostic INSERT/ring replacement](../design/transaction-rollback.md#acquisition-diagnostics)
   and every later assignment/no-work write/commit boundary pass 13 cases with
   restored evictions and exact retained history. [First-session/registration aliases](../design/transaction-rollback.md#session-registration-and-aliases)
   pass nine cases with exact claims/hash/history recovery and unchanged alias
   readiness/clock. [Heartbeat cleanup/refresh](../design/transaction-rollback.md#heartbeat-cleanup-and-refresh)
   passes 11 cases with exact sequence/hash/readiness, preserved authority/history
   and expected audit presence/absence. [Operator approval](../design/transaction-rollback.md#operator-takeover-approval)
   passes all three boundaries with exact pending authority-row preservation and
   unused approval/audit recovery. [Approved live-session fencing](../design/transaction-rollback.md#approved-takeover-fencing)
   passes 20 cases for two retryable standalone jobs, preserving complete pending
   prefixes, quarantined capacity, retry timing and old-session rejection.
   [Multipart checksum grants](../design/transaction-rollback.md#multipart-part-grants)
   pass INSERT/commit faults with complete pending/rollback rows and preserved
   same/other-upload history. [Upload declaration/initialization/backend binding](../design/transaction-rollback.md#upload-declarations-and-backend-binding)
   passes 21 complete-prefix/write/commit cases with independent hash/path/plan
   recovery and preserved authority/history. [Multipart completion](../design/transaction-rollback.md#multipart-completion)
   passes all six boundaries with durable pre-storage intent, precise second-stage
   rollback and immutable accepted version replay. [Artifact verification/aliases](../design/transaction-rollback.md#artifact-verification-and-aliases)
   pass eight cases with exact intent/artifact/version binding, preserved authority
   and callback-free alias/replay/conflict handling. [Successful result publication](../design/transaction-rollback.md#successful-result-publication)
   passes eleven occurrences with complete pending/rollback rows, independently
   checked canonical manifest/digest, exact four-reference recovery and immutable
   reordered replay. [Failed/cancelled standalone completion](../design/transaction-rollback.md#failed-and-cancelled-result-completion)
   passes 68 occurrences across six profiles with full pending/rollback snapshots,
   diagnostic manifest/digest, release/quarantine/retry/terminal recovery, empty
   canonical results and inert/conflicting replay. [Standalone expiry/loss reaping](../design/transaction-rollback.md#expiry-reaping-and-standalone-loss-outcomes)
   passes 46 occurrences across six profiles with exact pending/rollback rows,
   counter updates, quarantine/worker ineligibility, explicit retry/terminal outcomes
   and inert repeated reaping/late completion. [Conditional sweep fail-fast](../design/transaction-rollback.md#conditional-sweep-fail-fast)
   passes 24 cases through completion/reaper with cancel-running off/on, every
   selected sibling job/event and enclosing commit, scoped full-row recovery,
   retained active capacity and inert replay. [Dataset declaration/registration/removal](../design/transaction-rollback.md#dataset-declaration-registration-and-removal)
   passes all seven write/commit boundaries with complete pending/rollback rows,
   independent claim/path/version/manifest, exact recovery and preserved bindings/
   foreign data. [Project token creation/revocation](../design/transaction-rollback.md#project-token-creation-and-revocation)
   passes all six row/audit/commit boundaries with full pending/rollback schemas,
   empty failed credentials, exact durable secret/digest/scope recovery and inert
   revocation replay. [Worker provisioning/credential revocation](../design/transaction-rollback.md#worker-provisioning-and-credential-revocation)
   passes ten boundaries including both project bindings, exact configuration/
   fingerprint, inert conflict/revoke recovery and unrelated host/work preservation.
   [Worker drain](../design/transaction-rollback.md#worker-drain-intent) passes eight boundaries
   from READY/QUARANTINED with exact health/authority preservation and paired-audit
   recovery/replay. [Failed/cancelled-only retry](../design/transaction-rollback.md#failedcancelled-only-sweep-retry)
   passes eleven occurrences with complete pending/rollback schemas, exact frozen
   selection/declaration/hash/lineage/bindings and fresh lifecycle/replay identity.
   [Retention policy update](../design/transaction-rollback.md#retention-policy-update) passes
   policy/audit/commit faults with exact scoped recovery, frozen expiry preservation
   and inert reads. [Artifact retention](../design/transaction-rollback.md#artifact-retention-tombstones)
   passes ten success/failure INSERT/commit occurrences with exact frozen policy,
   complete schemas, UTC target recovery and inert repeat sealing.
   [Artifact deletion receipts](../design/transaction-rollback.md#artifact-deletion-acknowledgements)
   pass eight UPDATE/implicit-commit faults with exact partial progress, retained
   earlier commits and pending-version callback recovery.
   [Orphan upload retention](../design/transaction-rollback.md#orphan-upload-retention-tombstones)
   passes seven seal/commit faults with exact exclusions, short-policy floor,
   live-upload/foreign-candidate preservation and deterministic UTC recovery.
   [Orphan version tombstones](../design/transaction-rollback.md#orphan-version-tombstones)
   pass six INSERT/commit faults with protected/null exclusions, complete schemas,
   preserved prior owner records and exact recovery/reordered replay.
   [Multipart cleanup retention](../design/transaction-rollback.md#multipart-cleanup-retention-tombstones)
   passes four INSERT/commit faults for bound/unbound bindings, exact prior-seal
   preservation, full schemas and immutable initializer/backend UTC recovery.
   [Dataset-upload seals](../design/transaction-rollback.md#dataset-orphan-upload-tombstones)
   pass three registered/unregistered INSERT/commit faults with exact exclusions,
   policy floor, separate grant grace, fresh/foreign preservation and UTC recovery.
   [Orphan scan seeding](../design/transaction-rollback.md#orphan-cleanup-scan-seeding) passes
   all four scan/version/commit faults through the public reconciler, with full
   schemas, protected/prior version preservation and committed pre-I/O recovery.
   [Orphan inventory pages](../design/transaction-rollback.md#orphan-cleanup-inventory-pages)
   pass eight cursor/version/commit faults across continuing/finished pages, exact
   pre-I/O committed recovery and stale-replay preservation.
   [Orphan deletion/attempt receipts](../design/transaction-rollback.md#orphan-deletion-and-failed-attempt-receipts)
   pass twelve UPDATE/implicit-commit faults with confirmed/uncertain outcomes,
   current-only rollback, retained earlier commits and exact callback replay.
   [Metadata expiry seals](../design/transaction-rollback.md#job-and-sweep-metadata-expiry-seals)
   pass four standalone/sweep INSERT/commit faults, independently frozen prior
   policy, minimum retry horizon/latest-child expiry, exact UTC recovery and
   immutable cross-child replay. [Multipart scan seeding](../design/transaction-rollback.md#multipart-cleanup-scan-seeding)
   passes five scan/bound-abort/commit faults, exact pre-I/O committed recovery
   and unchanged pending/acknowledged reseed snapshots.
   [Multipart inventory pages](../design/transaction-rollback.md#multipart-cleanup-inventory-pages)
   pass twelve cursor/new-backend/rediscovery/commit faults, exact independent
   prefixes, pre-I/O committed recovery and original/unseen stale-replay protection.
   [Multipart abort/attempt receipts](../design/transaction-rollback.md#multipart-abort-and-failed-attempt-receipts)
   pass twelve UPDATE/implicit-commit faults with exact partial counters, retained
   earlier confirmations/clocks, current-only rollback and pending-only recovery.
   [Dataset scan seeding](../design/transaction-rollback.md#dataset-orphan-cleanup-scan-seeding)
   passes INSERT/implicit-commit faults, independent complete schemas, registered
   version preservation and unchanged repeated pre-I/O seed recovery.
   [Dataset inventory pages](../design/transaction-rollback.md#dataset-orphan-cleanup-inventory-pages)
   pass eight cursor/version/commit faults, complete independent schemas, exact
   pre-I/O recovery, protected/prior receipt preservation and stale-response rejection.
   [Dataset deletion/attempt receipts](../design/transaction-rollback.md#dataset-orphan-deletion-and-failed-attempt-receipts)
   pass twelve UPDATE/implicit-commit faults, exact partial counters, current-only
   rollback, earlier receipt/clock preservation and pending-only recovery.
   [Removed-dataset receipts](../design/transaction-rollback.md#removed-dataset-deletion-receipts)
   pass four UPDATE/implicit-commit faults, exact partial counters, independent
   complete schemas, prior/unremoved preservation and pending-only recovery.
   [Canonical standalone compaction](../design/transaction-rollback.md#canonical-standalone-metadata-compaction)
   passes fifteen manifest/job/event/log/receipt/commit faults with independent
   complete schemas, exact count/scope recovery and immutable worker replay.
   Historical/binding/partial-batch/sweep compaction coverage and final
   evidence reconciliation remain open. The fencing
   UTC fix has a deterministic non-UTC decoder regression. The [timestamp audit](../design/timestamps.md)
   additionally verifies phase/completion events, current/historical manifest
   attempts, lease history, log metadata, both queue-history reads and nullable
   dataset-deletion responses before/after cleanup, artifact/orphan/version/
   multipart/dataset-upload retention clocks and fresh/replayed metadata expiry.
   Wider transaction/evidence
   reconciliation remains open.
2. Reconcile the remaining row-level assertions against their exact test bodies and
   recorded outputs, then publish the completed R06 decision. The tables above map
   the full surface but do not imply that every linked test ran in this slice.

R08 benchmarks, R09 Linux packaging/deployment/recovery and R10 tutorial/demo/user
validation are independent release deliverables. None is closed by this audit.
