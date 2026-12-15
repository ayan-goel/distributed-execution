# Dispatch v0.1 implementation and verification ledger

The contract is `Dispatch_Project_Spec.md`, sections 1–26. This ledger tracks
implementation evidence; unchecked items remain required work. GPU execution is
v0.2. Storage uses configurable S3-compatible endpoints and exact object versions;
development and testing must not require an AWS account.

## Working rule

For each atomic slice: define the acceptance test, observe the failure, implement,
run relevant tests and build/lint checks, inspect the diff, record evidence, commit.
Do not start implementing the next slice until the current gate passes. Split the
tasks below into smaller commits whenever they cross independently testable boundaries.
Never use a fake-runtime test as evidence for a real-runtime or multi-host gate.

## Remaining release order

The [release checklist](release-checklist.md) consolidates the remaining named
deliverables and fault evidence. It separates missing implementation from tests
already recorded here; historical slice statuses below are not a completion audit.

The full specification and ledger remain authoritative. Prioritize these gaps;
expand existing tests only to resolve a named requirement or observed defect:

1. Preserve the completed local dependencies (R01), multipart transfers/faults
   (R02), retention (R03), platform measurements/audits (R04) and named runtime
   fault matrix (R05) on the documented native-controller/strict-Linux topology.
2. Finish the contract/invariant/schema audit (R06), without repeating already
   established coverage. Linux-controller packaging/TLS deployment remains R09.
3. Preserve the completed CPU ML evaluation (R07) and add measured benchmarks
   (R08) with hardware, offered load, cache state, and limitations. The practical
   sweep establishes real workload use, separately from performance targets.
4. Finish release packaging/CI, backup and restore, operator documentation, and
   second-user tutorial (R09/R10), then audit specification sections 1–26.

## Ordered slices

| Task | Dependencies | Required acceptance evidence | Status |
| --- | --- | --- | --- |
| D01 build foundation | none | Pinned Go/Cargo builds, binary smoke checks, CI configuration | local gate passed; remote CI pending |
| D02 job and sweep contracts | D01 | Strict schema, unsafe input rejection, stable canonical hash, deterministic expansion | parser/expansion gates and published Job/server Sweep/CLI-local JSON Schema compilation, decoder boundary and field checks pass; wider R06 invariant/API audit remains open |
| D03 database invariants | D01 | Real PostgreSQL migrations up/down/upgrade; uniqueness, references, checks | core schema and migration runner gates passed; later feature tables pending |
| D04 worker protocol | D01 | Generated Go/Rust gRPC bindings; cross-language golden round-trip, drift check | wire and implemented mTLS service boundary gates passed; remaining handlers/client integration pending |
| D05 durable submission | D02,D03 | HTTP/CLI submission; 100 identical requests yield one job; changed payload conflicts | job admission, auth, image resolution, dataset bindings, filtered HTTP/CLI listing, wait exit codes, CLI attempt history, and paginated HTTP events gates passed |
| D06 worker identities | D03,D04 | Authenticated registration, session takeover/recovery; stale-session rejection | control-plane, Rust client, startup/health loop, operator drain, and project-scoped HTTP/CLI fleet listing gates passed; broader release audit pending |
| D07 acquisition | D03,D06 | Atomic assignment/reservations; concurrent quota/capacity races; acquisition replay | store, RPC, Rust client, sequential agent loop, and local operator policy switch passed; broader scheduler pending |
| D08 Docker adapter | D04 | Real bounded create/start/inspect/stop; ambiguous create reconciles one identity | pinned image pulls, staged inputs, RUNNING/FINALIZING coordination, actual daemon execution, rejected-start cleanup, and strict ext4 quota workspaces through a submitted Linux job passed |
| D09 leases | D06,D07 | Fresh DB-time expiry checks; delayed grants; local monotonic deadline enforcement | deadline, store/RPC/client, watchdog, periodic renewal, daemon execution, production lease reaper, and actual-worker control-channel partition gate passed; two-VM natural loss recovery passed; pause/runtime-failure matrix pending |
| D10 worker recovery | D08,D09 | Durable journal; agent kill/restart stops old containers before new capacity | agent-owned job kill/restart, fencing, container/workspace cleanup, and reservation release passed; broader recovery matrix pending |
| D11 artifacts | D03,D04 | Scoped grants; verified exact versions; stale publication rejection | grants, Rust single-part transfers, journaled publication, completion, public metadata, and verified CLI download gates passed; multipart and retention pending |
| D12 first real job | D05–D11 | CLI submit → gRPC → Docker → verified output → CLI download | full component chain passed with cached and absent public digests, real registry pull, and fixed fixture resolver; two-VM recovery/fencing passed; remaining release gates pending |
| D13 loss/retry | D09,D12 | Reaper/reconciliation; recorded retry; backoff/deadlines; nonretryable failure | reaper, natural lease expiry, real worker-loss retry, durable phase-timeout classification, and actual-worker startup/execution/finalization timeout gates on one Docker daemon passed; two-VM natural lease loss/retry passed; broader retry/fault matrix pending |
| D14 cancellation | D12,D13 | Both completion/cancellation race orders, repeat requests, uncertain cleanup | database race/replay and actual-worker running, pre-launch, and finalizing cancellation gates passed; dedicated-VM runtime audit pending |
| D15 logs | D08,D11 | Bounded queues/spool, noisy-job truncation, stream cursors, reconnect | catalog, HTTP cursor/tail gaps, binary format, private spool, Rust registration client, journaled delivery, bounded Docker follower, assembler, completion summary, CLI follow, pre-start capture, and live publication passed; reconnect/fault matrix pending |
| D16 datasets | D11 | Immutable registration/cache; corruption rejection; pin-aware eviction | ownership schema, upload/completion APIs, project-scoped resolution, real CLI registration, isolated worker cache, atomic store admission bindings, durable replay, archive assignment contract, worker validation, store assignment population, signed RPC grants, strict job-to-wire matching, real read-only Docker mount, startup cache reset, assignment-to-cache preparation, agent cache initialization, unlaunched transfer-failure completion, replay-binding validation, worker input acquisition path, HTTP submission, and one live dataset-to-output Docker job passed; dataset fault matrix still pending |
| D17 sweeps/metrics | D05,D13,D16 | Atomic 27-child sweep; 1000 cap; concurrency; fail-fast; finite scalar export | deterministic expansion, schema constraints, HTTP/CLI submission/replay, scheduler cap/terminal release, fail-fast, bounded CLI/HTTP progress/accepted metrics, CSV/JSON export, real worker metric ingestion, local 27-child success/fail-fast/worker-loss sweeps, immutable project-scoped retry lineage, atomic failed/cancelled-only store/HTTP/client/CLI retry, and local dataset-backed retry execution and two-VM strict recovery/fencing passed; broader fault audit pending |
| D18 placement | D07,D17 | Project fairness/aging, blockers, two real independent hosts without oversubscription | durable project round-robin, public 0–3 job priorities, eligible queue aging, bounded diagnostic storage, scheduler recording, and public historical blocker status and two-VM execution gates passed; broader placement audit pending |
| D19 faults/benchmarks | D14–D18 | Spec §21/22 runtime matrix, 27-job worker kill, stale result, measured benchmarks | local 27-child worker kill/natural lease recovery, delayed completion rejection after replacement, and actual-worker OOM/exit-137, invalid-output, and rejected-start gates passed; two-VM strict 27-child recovery and delayed-completion fencing passed; broader fault matrix and published measurements pending |
| D20 release | D19 | TLS/auth/permissions, retention, migrations/backups, packaging, tutorial, actual research run | pending |

## Release audit (all required)

- [ ] All CLI and HTTP interfaces in §4, §15 work, with authorization, pagination,
  machine-readable output, stable error codes, and documented wait exit codes.
- [ ] Every gRPC mutation in §16 validates identity and documents replay behavior;
  protocol versions and bounds are enforced.
- [ ] All eight §7.3 invariants hold under generated interleavings and real DB races.
- [ ] All twelve §17 fault scenarios have observed evidence.
- [ ] All ten §21.4 end-to-end gates have observed evidence.
- [ ] Runtime tests cover OOM, disk pressure, startup/execution/finalization timeouts,
  unsafe/missing outputs, control-channel partition, and agent restart.
- [ ] Security boundary in §18 is enforced, including non-root containers, no Docker
  socket exposure, read-only inputs/root, network policy, scoped transfers, and limits.
- [x] Strict scratch quotas verified on supported dedicated Linux filesystem/profile (Debian ARM64 ext4; live enforcement-loss fault gate remains open).
- [ ] All §20 root tasks and generated-binding drift checks work; CI covers declared
  Linux architectures. Benchmarks record conditions and actual results (§22).
- [ ] Deployment/upgrade/backup/restore/retention instructions verified (§19).
- [ ] Real research evaluation and second-user tutorial completed (§23, §26.3).

## Current environment and decisions

- Initial workspace contains only the specification; no prior implementation.
- Development host: macOS arm64. Docker Desktop is available. Its one daemon can
  verify integration but is not two independent workers and cannot prove that gate.
- Installed Rust 1.88.0; Go will be installed locally under ignored `.tools/`.
- Local PostgreSQL and object-store test instances must be isolated from existing
  user services. No production accounts or credentials are needed for development.
- Repository/license choice remains open; do not invent a public repository or license.

## Verification log

### D01: build foundation

- Installed official Go 1.27.1 locally after checking its published SHA-256;
  pinned Rust 1.88.0 with rustfmt/clippy. No system Go install was changed.
- Smoke test first failed because the build target did not exist. After bootstrap,
  all three binaries build, report the expected version, and reject invalid options.
- `make test lint smoke` passed locally using macOS Command Line Tools. There is
  no application behavior yet; the initial test gate is executable smoke coverage.
- CI workflow is checked in but remote CI cannot run until a remote is configured.

### D02a: job contract

- Added bounded JSON/YAML parsing, typed fields, path/resource/deadline validation,
  request normalization and SHA-256 identity, and the specification's job example.
- Tests first failed with missing parser/types. Added negative cases for unsupported
  GPUs/privilege/networking, traversal, overlapping outputs, duplicate keys, malformed
  types, retry bounds, and oversized/multiple documents.
- Two further regression tests reproduced JSON field-case acceptance and omitted
  retry-list round-trip failure; both now pass.
- `make test lint build` passed, including Go's race detector. A 5-second fuzz run
  executed 16,534 inputs with no failures. This establishes parsing, not admission,
  image resolution, authorization, or runtime containment.
- Contract and limits documented in `docs/contracts.md`. Sweep contract remains next.

### D02b: deterministic sweep expansion

- Added the embedded-template server contract; server decoding rejects client paths.
  Expansion sorts parameter keys, preserves value order, deep-copies children, and
  checks the 1000-job and 16-MiB bounds before unbounded work can accumulate.
- Tests first failed because sweep types/expansion did not exist. Tests now prove
  the 27 combinations and order, 1000-job boundary, independent child state, project
  matching, concurrency/failure policy validation, and rejection of invalid matrices.
- `make test lint build` passed with race detection. Runtime sweep accounting and
  transactional persistence remain D17; this gate proves pure expansion only.

### D03a: real PostgreSQL ownership constraints

- Added the core SQL migration and explicit destructive development rollback, with
  foreign keys, active-attempt uniqueness, positive resources, finite states, immutable
  identity/outcomes, and deferred ownership/reservation consistency checks.
- The integration test first failed because the schema was absent. Corrected a test
  startup race (the image's temporary server) and a fixture that unintentionally
  violated generation equality before reaching its intended uniqueness assertion.
- PostgreSQL 17.11 container tests passed: legal assignment/failure transactions;
  invalid values, duplicate owners/numbers, cross-job pointers, missing reservations,
  terminal mutation, and spec mutation all rejected with expected SQLSTATEs.
- Fresh migration, full rollback with no tables left, reapply, and repeated constraint
  tests passed. Go/Rust tests, builds, formatting, and static checks passed as well.
- Added `make integration`, its CI step, and `docs/database.md`. This gate does not
  establish scheduler concurrency correctness; those race tests remain required.

### D03b: transactional migration runner

- Embedded the SQL and added ordered, checksummed migrations under a dedicated
  PostgreSQL advisory lock. Unknown versions, checksum drift, and sequence gaps
  fail rather than silently accepting an incompatible database.
- Tests first failed for missing migration functions. Real PostgreSQL tests now
  pass for eight concurrent callers, repeat application, checksum mismatch, partial
  DDL rollback, incremental upgrade, and an older binary against a newer database.
- `scripts/test-store.sh` passed with Go race detection; `make test lint build`
  passed. The integration command runs schema and store suites in disposable DBs.
- Documented history/checksum behavior and test isolation in `docs/database.md`.

### D04a: generated Go/Rust worker protocol

- Defined all ten worker RPCs and explicit authority, session, phase, decision,
  upload, object-version, log-gap, and completion types. Generated checked-in Go
  bindings; Rust builds from the same proto using pinned Tonic/Prost dependencies.
- Golden test initially failed because bindings were absent. Go → Rust → Go now
  preserves all assignment fields, including Unicode and integers above 2^53/2^32.
- Clippy exposed a large generated acquisition enum. Inspected Prost's oneof path
  matching and configured only the assignment variant to be boxed; lint now passes.
- A concurrent Go module scan raced Cargo's incremental directory. Moved Cargo
  output into ignored `.local/cargo-target`, outside Go's `./...` traversal.
- `make test lint smoke` and `make generate-check` passed. Store integration tests
  passed again after shared Go dependencies changed. Existing pinned generator
  binaries are reused so drift checks do not require a network download each run.
- Documented protocol semantics, limits to enforce, version pins, and evidence in
  `docs/protocol.md`. Authentication and RPC boundary enforcement remain unimplemented.

### D05a: durable idempotent queue insertion

- Added database submission/recovery operations. The project-scoped endpoint/key,
  immutable resolved job, and first event commit atomically. Request hash and final
  execution hash remain distinct so resolving a tag does not change request identity.
- Tests first failed with missing operations. Real PostgreSQL now passes 100
  concurrent identical requests with exactly one job, key, and event; changed payloads
  conflict. Recovery reads the stored job after an uncertain submission response.
- Quota/missing-project/unpinned-image rejection and an injected event-insert failure
  leave zero partial jobs or keys. Race-enabled store tests and `make test lint build`
  passed. The current internal admission function rejects unresolved datasets.
- This is not a public submission endpoint yet. Project authentication, registry
  resolution, dataset manifests, HTTP integration, and CLI remain required.

### D05b: hashed project tokens and permissions

- Added a second migration for project-scoped API token hashes and audit events.
  Tokens use 256-bit random secrets, returned once, with read/submit/operator roles.
- Tests first failed with missing auth operations. Real PostgreSQL tests now pass
  for role separation, hash-only storage, unknown/revoked tokens, project disabling,
  cross-project revocation rejection, repeated revocation, and atomic audit records.
- Full schema migration/rollback/reapply and race-enabled store tests passed;
  `make test lint build` passed. No HTTP authentication endpoint is exposed yet.
- Added `docs/security.md` with implemented boundaries and remaining release work.

### D05c: immutable image admission

- Added approved-registry image resolution with bounded response bodies/deadlines,
  manifest digest verification, and outbound host checks covering auth and redirects.
- Tests first failed with missing resolver types. Unit tests and a real loopback
  registry now pass, including tag movement with old digest recovery, denied hosts,
  wrong digests, malformed responses, cancellation, and explicit development HTTP.
- `make test lint build` and race-enabled store/registry integration tests passed.
- Updated `docs/contracts.md` with resolution policy and documented its limits.

### D05d: authenticated HTTP admission

- Added bounded HTTP handlers for readiness, submission, and project-scoped job
  inspection. Request IDs, structured sanitized errors, request/body/concurrency
  bounds, a global rate cap, and read/submit role checks apply at the boundary.
- Tests first failed with missing handlers. Real PostgreSQL HTTP tests now pass for
  100 concurrent duplicate requests, role and tenant isolation, changed payloads,
  replay without registry access, unavailable resolution, and malformed/large bodies.
- `make test lint build` and race-enabled store/registry/API integration tests passed.
  Executable serving and CLI submission remain next; unresolved datasets still fail
  explicitly until their versioned admission slice is implemented.
- Added `docs/http-api.md` with the implemented contract and remaining endpoints.

### D05e: runnable control plane and operator commands

- Added database migration, project creation, token issuance/revocation, and HTTP
  serving commands. TLS is required outside explicit literal-loopback development;
  listen/registry configuration is checked before exposing a listener.
- Configuration tests first failed with missing parsing. Build, unit tests, static
  checks, and binary smoke tests now pass. Real database/registry integration covers
  command entry points, actual HTTP submission, graceful stop, restart, replay with
  the registry offline, and revocation observed by the running server.
- Added `docs/running.md`; README accurately describes the queue-only current state.
  Active execution and the full v0.1 deployment tutorial remain pending.

### D05f: bounded authenticated HTTP client

- Added a Go client for job submission and inspection with structured API errors,
  20-second request deadlines, bounded responses, stable caller-supplied submission
  keys, and validation of returned job IDs. It does not retry uncertain submissions
  automatically; callers must retain and reuse the original key.
- Client configuration requires HTTPS, with explicit literal-loopback HTTP for
  development. Redirects are rejected before forwarding credentials or job bodies;
  endpoint credentials/query strings and unsafe header values are rejected.
- Tests first failed because the client did not exist. Race-enabled tests now pass
  for redirect refusal, key preservation, API error fields, response size/malformed
  response rejection, and argument validation. The loopback redirect test requires
  network-enabled execution; `make test lint smoke` passed with that permission.
- CLI commands and client-to-server database integration remain the next slice.

### D05g: CLI validation, submission, and inspection

- Added offline validation, authenticated submission, and project-scoped job
  inspection commands with JSON output, bounded client calls, signal cancellation,
  and exit 2 on client errors. Submission prints a generated or explicit recovery
  key to stderr before sending; retries preserve job identity without registry access.
- Tests first failed with the missing CLI entry point. Unit tests now cover offline
  behavior, invalid usage, key preservation, JSON/diagnostic separation, and safe
  terminal errors. `make test lint smoke` passed, including actual-binary validation
  of a new deterministic CPU example.
- Race-enabled PostgreSQL/registry/server integration passed: CLI submission and
  inspection preserve the resolved digest and hash; restart followed by an offline
  registry retry returns the same job. Reviewed request bounds, credential handling,
  argument rejection, output errors, and dependency direction before committing.
- Expanded `docs/running.md` with the current CLI workflow and uncertainty recovery.
  This establishes durable admission only; jobs still cannot execute. D06 worker
  identities and session fencing are next, with remaining CLI commands tracked above.

### D06a: provisioned worker identities and policy storage

- Added a third migration for host resource/label policy, explicit project access,
  public certificate fingerprints, and worker audit events. Provisioning starts in
  REGISTERING and cannot itself make a host eligible for scheduling.
- Tests first failed because provisioning/authentication operations were absent.
  Real PostgreSQL tests now pass for 16 concurrent duplicate certificate enrollments
  with exactly one complete host, bounded project membership, unknown/revoked identity
  rejection, cross-host revocation denial, and idempotent revocation.
- Injected audit failures prove provisioning and revocation roll back completely.
  Platform/resource/label validation tests pass. `make test lint smoke integration`
  passed, including full migration rollback/reapply and all previous HTTP/CLI tests.
- Reviewed transaction scope, uniqueness, audit atomicity, credential separation,
  and the distinction between identity and execution authority. Documented the
  remaining mTLS/session enforcement in `docs/security.md`; this is an internal
  storage slice, not a running worker registration service.

### D06b: verified mTLS worker RPC boundary

- Added a bounded gRPC server constructor with mandatory TLS 1.3/client CA
  verification, provisioned leaf-fingerprint lookup, per-call revocation and
  certificate-validity checks, and host binding for all ten worker request types.
- Tests first failed with missing boundary helpers. Unit tests now cover expiry
  after handshake and nested identity binding. Real TLS/gRPC/PostgreSQL integration
  passes for identity propagation, impersonation rejection, unknown/revoked clients,
  oversized requests, and missing/untrusted/wrong-purpose client certificates.
- Review strengthened the TLS tests by enrolling invalid certificates before
  attempting the handshake, so database authentication cannot mask broken TLS.
  `make test lint smoke` and the expanded race-enabled store integration suite
  passed. No schema or wire-contract changes were needed for this slice.
- Documented security limits and verification scope in `docs/security.md`.
  The test service only echoes authenticated identity. Real registration/session
  transitions and executable listener wiring remain next; no worker execution is
  implied by this transport gate.

### D06c: durable session registration

- Added immutable session registration hashes and replay records, transactionally
  bound to the provisioned worker credential and capacity/label policy. Registration
  starts REGISTERING and does not expose schedulable capacity.
- Tests first failed for missing session operations. Real PostgreSQL now passes
  32 concurrent duplicates with one session, matching-incarnation request aliases,
  changed-claim conflicts, competing incarnation rejection, resource/label/protocol
  validation, transaction-time credential revocation, and injected-audit rollback.
- `make test lint smoke integration` passed, including fourth-migration rollback
  and reapply. Reviewed lock ordering, replay identity, and policy enforcement.
- Added `docs/worker-sessions.md`. Recovery/takeover, heartbeat reconciliation,
  registration RPC handlers, and executable wiring remain required.

### D06d: session recovery, explicit takeover, and fencing

- Added exact-source/exact-target operator approvals and automatic recovery only
  after session inactivity and expiry of all remaining active leases. Recovery
  serializes ownership locks, then reads fresh database wall time.
- Fencing atomically terminalizes old attempts, honors cancellation/retry policy,
  records capped exponential backoff with stable equal jitter, quarantines physical
  reservations, and starts a new unreconciled generation. Old session replay fails.
- Tests first failed for missing takeover operations. Real PostgreSQL now passes
  live-lease refusal, automatic recovery, live takeover, wrong-target rejection,
  retry/cancel/exhaustion outcomes, irreversible fencing, and injected-event rollback.
- The lock-wait regression explicitly observes a blocked recovery transaction,
  ends its lease after transaction start, then proves fresh-time evaluation. Reviewed
  transaction order, failure atomicity, retry bounds, and physical-capacity accounting.
- `make test lint smoke integration` passed; the strengthened deterministic lock
  test also passed in the race-enabled integration suite. Fifth-migration rollback
  and reapply passed. Updated `docs/worker-sessions.md`; heartbeat reconciliation
  and registration RPC/executable integration remain required.

### D04b: ordered heartbeat wire reports

- Added additive field 7, `report_sequence`, to heartbeat requests. Its per-session
  monotonic value will reject delayed observations and permit bounded replay state
  without storing every liveness tick. Exact retries retain sequence/request/payload.
- Regenerated Go and Rust bindings. `make generate generate-check test lint smoke`
  passed, including cross-language round-trip and generated-code drift checks.
- Documented sequence range and replay rules in `docs/protocol.md`. Database and
  handler enforcement are the next slice; the wire field alone grants no behavior.

### D06e: ordered heartbeat readiness and cleanup

- Added bounded, canonical inventory reports with durable monotonic sequence
  enforcement. Exact replay cannot refresh liveness or reapply cleanup; stale and
  changed reports are rejected. Credential/session authorization is rechecked.
- Readiness now depends on health, disk pressure, drain, and reconciliation.
  Unknown/old/expired/cancelled executions receive stop instructions. Only a newer
  session's complete healthy reconciliation can release fenced predecessors'
  quarantined reservations; a session cannot release its own uncertain capacity.
- Tests first failed for missing heartbeat operations. Real PostgreSQL tests pass
  for readiness/health/drain, ordered replay, old-session rejection, cleanup gating,
  unchanged leases/active reservations, same-session quarantine preservation, and
  injected-audit rollback of cleanup and report identity. Unit tests cover inventory
  bounds and order-independent hashes.
- `make test lint smoke integration` passed, including sixth-migration rollback
  and reapply. Reviewed lock order, replay effects, physical-capacity preservation,
  and the separation between heartbeat liveness and execution leases. Documented
  contracts and pending runtime/RPC enforcement in `docs/worker-sessions.md`.

### D06f: registration and heartbeat through mTLS gRPC

- Added service handlers that require transport identity, enforce exact MiB and
  signed database integer bounds, call the verified store transitions, and expose
  stable sanitized error reasons. Other worker RPCs remain explicitly unimplemented.
- Tests first failed for the absent service. Unit tests reject direct calls without
  transport identity. Real mTLS/gRPC/PostgreSQL integration passes for registration,
  readiness, malformed resource/sequence claims, server restart replay, live-session
  conflict, operator-approved takeover, and old-session heartbeat rejection.
- `make test lint smoke` and the expanded race-enabled integration suite passed.
  Reviewed field conversion, context authorization, error mapping, and replay
  semantics. Updated security/session documentation with implemented boundaries.
- Executable listener/provisioning/takeover commands and the Rust session client
  remain next. This is a working control-plane RPC service, not container execution.

### D06g: worker operator commands

- Added certificate-based worker enrollment, idempotent credential revocation,
  and exact-source/exact-target takeover approval to `dispatch-server`. Enrollment
  accepts only bounded public client-certificate PEM input; private keys stay local
  to the agent. Resource/project/label policy uses the verified store operations.
- Tests first failed for the absent certificate reader. Unit tests now reject
  private keys, CA/server-only leaves, missing files, and oversized input. Real
  PostgreSQL command tests enroll a host, register it, approve and complete takeover,
  revoke its credential twice, and observe authentication rejection.
- `make test lint smoke` and race-enabled integration passed. Reviewed certificate
  handling, authority scope, duplicate labels, and command output. Added the operator
  workflow and its current limits to `docs/running.md`.

### D06h: combined HTTP and worker gRPC executable

- Added optional worker listener flags with mandatory certificate/key/client-CA
  configuration. HTTP development mode does not weaken worker mTLS. Both TLS setups
  load and both ports bind before announcing readiness; either listener failing
  shuts down the other. Both share a bounded graceful shutdown budget.
- Config tests first failed on the missing flags. Unit/build checks and real
  PostgreSQL command integration now pass for HTTP readiness, mTLS registration
  and heartbeat, restart/replay, live operator revocation, and bad-TLS startup.
- Review found a nil gRPC pointer on forced HTTP-only shutdown. A blocked HTTP
  request reproduced the panic; the fix and regression test pass. `make test lint
  smoke` and the race-enabled command/database integration suite passed afterward.
- Reviewed startup failure cleanup, mTLS isolation, listener lifetime, and pool
  shutdown ordering. Updated the operator/session docs with runnable commands.

### D06i: Rust mTLS registration and heartbeat client

- Added an HTTPS-only Tonic client with explicit CA/client identity, five-second
  connection/RPC deadlines, bounded messages, stable caller-owned retry identities,
  registration authority checks, and host-scoped cleanup-response validation.
- Tests first failed for missing client operations. Unit tests cover endpoint
  policy, response identity/protocol, cleanup scope/bounds, and retry categories.
  The real Rust fixture registers and replays heartbeats through the Go executable
  against PostgreSQL, including process restart replay, unrelated CA rejection,
  credential revocation, and stalled TLS/RPC deadlines. It stays quarantined and
  unreconciled; no runtime execution/cleanup claim is made by this fixture.
- Reviewed explicit trust roots, credential-safe diagnostics, unchanged dependency
  versions outside the added TLS graph, replay identity, and cleanup authority.
  `make test lint smoke` and the expanded race-enabled database/integration suite
  passed, including both five-second stalled-transport cases.
  Documented the library contract and remaining runtime/agent-loop work in
  `docs/worker-sessions.md`. Full v0.1 scheduling/execution/release gates remain open.

### D07a: transactional assignment and acquisition replay

- Added credential/session-checked acquisition with resource/placement/quota filters,
  physical quarantine accounting, strict scratch policy by default, and atomic
  attempts/reservations/job state/events/request identity. Queue backfill selects a
  fitting job before a blocked candidate; final fairness and sweep limits remain
  explicit D18/D17 dependencies rather than claims of this store slice.
- Tests first failed for missing acquisition types/operations. Real PostgreSQL
  tests exercise 16 concurrent exact replays, concurrent fresh requests, separate
  capacity dimensions, shared project quotas on two worker identities, stable
  no-work replay, expired/cancelled/fenced/revoked authority, and audit rollback.
  A lock-observed expiry race checks fresh database time after a blocked replay.
- Documented the transaction, replay decisions, scratch policy, verification scope,
  and remaining runtime/fairness integration in `docs/acquisition.md`.
- Reviewed credential/session scope, replay authorization, lock order, fresh time,
  capacity arithmetic, project accounting, and rollback boundaries. `make test lint
  smoke` and the expanded race-enabled PostgreSQL integration suite passed.

### D07b: authenticated acquisition RPC

- Wired AcquireWork into the mTLS service and executable with an explicit strict
  scratch policy. Responses preserve authoritative identity, canonical spec/hash,
  pinned image, argv, byte-based resources, and remaining lease/phase durations.
  Expired/submillisecond deadlines reject execution; unknown or ambiguous outcomes
  cannot silently become a zero-valued wire grant.
- Tests first failed for the missing response adapter. Unit tests cover transport
  identity, field conversion, deadline underflow, and invalid outcomes. Real mTLS
  integration covers empty-queue replay after admission, acquisition, server restart
  replay without lease renewal, cross-worker rejection, expired leases, and takeover.
- Assignment inventory recovery and the Rust acquisition loop remain next. Reviewed
  identity binding, integer conversion, deadline semantics, and policy defaults.
  `make test lint smoke` and the real PostgreSQL/mTLS integration suite passed.

### D07c: bounded assignment recovery pages

- Added current-session assignment inventory with stable UUID pagination, default
  32/maximum 64 candidates per page, conservative spec-byte budgeting, and exact
  protobuf message limits. Pages recheck authority without renewing leases or
  releasing reservations. Empty pages advance past non-actionable candidates.
- Added backward-compatible request page-size/cursor and response continuation
  fields, regenerated Go/Rust bindings, and extended the cross-language round-trip
  fixture to preserve a recovery page's assignment and cursor.
- Tests first failed for missing inventory operations/response conversion. Real
  PostgreSQL tests cover ordered continuation, repeat reads without renewal, large
  page splitting, expired/phase-expired/cancelled omission, retained reservations,
  invalid cursors/counts, stale sessions, and revocation. mTLS tests recover after
  server restart and reject cross-worker, oversized-count, expired, and old-session
  requests. Unit tests enforce exact encoded message bounds.
- Reviewed lock ordering, cursor progress, per-page authorization, bounded payloads,
  and the distinction between omitted authority and physical cleanup. Documented
  that the future agent must pause acquisition during recovery and process all pages.
- `make generate generate-check test lint smoke` and the expanded race-enabled
  PostgreSQL/mTLS suite passed, including full traversal of byte-limited pages with
  no skipped or repeated assignments.

### D09a: conservative local authority windows

- Added a send-time-based lease/phase deadline primitive ahead of Rust acquisition
  so incoming grants cannot start a fresh lease on receipt. It applies the specified
  five-second lease margin, preserves short phase timeouts, and rejects late grants,
  invalid ranges, backwards time, and arithmetic overflow.
- Linux uses suspend-aware CLOCK_BOOTTIME through the existing pinned libc version.
  Non-Linux builds remain protocol-development fixtures. Tests first failed for
  missing clock/deadline types, then passed for deterministic delay/expiry/clock
  cases and the actual OS clock path.
- `make test lint smoke` passed. The exact module also compiled and passed its five
  tests inside the pinned official Rust 1.88.0 Linux arm64 container with no network.
  Added that platform check to `make integration` and documented sources, semantics,
  platform limitations, and remaining supervision/renewal work in `docs/worker-leases.md`.

### D07d: Rust acquisition and paginated recovery client

- Added bounded, deadline-aware acquisition and assignment-page operations over the
  existing mTLS channel. Validates session/attempt identity, resources, argv, pinned
  image, known outcomes, page ordering, and cursor progress. Expired grants retain
  identity for reconciliation without returning execution authority.
- The Go executable/PostgreSQL integration fixture verifies stable empty-queue
  replay, three acquisitions, exact request replay without duplicate attempts,
  single-item recovery traversal, and expired replay fencing. A separate mTLS
  service deliberately delays a grant past its usable lease; the Rust client rejects
  it. These fixtures do not claim physical execution or runtime health discovery.
- Reviewed identity binding, bounded decoding, monotonic send-time authority,
  independent page-count/order checks, and incremental recovery. A regression test
  exposed acceptance of NUL in image names; image control characters now fail closed.
- `make test lint smoke` and the real PostgreSQL/mTLS integration suite passed;
  workspace checks passed again after the image-validation fix. Documented contracts
  and remaining full spec validation, journal, runtime, and supervisor requirements
  in `docs/acquisition.md`, `docs/worker-leases.md`, and `docs/worker-sessions.md`.

### D08a: validated worker execution settings

- Added strict, bounded execution JSON decoding with exact-byte SHA-256 verification,
  typed runtime settings, and agreement checks against the image/argv/resource wire
  fields. Both Rust acquisition paths require validation and recheck authority after
  parsing. Nonempty inputs remain explicitly unsupported until dataset staging.
- Tests first failed for the missing execution module, then passed for hash and wire
  mismatch, literal arguments/Unicode environment values, unsafe paths, overlapping
  outputs, forbidden networking, timeout/retry bounds, reserved environment names,
  ambiguous JSON, and payload bounds. Real Go-canonicalized specs (including escaped
  HTML and Unicode characters) passed through the executable/PostgreSQL/mTLS fixture.
- Reviewed resource conversion bounds, duplicate-key handling, immutable access to
  validated settings, environment-safe errors, input rejection, and lease expiry
  during parsing. Pinned Serde/JSON dependencies and reused the existing ring version
  for hashing; the lockfile does not upgrade existing dependency versions.
- `make test lint smoke` and the expanded race-enabled PostgreSQL/mTLS suite passed.
  Recorded contracts, sources, and remaining runtime enforcement requirements in
  `docs/execution-spec.md`. Docker operations, the journal, and supervision are next;
  no container-execution or full v0.1 release gate is claimed by this slice.

### D08b: Docker container lifecycle and restrictions

- Added a runtime abstraction and Bollard-backed local-socket adapter with negotiated
  API version, Linux capability checks, deterministic attempt names, immutable
  ownership/spec labels, and bounded create/start/inspect/wait/stop/kill/log/remove
  operations. The builder applies non-root execution, CPU/memory/PID limits, disabled
  network, dropped capabilities, no-new-privileges, read-only root/inputs, bounded
  temporary storage, and daemon-side log rotation.
- Tests first failed for the missing runtime module. Real Docker fixtures now cover
  concurrent create/replay, foreign ownership/spec rejection, successful execution and output,
  kernel security/resource settings, bounded separate logs, terminal-start rejection,
  stop/kill/removal, expired authority, and OOM classification distinct from SIGKILL.
- A mock daemon commits create then drops its reply; the adapter recovers by name
  without allocating a second container. Real concurrent creation exposed Docker's
  name-reserved-but-not-inspectable interval; bounded lookup retries handle it, with
  a deterministic delayed-visibility mock regression. The concurrent-start test exposed
  duplicate starts; a bounded inspect/start gate fixes that race. A real resource-
  drift test exposed cleanup rejection; immutable ownership now permits cleanup
  while changed launch settings remain rejected. A stalled request respects the
  shorter local authority deadline.
- Reviewed mutation ownership, deadlines and ambiguity, input-free workspace mounts,
  resource conversions, non-root/security settings, cleanup after expiry/drift,
  dependency changes, and fixture isolation. New dependencies compile on pinned
  Rust 1.88.0; existing locked versions remain unchanged.
- `make test lint smoke` and `make integration` passed, including the Linux clock,
  real Docker lifecycle, fresh/rollback/reapply migrations, and PostgreSQL/mTLS
  regressions. Added the runtime fixture to integration and documented observed
  evidence and limits in `docs/docker-runtime.md`.
- This is cached-image execution using explicitly soft development workspaces.
  Image staging, strict filesystem quotas, production journaling/recovery, live
  supervision, artifact transfer, and independent-host release gates remain open.

### D09b: transactional lease renewal and bounded replay grants

- Added migration 0007 and `store.RenewLeases` for 1–64 authorities per current
  worker session. Only current active, unexpired, uncancelled attempts renew; all
  other members receive explicit decisions with no execution authority.
- Persisted original batch grants and a canonical authority-set hash. Concurrent
  retries return the original remaining authority, preserve caller order, and
  cannot borrow a newer renewal's expiry. Changed payloads conflict; revoked or
  replaced sessions cannot replay authority. New periodic renewals use fresh UUIDs.
- Renewal avoids the scheduler advisory lock and worker row lock. Sorted job and
  attempt locks coordinate recovery; fresh database wall time follows lock waits.
  Phase deadlines, physical reservations, and worker readiness remain unchanged.
- First tests failed for the absent API; after implementation, race-enabled real
  PostgreSQL tests passed. Additional tests verified observed-lock expiry and
  takeover races, overlapping opposite-order batches, rollback of both leases on
  injected history failure, unknown attempts, corrupt history, and independence
  from held scheduler/worker locks. Validation also covers batch/identity bounds.
- `sh scripts/test-store.sh`, `sh scripts/test-schema.sh`, and `make test lint smoke`
  passed. The initial sandboxed workspace check could not bind an existing local
  HTTP test listener; rerunning with local socket access passed. No production
  services were modified; the scripts removed their disposable test containers.
- Documented behavior, locking, replay identity, verification, and pending retention
  in `docs/worker-leases.md`. Renewal RPC/client/loop, reaper, supervisor, and all
  remaining full v0.1 gates stay open.

### D09c: authenticated lease renewal RPC

- Wired the existing `RenewLeases` protocol method into the verified store path.
  mTLS identity binding, live credential checks, nested session ownership, batch
  limits, generation overflow checks, and stable RPC errors protect the boundary.
- Converted remaining authority to signed, floored milliseconds before unsigned
  wire encoding. Rejected and submillisecond grants expose no execution duration;
  unknown decisions and out-of-policy grants fail closed.
- Added failing wire tests before implementation. Unit checks now cover identity,
  duration underflow/flooring, explicit rejection decisions, and malformed results.
- Extended the real mTLS/PostgreSQL service test to renew a job, restart the service,
  replay the same request, and confirm durable expiry is unchanged. It rejects
  invalid batch sizes/duplicates, generation overflow, cross-worker/session claims,
  changed replay payloads, expired leases, old sessions, and revoked credentials.
- `sh scripts/test-store.sh` and `make test lint smoke` passed. Reviewed the adapter
  and documented response/error semantics in `docs/worker-leases.md`. No protocol
  regeneration was needed because this method already existed in the contract.
- Next: Rust renewal client with per-attempt conservative authority windows, then
  its production maintenance/supervision integration. Full v0.1 remains open.

### D09d: Rust renewal client and delayed-grant rejection

- Added `ControlClient::renew` with bounded validated batches and caller-owned
  operation identities. It checks complete result tuples/count/order and rejects
  malformed responses before returning any grants. Renewal outcomes distinguish
  live immutable identity/window pairs, explicit server rejections, and locally
  expired grants that carry only cleanup identity.
- Reused the existing request-send monotonic authority calculation and five-second
  margin, then rechecked windows after full response validation. Kept periodic
  scheduling and runtime supervision outside the transport method.
- Tests first failed for the missing API. Rust unit tests now cover identity/batch
  validation, substituted/reordered/missing results, invalid decision/duration
  bounds, and mixed live/rejected/expired outcomes. A direct local compile initially
  selected the unconfigured Xcode toolchain; using the already-established
  DEVELOPER_DIR=/Library/Developer/CommandLineTools resolved the linker setup.
- Extended the real Rust work probe to renew and retry each acquired job through
  mTLS. PostgreSQL verifies one original grant record per UUID and unchanged exact
  expiries after replay. Added a separate delayed-renewal response case: 200 ms
  delivery exceeds the 100 ms usable window after the local margin, and the real
  client rejects execution authority despite a successful RPC.
- `sh scripts/test-store.sh` and `make test lint smoke` passed; clippy reported no
  warnings. Reviewed full-tuple binding, unsigned bounds, batch publication, and
  elapsed-time handling. Updated `docs/worker-leases.md` and `docs/acquisition.md`.
- The production renewal loop, per-attempt supervision, durable journal, reaper,
  and remaining full v0.1 gates are still required. No container execution or
  termination-at-expiry gate is claimed from a protocol fixture.

### D08c: fenced attempt phase transitions

- Added migration 0008 for immutable container bindings and durable phase-report
  identities, plus `store.ReportPhase` for startup, running, and finalization.
  Startup acknowledgement preserves the assignment timeout; forward transitions
  use configured deadlines without renewing leases or releasing reservations.
- Reports validate full ownership, current session, fresh post-lock database time,
  cancellation, container identity, and exit status. Replays return current progress
  without regression or deadline resets. Fast-exit processes may move directly from
  STARTING to FINALIZING with a container ID and exit status.
- The store gate first failed for missing types/API. Real PostgreSQL tests now pass
  for concurrent replay, cross-attempt event-ID conflicts, deadline bounds, terminal
  outcomes, cancellation/expiry, stale authority, immutable container identity,
  changed exit evidence, and transaction rollback on injected event-write failure.
  An observed lock-wait expiry test proves transaction-start time is not used.
- Confirmed phase reporting does not wait on held scheduler or worker row locks.
  Reviewed event-claim/FK ordering and fresh-time evaluation after replay waits.
  Shared only the existing current-session check and ownership-lock helpers with
  renewal; the phase path does not touch capacity or publication.
- `sh scripts/test-store.sh`, `sh scripts/test-schema.sh`, and `make test lint smoke`
  passed. Documented semantics, replay, transitions, verification, and worker
  integration requirements in `docs/worker-phases.md`.
- Phase RPC/client, journaling, production renewal/supervision, and all remaining
  v0.1 release gates stay open. A database phase report is not runtime evidence.

### D08d: authenticated phase-reporting RPC

- Connected the existing `ReportPhase` RPC to the verified store. The adapter
  binds mTLS worker identity, rejects unreportable/unknown phases and unsigned
  generation overflow, and preserves explicit zero versus absent exit status.
- Added strict decision/state mapping so malformed internal results cannot become
  accepted progress or invented terminal outcomes. Unknown tuples may omit state
  only with FENCED; terminal decisions must name an actual terminal phase.
- Added failing adapter tests before implementation. The real mTLS/PostgreSQL
  workflow now reports startup/running, replays old progress, restarts the service,
  replays again, and finalizes with zero exit status verified in the database.
  Invalid evidence, changed payloads, cross-host claims, expiry, replaced sessions,
  and live credential revocation are rejected through the transport.
- `sh scripts/test-store.sh` and `make test lint smoke` passed. Reviewed nil request
  handling, enum conversion, optional-field preservation, and error mapping.
  Documented RPC semantics and evidence in `docs/worker-phases.md`.
- Rust phase reporting, journal/supervisor integration, and full v0.1 remain open.

### D08e: Rust phase client and cross-language progress replay

- Added `ControlClient::report_phase` using the existing bounded mTLS transport.
  It validates event/authority identifiers, signed generation bounds, phase-specific
  container and exit evidence, and consistent decision/state responses. Accepted
  replies can acknowledge later progress but cannot regress or invent completion.
- Returned a typed progress status with no execution window. Stable event IDs and
  exact payload retention remain the caller/journal's responsibility; the transport
  method does not retry, renew leases, or update a supervisor implicitly.
- Added failing Rust tests before implementation. Unit tests now check invalid
  authority/evidence, explicit zero versus absent exit status, malformed enums,
  regressing acknowledgements, and inconsistent terminal/active decisions.
- Extended the real Rust/Go/PostgreSQL protocol fixture with three phases and retries
  per attempt. Database assertions verify three finalizing attempts with zero exit
  status and exactly nine report records/events despite duplicate delivery.
- The delayed-renewal fault fixture initially returned an old requested phase after
  later progress, preventing the test from reaching its intended delay. Corrected
  the fixture to retain monotonic phase state; delayed renewal rejection now passes
  alongside the real database workflow. Synthetic fixture evidence does not count
  as actual container observation or the production supervisor gate.
- `sh scripts/test-store.sh` and `make test lint smoke` passed. Reviewed transport
  deadlines, optional evidence, state ordering, and separation from lease grants.
  Updated `docs/worker-phases.md` and `docs/acquisition.md`.
- Next required integration includes the durable journal and per-attempt supervisor;
  periodic renewal, recovery/reaping, storage/publication, and full v0.1 stay open.

### D10a: durable attempt evidence and phase retry identities

- Added a bounded private attempt journal with exact assignment/spec bytes,
  immutable container and exit/OOM evidence, and durable phase-report UUIDs and
  payloads. Assignment replay preserves evidence; conflicting data is rejected.
  Stored transport timing is zeroed so reopening cannot restore lease authority.
- Updates sync a complete framed/checksummed replacement, rename it on the same
  filesystem, and sync the directory before returning. An exclusive permanent
  flock inode protects ownership; ambiguous write errors poison the current handle.
  Private modes, ownership, link count, canonical paths, frame bounds, and semantic
  validation protect recovery. Trusted ancestors remain an installation requirement.
- Native tests cover replay, ordering, fast exit, budgets, unsafe files, corruption,
  and concurrent owners. Injected failures at five commit steps recover a whole old
  or new record. Killing a separate owner process releases the lock and preserves
  the exact saved retry identity. Review fixed a readiness-marker race in that test.
- Added a complete Linux worker gate to `make integration`, using an anonymous
  Linux volume on Docker Desktop. Initial runs exposed rustup component setup on
  the read-only root and a Linux-only crate missing from the native cache. Selecting
  the image's installed toolchain and fetching locked target dependencies before
  offline compilation resolved both. Protoc archives use official pinned checksums.
- `make test lint smoke` and `make integration` passed. Integration includes Linux
  journal/clock tests, real Docker execution/resource enforcement, fresh/down/up
  migrations, and real PostgreSQL/mTLS Go/Rust workflows. The final test-marker fix
  also passed the focused native journal and clippy gates.
- Documented format, write ordering, caller responsibilities, resource bounds,
  verification, and limitations in `docs/worker-journal.md`. These tests establish
  process/error recovery, not power-loss durability. Session persistence, production
  supervision, old-container cleanup, completion retention, and full v0.1 remain open.

### D10b: runtime discovery and old-session cleanup

- Added bounded worker-label inventory with fresh full-ID inspection, stable ordering,
  exact ownership/image/spec/profile validation, and a distinct cleanup-only handle.
  More than 1024 entries, duplicates, malformed metadata, and daemon failures cannot
  become a complete snapshot. Listing plus inspection has one five-second deadline.
- Added idempotent previous-session forced removal after ownership revalidation;
  current-session containers are refused. Forced removal handles paused executions
  without resuming them, disables volume deletion, and verifies actual absence.
  Callers must establish server fencing before using this path and repeat inventory
  before reporting reconciliation complete.
- The acceptance test first failed because the recovery API did not exist. Real
  Docker tests now discover and remove paused, created, and exited old containers
  through a fresh client while preserving current-session and foreign-worker work.
  Fixtures use isolated job/worker identities and retain the existing narrow cleanup.
- Unix-socket fault tests cover truncated/duplicate/foreign inventory, ten malformed
  identity cases, changed ownership, missing containers, uncertain delete replies,
  false delete success, and stalled discovery. An initial parallel test exposed
  timestamp collisions in fixture names; an atomic counter removes that ambiguity.
- `make test lint smoke`, `sh scripts/test-runtime.sh`, the final focused native
  recovery/clippy gate, and `sh scripts/test-worker-linux.sh` passed. Checked the
  pinned Bollard query source for list limits/filtering and forced-delete semantics.
  Documented caller preconditions, bounds, retention, and evidence in
  `docs/docker-runtime.md`.
- This verifies the runtime recovery component, not the full agent restart protocol.
  Session persistence, registration/heartbeat orchestration, supervisor integration,
  storage/publication, and the remaining v0.1 acceptance gates stay open.

### D10c: durable registration and fresh incarnation identity

- Added private bounded `.session` metadata using the verified journal commit path.
  Beginning an incarnation persists generated request/session UUIDs and complete
  registration claims before exposing the request. A handle cannot begin twice.
  Registration acknowledgement records only matching identity and generation;
  replay is idempotent and changed generation conflicts.
- Reopening exposes the preceding request as history, including an uncertain
  registration, but cannot acknowledge that old incarnation. A replacement writes
  fresh IDs and retains the predecessor ID without modifying attempt evidence.
  Server recovery remains responsible for fencing; saved readiness/lease authority
  is never restored. Missing worker identity with session metadata is corruption.
- Tests first failed for the missing API. Native and Linux tests now cover exact
  request fields across reopen, retry/acknowledgement conflicts, invalid claims,
  corruption without overwrite, and prior attempt preservation. The killed-owner
  subprocess test additionally proves an unacknowledged session survives process
  death and the replacement chooses a different incarnation.
- Cross-checked bounds against the Go registration contract, including 128-byte
  ASCII label keys with uppercase support, whole-MiB resources, and scratch
  capability exclusivity. Session protobuf map ordering is intentionally not treated
  as canonical bytes; replay preserves values and IDs and the server hashes
  normalized claims. Session metadata adds at most 64 KiB plus framing outside the
  attempt byte budget.
- `make test lint smoke` and `sh scripts/test-worker-linux.sh` passed. Updated
  `docs/worker-journal.md` and `docs/worker-sessions.md`. No worker RPC or database
  semantics changed in this slice. Production startup orchestration, heartbeat and
  supervisor loops, storage/publication, and all remaining v0.1 gates stay open.

### D10d: actual worker startup, cleanup, and health loop

- Added `dispatch-worker run --config FILE --dev-soft-scratch` with bounded strict
  configuration, explicit TLS credentials, private nonoverlapping state/workspace
  directories, and durable fresh-incarnation registration. The development flag
  prevents implying that quota-backed scratch or the release profile is complete.
- Connected the verified journal, mTLS client, and Docker recovery adapter. The
  process persists its acknowledgement before readiness, interleaves heartbeats
  with one-container cleanup steps, and requires a fresh empty healthy inventory
  plus server agreement before announcing READY. CPU/memory/architecture claims
  are checked against Docker; workspace space checks report pressure conservatively.
- Added stable heartbeat sequences/request IDs across uncertain replies. Cleanup
  continues while retrying an unchanged pending report. Registration retries use
  the same durable identity, including while SESSION_ACTIVE awaits automatic
  recovery or explicit operator approval. Revocation/fencing errors remain terminal.
- Configuration tests first failed because the agent module did not exist. They
  now cover bounds, unknown/duplicate fields and labels, HTTPS/local paths, and the
  required development profile. Local file errors omit paths/content; key files
  reject public permissions, foreign ownership, symlink leaves, and hard links.
- The real process integration test uses PostgreSQL, mTLS, and an old Docker
  container. It approves exactly the emitted replacement session, verifies cleanup
  before any complete health report, observes generation 2 and one registration,
  loses a committed heartbeat reply and checks replay, rejects a second process
  sharing state, and verifies process exit after credential revocation. `store-test`
  now builds worker binaries in addition to its protocol fixtures.
- `make test lint smoke` and `make integration` passed, including Linux worker
  tests, real Docker checks, fresh/down/up migrations, and all Go/Rust PostgreSQL
  workflows. Documented setup, retries, state events, and limitations in
  `docs/worker-agent.md`, with links from the running/session/journal documentation.
- The old container in this test is fixture-created. The agent-owned job kill/restart
  gate still depends on acquisition and supervision. This worker reports readiness
  but does not yet acquire work. Strict scratch, signal shutdown, leases during
  active work, storage/publication, and the remaining complete v0.1 gates stay open.

### D09e: live-container authority watchdog

- Added a bounded watch channel for exact attempt identity and live authority.
  Typed renewal updates cannot revive an expired window or overwrite a stop.
  Server rejection, controller loss, expiry, and runtime uncertainty cause immediate
  kill followed by an independent bounded inspection. Unconfirmed cleanup remains
  explicit; the watchdog does not publish results, release reservations, or delete
  containers and evidence.
- Tests cover stalled and slow inspections, identity mismatch, late renewal,
  continuing valid renewal, all three rejection decisions, and uncertain cleanup.
  The real Docker fixture starts a sleeper, expires its synthetic local grant,
  observes confirmed termination, and independently checks that it is stopped.
  This is component evidence, not a real control-channel partition gate.
- Reviewed the pinned Tokio watch implementation: `send_if_modified` serializes
  state changes under its write lock. Runtime futures remain pinned across deadline
  checks so slow inspections are not continually restarted. Checks use the earlier
  of remaining authority and 100 ms; cleanup has separate five-second budgets.
- Verification handles from the preceding turn were no longer available, so fresh
  `make test lint smoke` and `make integration` runs supplied current evidence.
  Native testing exposed same-tick temporary-directory collisions in the existing
  Docker fault fixture. Added a process ID and atomic counter to its timestamp name;
  focused fault tests, final native checks, and final Linux worker tests passed.
  The full integration run also passed Docker, migrations, and PostgreSQL workflows.
- Documented the component and its limits in `docs/worker-supervision.md` and linked
  it from lease documentation. Periodic batched renewal, durable launch coordination,
  agent acquisition, reaping, finalization, and the remaining v0.1 gates stay open.

### D09f: periodic bounded renewal and watchdog authority updates

- Added `ControlClient::maintain_leases` for fixed same-session batches of 1–64
  attempt controllers. Renewal starts immediately, then runs every five seconds
  with a five-second RPC bound. Retryable failures wait one second and replay the
  same UUID, order, and payload, including members that finish during uncertainty.
  Resolved batches use a new UUID and omit inactive consumers on the next period.
- Connected validated grants/rejections to the watchdog channel. Transport failure
  cannot extend local deadlines. Fatal protocol/authentication/clock errors stop
  authority; exhausted or closed consumers retire. Added safe client cloning for
  independent RPC tasks sharing the existing authenticated Tonic channel.
- Added a drop guard that stops retained authority even when another owner holds
  cloned senders. Review identified cancellation before the first future poll as
  a gap: its regression test failed, then passed after constructing the guard before
  returning the future. The future remains `Send` and is spawned by the real probe.
- Tests first failed for the missing renewal loop. Eight unit tests now cover exact
  replay and changed membership, 64/65-member boundaries, empty/duplicate/cross-session
  input, outage expiry, stalled RPCs, fatal/malformed responses, and both cancellation
  timings. Existing supervisor and validated-client tests cover sticky rejection,
  late grants, exact identity, and runtime termination.
- Added a real Rust subprocess/mTLS/PostgreSQL test. It reads two live assignments,
  loses a committed renewal reply, verifies exact retry, observes the next period's
  new identity, expires database authority, and checks fencing ends the loop. Three
  RPC calls create exactly two durable renewal records. Readiness is fixture-seeded;
  this test does not launch containers or prove active-job recovery.
- `make test lint smoke` and `make integration` passed. After the cancellation fix,
  final native test/lint/smoke, Linux worker tests, and the race-enabled real
  PostgreSQL/mTLS suite passed again. Documented lifecycle, timing, batching, and
  cancellation in `docs/worker-leases.md` and updated supervisor links.
- Durable launch/phase coordination, acquisition orchestration, cross-batch scheduling,
  finalization, reaping, and all remaining v0.1 release gates stay open. The startup
  command still reports readiness without acquiring jobs.

### D10e: serialized asynchronous journal access

- Added cloneable `AsyncJournal` ownership for attempt operations and registration
  acknowledgement. One shared semaphore is acquired asynchronously before spawning
  blocking work, so only one journal operation per worker occupies the blocking
  pool. The journal mutex and existing file lock preserve exclusive ownership and
  poison semantics across all handles.
- The blocking closure retains its permit and journal reference even if its async
  caller is cancelled. A late filesystem commit remains possible and must be
  reconciled; cancellation is not evidence of rollback. A blocking panic poisons
  later access. No filesystem format, commit boundary, or lease semantics changed.
- Routed actual worker registration persistence through this handle and retained
  it for the health loop lifetime. This is the bounded filesystem prerequisite for
  concurrent launch/renewal/watchdog work; the startup command still acquires no jobs.
- Tests first failed for the missing API. A single-thread Tokio test now stalls one
  blocking operation, cancels its waiter, verifies timers still progress and the
  journal remains exclusively locked, then checks a queued operation starts only
  after release. Concurrent real writes produce one STARTING event; reopen preserves
  the exact FINALIZING request, OOM evidence, and zeroed persisted authority timing.
- Checked the pinned Tokio `spawn_blocking` documentation for cancellation and
  shutdown behavior. Documented kernel-stall/shutdown limits, caller queue bounds,
  and uncertain commit handling in `docs/worker-journal.md`.
- Focused journal tests, `make test lint smoke`, Linux worker tests, and the real
  PostgreSQL/mTLS/Docker startup suite passed. The actual startup test still rejects
  a second process sharing the journal and exits after credential revocation.
- Durable launch/phase sequencing and the remaining full v0.1 gates stay open.

### D08f: durable cached-image launch coordinator

- Connected exact assignment/session/channel/workspace identity, acknowledged current
  journal incarnation, a serialized unique attempt claim, durable STARTING intent,
  phase acknowledgement, Docker creation, durable container binding, one start call,
  and post-start inspection. Repeated deliveries and already-advanced phase replies
  cannot initiate another launch. A fast exit is accepted as process evidence.
- STARTING transport retries preserve the journaled request. Runtime start uncertainty
  is resolved through inspection without repeating start. Live authority checks bound
  journal/RPC/runtime waits; failure with a known handle uses shared bounded kill and
  confirmation. Unknown create outcomes remain explicitly uncertain. No cleanup path
  deletes logs/containers or releases server capacity.
- Added receiver identity/current-window access within the worker and a runtime
  container-ID accessor for journal binding. Factored the existing watchdog termination
  sequence into a shared helper without changing its stop-confirmation requirements.
- Tests first failed for the missing launch API. Seven real-journal/fake-runtime tests
  cover ordering and exact phase replay, duplicate delivery, ambiguous start, fast
  exit, expiry during RPC/start, unknown create, failed durable binding, unacknowledged
  or wrong session, generation mismatch, and server rejection/advanced progress.
- `make test lint smoke`, Linux worker tests, and real Docker lifecycle/recovery
  checks passed. Documented the component, caller preconditions, cancellation limits,
  cleanup evidence, and verification scope in `docs/worker-launch.md`.
- Combined real service/Docker launch verification, post-launch phase orchestration,
  acquisition, staging/strict workspaces, and the remaining full v0.1 gates stay open.

### D08g: real authenticated launch, renewal, and fencing fixture

- Added `launch_probe` and a real PostgreSQL/mTLS/Docker integration test. The probe
  creates a durable incarnation, registers, checks daemon capacity and empty inventory,
  reports health, acquires a queued pinned workload, and launches through the verified
  coordinator while a separate task maintains its lease.
- The service commits STARTING then loses its reply. Exact event/payload replay is
  asserted before the probe confirms a running container and matching durable binding.
  The fixture explicitly journals/reports RUNNING; this direct sequence is test setup,
  not an implementation of general post-launch phase orchestration.
- A later periodic renewal expires real database authority and returns FENCED. The
  watchdog kills and confirms the actual container, and independent Docker inspection
  checks it is stopped. Database phase history contains only STARTING and RUNNING.
  Test cleanup targets only the unpredictable provisioned worker label.
- The real race-enabled PostgreSQL/mTLS suite, all-target Clippy, and final Linux
  worker tests (including fixture compilation) passed. This
  fixture uses the development soft-scratch policy and does not replace the release
  gates for strict Linux storage, production acquisition/finalization, complete result
  publication, independent hosts, or active-job worker restart.

### D09g: post-phase authority refresh through the renewal producer

- Added an explicit authority refresh barrier that wakes the existing periodic
  producer. Each new renewal operation captures refresh revisions; only an applied
  live grant from that operation can acknowledge them. An uncertain older request
  retains its exact retry before a new UUID is constructed. Stale wake permits do
  not cause surplus RPCs, and no second producer competes for the attempt.
- Existing authority and sticky rejection checks remain active while refresh waits.
  Neither a phase acknowledgement, an old replay, nor a missing producer creates
  additional execution time. Documented cancellation behavior and the one-producer
  requirement in `docs/worker-leases.md`.
- Four new tests cover prompt refresh, uncertain replay followed by a distinct
  operation, expiry without a producer, and fencing during refresh. The real launch
  probe now requires its post-RUNNING refresh to observe server fencing before the
  watchdog kills and independently confirms the Docker container stopped.
- `make test lint smoke` and `make integration` passed with confirmed zero exits.
  Integration includes Linux worker tests, actual Docker lifecycle/recovery,
  PostgreSQL migration rollback/reapply, and the race-enabled store/mTLS/executable
  suites. Initial sandbox attempts could not open local sockets; the same checks
  passed with authorized local socket access.
- Production RUNNING/FINALIZING coordination still needs conservative local bounds
  while phase commits and replies are uncertain. Acquisition, finalization output
  publication, reaping, and the remaining full v0.1 release gates remain open.

### D08h: supervised execution through fresh FINALIZING authority

- Added `launch::execute`, which owns an authority receiver, uses the verified durable
  launch, observes its bound runtime handle, journals/reports RUNNING, and proceeds
  through observed exit to durable FINALIZING. Runtime inspection remains active
  while journal writes, phase retries, and refresh barriers wait. Fast exits skip
  RUNNING; exit during an uncertain RUNNING reply cancels that wait and advances
  safely through the server's existing phase rules.
- Added conservative local phase bounds using the existing suspend-aware clock.
  They start before possible phase commits and persist across retries and refresh.
  An old startup window or continuing renewal cannot bypass a shorter, uncertain
  execution phase. After fresh authority arrives, its server phase bound applies.
- Exit code and the separately observed OOM flag are durable before FINALIZING.
  Exact phase payloads survive transient retries. Success retains the handle,
  identity, exit evidence, and authority consumer for future artifact work. Errors
  retain evidence and use bounded kill/confirmation without releasing reservations
  or claiming a terminal result. Aborting the future still cannot run async cleanup.
- Tests first failed for the missing execution API. Six execution tests and a clock
  test now cover normal and fast exit, OOM evidence, finalization replay, uncertain
  RUNNING replies, finalization rejection, missing fresh grants, and one-second
  execution bounds despite continuing long renewal grants. The missing-grant test
  uses a one-second initial window so its real journal writes reach FINALIZING
  before testing expiry; a 100-ms window initially expired during startup work.
- Extended the existing real PostgreSQL/mTLS/Docker fixture with exit-code-7
  workloads. Both new cases lose and replay a committed FINALIZING reply, preserve
  exactly three phase records, and obtain fresh authority. One withholds RUNNING's
  committed reply; FINALIZING must arrive before that RPC's deadline, proving runtime
  observation does not serialize behind the stalled call.
- `make test lint smoke` and `make integration` passed with zero exits. Native and
  Linux worker libraries each passed 52 tests; real Docker lifecycle/recovery,
  migrations, and race-enabled database/service/executable checks passed. After
  strengthening the before-deadline assertion, `scripts/test-store.sh` passed again.
- Updated the component docs, overview, and ledger statuses. Production acquisition,
  staging/image pulling, strict workspaces, artifacts/completion, reaping, and all
  remaining v0.1 acceptance gates stay open.

### D11a: bounded versioned S3-compatible storage adapter

- Added `internal/objectstore` with explicit endpoint/region/bucket/static credentials,
  versioning checks, signed single-part upload/download capabilities, and exact-version
  streaming SHA-256 verification. It does not use ambient AWS profiles, instance
  metadata, or implicit cloud endpoints. Account-free development uses SeaweedFS 4.47
  pinned by manifest digest; no existing AWS account or user object store is accessed.
- Upload capabilities bind one key, declared size, and checksum and expire in one
  second to five minutes. Downloads pin an opaque non-null version. Verification
  independently checks returned version, size, and bytes rather than trusting ETag.
  Versioning is rechecked before upload signing; a suspended bucket cannot mint a
  new grant. Reusable upload URLs may create later versions without changing an
  already verified exact-version reference.
- Server requests stay on the configured origin, refuse redirects, use HTTPS except
  explicit loopback development, and bound response headers/XML bodies. Operations
  and queued work honor caller deadlines with a 30-second maximum. Concurrency
  defaults to four; single-part bytes default to 64 MiB and may be lowered. SDK
  diagnostics are reduced to stable categories so signed URLs and credential data
  are not copied into errors.
- Tests first failed for the missing adapter API. Unit tests cover invalid settings,
  signed fields, exact versions, misleading ETags, integrity mismatches, cancellation,
  redirect refusal, and the concurrency bound. The real SeaweedFS test rejects
  unversioned/suspended buckets, tampered checksums/size/key, expired URLs, wrong
  contents, and deleted versions. It proves overwrites and replayed uploads leave
  the original version downloadable, and verifies empty and configured-limit outputs.
- Added `scripts/test-objectstore.sh` and `make objectstore-test`; `make integration`
  now includes this isolated backend. The fixture uses fresh credentials, a loopback
  port, bounded container resources, and ephemeral tmpfs. Cleanup targets only its
  own container. Official SDK modules and transitive versions are pinned in Go's
  lockfiles; docs record the API references and backend compatibility evidence.
- `make test lint smoke` and full `make integration` passed with zero exits. After
  adding real empty/size-boundary coverage, the isolated object-store suite passed
  again. The full gate retained Linux/Docker, migrations, and race-enabled PostgreSQL,
  mTLS, and execution-to-finalization checks.
- This slice is a storage primitive, not artifact authorization or job completion.
  Pending upload metadata, lease/session fencing during verification/publication,
  worker transfers, multipart support, retention, and the remaining v0.1 gates stay open.

### D11b: durable, fenced upload declarations

- Added immutable upload declarations bound to the full project/job/attempt/worker/
  session/generation identity. PostgreSQL generates attempt-specific object keys;
  workers cannot select writable paths. Request UUIDs deduplicate identical retries
  and reject changed payloads, including reuse across attempts.
- Creation rechecks credentials, session ownership, cancellation, and fresh database
  time after ownership/replay lock waits. It changes no lease, phase, or reservation
  and performs no network I/O. Only declared outputs in FINALIZING, reserved log
  streams in active execution phases, and bounded result manifests are accepted.
- Single-part declarations are bounded to 64 MiB each, 1024 per attempt, and 8 GiB
  total. Competing requests serialize on the attempt; replay consumes no additional
  budget. The declaration and its event/sequence update commit or roll back together.
- Unit and real PostgreSQL tests cover concurrent replay, request conflicts, scope
  foreign keys, cap races, event failure rollback, revoked credentials, takeover,
  cancellation, and expiry during a confirmed lock wait. Scheduler and worker locks
  do not block creation. A populated migration-eight-to-nine upgrade preserves an
  active attempt's identity and deadlines.
- Review reproduced an unchanged-row update failing because a BEFORE trigger read
  the generated key before computation. Moved the immutable-row check to AFTER;
  the regression now accepts a no-op while still rejecting content/key mutation.
- `make test lint smoke` and full `make integration` passed before the trigger
  refinement. The final `scripts/test-schema.sh` and `scripts/test-store.sh` passed
  again, covering fresh/down/reapply migrations and race-enabled database, mTLS,
  and executable suites. No dependencies or worker behavior changed in this slice.
- Upload signing through the service, exact-version verification/publication,
  worker transfers, multipart support, and the remaining v0.1 release gates remain.

### D11c: authenticated upload grants and server storage configuration

- Implemented `CreateUpload` over the existing mTLS worker service. It commits the
  durable declaration, signs a 30-second PUT after checking bucket versioning outside
  database locks, then replays the declaration to recheck current authority before
  returning the URL. Retries preserve upload ID/key and may refresh the capability;
  storage failures retain one declaration/event and do not renew compute authority.
- The wire response preserves required signed headers and expiry. Invalid kinds,
  multipart requests, oversized unsigned values, cross-worker claims, stale tuples,
  and undeclared outputs are rejected. Stable errors distinguish storage failure,
  missing versioning/configuration, fencing, cancellation, and exhausted budgets
  without exposing URLs or backend diagnostics.
- Added explicit endpoint/region/bucket server options and separate loopback-HTTP
  opt-in. Credentials come only from `DISPATCH_S3_*` environment variables. Startup
  verifies a configured bucket before opening listeners; ambient AWS credentials
  cannot enable storage. Without storage configuration, other APIs remain usable.
- The initial RPC test failed with Unimplemented; configuration tests failed on the
  missing configuration boundary. Unit/configuration tests now pass. PostgreSQL/mTLS
  tests verify signed fields, unchanged deadlines, durable retry behavior, and fault
  recovery. During blocked versioning I/O, independent expiry/cancellation/revocation
  transactions commit and the RPC subsequently refuses to return a capability.
- Extended the isolated storage fixture to run a supplied command. Full integration
  now runs the database suites with a fresh SeaweedFS endpoint. A real mTLS grant
  successfully transfers bytes verified by exact version; tampered checksum/key fail.
  Cancellation rejects new grants while a previously issued capability can create
  another version without changing the original. This is scoped transfer evidence,
  not yet verified-artifact registration or result acceptance.
- `make test lint smoke` and full `make integration` passed with zero exits, including
  native/Linux worker tests, real Docker lifecycle/recovery, schema rollback/reapply,
  object-store checks, and Go race-enabled database/mTLS/executable suites. Reviewed
  the configuration, auth ordering, lock boundary, retry state, and secret handling.
- Documented configuration in `docs/running.md`, RPC semantics/errors in
  `docs/artifact-uploads.md`, and the combined fixture in `docs/object-storage.md`.
  `FinalizeUpload`, immutable verified-artifact records, terminal publication,
  worker transfer integration, multipart support, and remaining v0.1 gates stay open.

### D11d: fenced exact-version artifact registration

- Added immutable finalization intents and verified artifacts in migration 0010.
  Replay hashes bind the complete authority, upload, key, version, size, and checksum.
  Foreign keys tie each artifact to its exact finalization/upload/version, and an
  upload can select only one artifact. Attempts retain at most 1024 finalization
  request identities; exact retries do not consume more history.
- `store.FinalizeUpload` commits a preflight intent, invokes a trusted exact-object
  verifier without database locks, then rechecks current authority in a new
  transaction before committing the artifact and event together. No public store
  method bypasses the verifier callback. Storage failures preserve retry identity;
  expired/cancelled/revoked/taken-over attempts cannot register verified data.
- Concurrent equal verifications return one artifact/event. Different candidates
  can be read concurrently, but the first committed version wins and cannot be
  rebound. Replays of the selected object use the durable verified record without
  repeating storage I/O. Job success, reservations, phases, and leases are unchanged.
- Initial unit tests failed for missing request/object types. Passing unit and real
  PostgreSQL tests cover malformed objects, 16 concurrent verifications, competing
  versions, immutable records, exact-version foreign keys, request-budget races,
  storage retry, event rollback, and authorization changes during verification.
  Populated upgrades preserve active schema-eight ownership and schema-nine uploads.
- `make test lint smoke` and full `make integration` passed with zero exits. The
  gates include native/Linux workers, Docker, schema rollback/reapply, SeaweedFS,
  and race-enabled database/mTLS/executable checks. Store verifier fixtures isolate
  concurrency; they do not replace the real object-storage compatibility evidence.
- Documented the transaction/replay/retention contract in `docs/verified-artifacts.md`.
  Real `FinalizeUpload` RPC verification, terminal manifest publication, worker
  transfers, multipart support, and the rest of v0.1 remain required.

### D11e: authenticated exact-version finalization

- Implemented `WorkerService.FinalizeUpload` using the verified store boundary and
  real storage adapter. The mTLS identity, unsigned wire bounds, object presence,
  and single-part profile are checked before dispatch. The verifier receives only
  metadata already matched to the durable upload; its streamed version/length/hash
  checks precede the transaction that revalidates authority and records the artifact.
- Replies contain the stable artifact UUID and exact object reference. Integrity
  mismatch, unavailable storage, invalid declarations, conflicts, and fencing use
  stable reasons without copying SDK/backend diagnostics. A shared upload-decision
  mapper keeps creation/finalization rejection semantics consistent.
- The first boundary test failed with Unimplemented. Passing tests now cover wire
  validation, wrong version/size/body, cancelled verification followed by the same
  request retry, and replay of a durable success while storage is unavailable.
  A partially streamed body stays blocked while separate database transactions
  expire leases/phases, cancel work, or revoke credentials; each subsequently
  prevents artifact registration without blocking the database mutation.
- Extended the real PostgreSQL/mTLS/SeaweedFS test: upload via RPC grant, overwrite
  the current key with different bytes, reject finalization of that wrong version,
  then register the original exact version and replay its stable result. Later URL
  reuse cannot rebind the artifact. Cancellation rejects verified retries as well
  as new grants; verified data alone never authorizes publication.
- `make test lint smoke` and the combined
  `scripts/test-objectstore.sh scripts/test-store.sh` fixture passed with zero exits.
  This reruns the changed Go race-enabled database/mTLS/executable boundary against
  real storage. The preceding D11d full Linux/Docker/migration gate remains applicable;
  no worker runtime or schema changed in D11e.
- Updated the protocol, operator, storage, and verification docs. Terminal manifest
  validation/publication, Rust transfers, multipart support, retention, and the
  remaining v0.1 acceptance requirements stay open.

### D11f: bounded completion payload and digest contract

- Added completion request types and a deterministic payload digest that binds
  authority, exit/failure/stop evidence, verified output references, log completeness
  and gaps, and exact metrics source bytes. Output/gap ordering is normalized without
  mutating caller buffers; request UUID and the claimed digest remain outside payload.
- Enforced output identity/count, nonoverlapping positive log ranges, valid failure
  evidence, and bounded finite numeric metrics with duplicate-key rejection. Kept
  numeric source text to avoid rounding large integers, rejected nonzero underflow,
  and normalized true zero to bound extreme exponent representations.
- Initial tests failed for the missing contract. `make test lint smoke` passed;
  after adding the fixed digest vector and count/zero boundaries, the targeted
  race-enabled completion tests passed again. No database or runtime behavior changed.
- Documented the byte encoding and future Rust compatibility requirement in
  `docs/completion.md`. Atomic publication and its RPC remain the next required slice.

### D11g: atomic completion publication and capacity transition

- Added migration 0011 and the authenticated completion transaction. Required
  outputs must reference verified versions owned by the attempt. Successful
  completion publishes one immutable manifest with the job spec, attempt history,
  exact output/log versions, log gaps, and bounded metrics bound to their source
  artifact bytes. Database constraints bind the canonical job result to this
  successful completion and prevent result/reference updates.
- Terminal state, completion identity, artifact references, reservation release
  or quarantine, retry eligibility, and the event commit together. Authority is
  checked with fresh database time after locks and again after reference writes.
  Cancellation intent wins if committed first; uncertain physical stop retains
  quarantined capacity. No storage I/O occurs inside the transaction.
- Exact authenticated replay returns the original accepted bytes after lease
  expiry or session replacement. Changed evidence or a reused completion ID
  conflicts; historical failed replay cannot mutate a replacement attempt.
- Verification: native `make test lint smoke` and full `make integration` passed,
  including Linux Rust, Docker runtime, schema rollback/reapply, versioned storage,
  and combined PostgreSQL/storage suites. A subsequent `scripts/test-store.sh`
  run passed after adding the historical replacement/reused-ID regression test.
  Store tests cover 16 concurrent completions, missing/foreign outputs, cancellation
  ordering, retry and quarantine, metrics precision/source identity, revoked
  credentials, immutable replay, and populated schema upgrade. Injected event or
  manifest errors and expiry while a reference insert waits leave no partial
  completion, capacity transition, or canonical result.
- Completion RPC, public result retrieval, and the Rust transfer/completion loop
  remain subsequent slices; this gate establishes the store transaction only.

### D11h: authenticated completion RPC

- Connected `CompleteAttempt` to the verified completion transaction with mTLS
  worker binding, bounded wire conversion, and presence-preserving exit evidence.
  Replies validate decision/state combinations and expose the original canonical
  manifest bytes only for accepted success. Database errors retain stable, redacted
  reasons. Completion needs no object-store calls or configured storage adapter.
- Initial boundary tests failed for missing conversion/response implementation.
  Unit checks now pass for malformed/nil entries, unknown reasons, unsigned integer
  overflow, field bounds, omitted exit versus zero, and invalid internal results.
- Native `make test lint smoke` and `scripts/test-store.sh` passed with zero exits.
  The real mTLS/PostgreSQL tests exercise 16 equal concurrent calls yielding one
  completion/event and released reservation, byte-identical retries, exact verified
  versions, changed evidence, missing outputs, foreign authority, lease/phase expiry,
  cancellation acknowledgement, revoked credentials, and rollback after event failure.
  A discarded acknowledgement is recovered over mTLS. Storage is unavailable after
  verification; completion never reads it. The preceding full Linux/Docker/schema/
  versioned-storage gate remains applicable; no schema or Rust runtime changed here.
- Updated completion, protocol, operator, and README status. Public canonical-result
  retrieval and the Rust transfer/completion loop remain subsequent slices.

### D11i: project-scoped accepted result inspection

- Added `acceptedAttemptId` and `acceptedManifest` to job inspection and submission
  replay. Queries join only the job's accepted successful completion, preserving
  its frozen JSON bytes rather than reconstructing a result from mutable upload
  state. Jobs without accepted success expose null fields.
- The Go client and `dispatch jobs get --json` retain raw manifest JSON and exact
  numeric text. No registry/storage lookup or download capability is needed for
  result metadata. Authorized artifact downloads remain a separate slice.
- Initial client coverage failed for the absent result fields. Native
  `make test lint smoke` and real PostgreSQL `scripts/test-store.sh` passed with
  zero exits. Integration coverage publishes a verified output over mTLS and then
  exercises the HTTP server/client: active jobs have no result, successful jobs
  expose the exact accepted identity/manifest, failed diagnostics stay noncanonical,
  submission replay returns the same current result, and another project's token
  receives 404. Client and CLI tests preserve integers above 2^53.
- Updated HTTP/completion contracts and implementation status. Rust transfers,
  completion delivery, and the complete workload-to-download gate remain open.

### D11j: authorized exact-version artifact download grants

- Added `GET /v1/jobs/{id}/artifacts`, projecting only accepted outputs from the
  immutable completion manifest. Responses include exact object metadata and
  60-second GET capabilities. Pending/failed jobs expose empty arrays; missing and
  foreign jobs return 404. The existing explicit storage configuration now supplies
  both worker transfer APIs and HTTP download signing.
- Signing happens without a state transaction; token/project authorization is
  rechecked before returning any URL. A signing failure cannot emit a partial page,
  and error responses omit backend diagnostics and capability URLs. Already issued
  URLs remain bearer capabilities until expiry; revocation cannot recall them.
- Initial endpoint tests failed for the missing API/configuration. The first native
  command hit the sandbox's local-listener restriction; the socket-enabled native
  `make test lint smoke` gate subsequently passed. Both `scripts/test-store.sh` and
  the expanded `scripts/test-objectstore.sh scripts/test-store.sh` combined gate
  passed with zero exits. No schema or Rust runtime changed.
- Tests cover signed version/key/expiry, read-role authorization, foreign/missing
  jobs, pending/failed output exclusion, missing storage, revocation, and redacted
  signing failures. A controlled signer revokes a token while signing and confirms
  revocation can commit without a retained database authorization lock; no grant is
  returned. The real SeaweedFS flow uploads, overwrites the key, verifies the original
  version, completes over mTLS, and downloads original accepted bytes through the
  HTTP-issued grant. Removing the signed version parameter is rejected.
- Added `docs/artifact-downloads.md` and refreshed HTTP/storage/operator contracts.
  CLI download verification, Rust transfers/completion delivery, multipart objects,
  retention, and the full multi-host release gate remain required work.

### D11k: verified local artifact download client

- Added a bounded client path from accepted artifact metadata to a private local
  file. Metadata validates scope, identities, counts, hashes, URL key/version,
  expiry, method, and storage headers before transfer. The shared API request
  reader keeps existing submission/inspection behavior and error handling intact.
- Transfers use a separate credential-free HTTP client with no proxies, redirects,
  or decompression. Version, byte count, and SHA-256 must match before the temporary
  file is synced and published without overwriting existing paths. Directory-relative
  operations preserve the opened directory across parent renames; the final link
  rejects competing destinations. Receipts omit capabilities and credentials.
- Tests initially failed for the missing download method. Client race tests and
  native `make test lint smoke` passed. The combined PostgreSQL/SeaweedFS gate also
  passed after adding the real client to the overwritten-key/original-version flow.
  Fixtures cover invalid metadata, empty/chunked bodies, corruption, partial/oversized
  responses, redirects, cancellation, private permissions, existing files/symlinks,
  competing destination creation, and parent-directory replacement.
- Documented the 64-MiB single-part profile, transfer bounds, atomic publication,
  filesystem requirements, and explicit errors if sync/cleanup fails after verified
  publication. CLI command integration and Rust transfers remain subsequent slices.

### D11l: verified artifact download CLI

- Added `dispatch artifacts download JOB_ID NAME --output FILE [--json]`, using
  the verified download client. Output paths are explicit user inputs, never chosen
  from server metadata. Success prints a terminal-safe text receipt or one JSON
  receipt without transfer capabilities. Errors produce no success receipt and
  retain the existing exit-2/error-stream behavior.
- Initial CLI tests failed because the command was absent. CLI race tests, native
  `make test lint smoke`, and the combined PostgreSQL/SeaweedFS integration gate
  passed. Tests cover usage errors, text/JSON receipts, quoted filenames, absent
  project credentials at storage, and corrupt bytes leaving no destination.
- The real-storage test now builds a fresh CLI binary after verified completion,
  downloads the accepted original version through the HTTP artifact endpoint,
  compares local bytes and receipt identity/hash, and invokes the binary again to
  prove an existing destination is preserved. This extends the real API/version
  overwrite test to executable local publication; no schema or Rust runtime changed.
- Updated README, operator examples, and artifact download documentation. The full
  worker acquisition/staging/transfer/completion loop, multipart objects, and the
  remaining multi-host v0.1 gates remain open.

### D11m: Rust completion payload and Go/Rust parity

- Added `control::completion_digest` with the Go completion contract's authority,
  failure/exit/stop, output, gap, and metric validation. Normalized views preserve
  caller-owned evidence and deterministic field/set ordering. Original metrics
  source bytes are separately hashed; completion UUID and claimed digest stay out
  of the payload while the UUID is still validated.
- Enabled `raw_value` on the existing pinned serde_json version so exact numeric
  text survives serialization. A map visitor rejects duplicate decoded keys before
  insertion. Float parsing enforces finite export bounds without rounding stored
  integers/exponents; nonzero underflow is rejected and true zero is normalized.
  No dependency versions or lockfile changed.
- Initial Rust tests failed for the missing helper. Golden, ordering/immutability,
  evidence, numeric, count, and byte-bound tests pass. `make protocol-test` now sends
  Go protobuf fixtures through Rust hashing/rejection and checks each outcome against
  the Go store contract, including numeric edge cases and int64 boundaries.
- Native tests and the full `make integration` gate passed, including Linux Rust,
  real Docker runtime, migration rollback/reapply, PostgreSQL, and versioned storage
  with CLI downloads. Clippy caught an equivalent boolean simplification and an
  unnecessary Copy-value clone in a test; both were fixed, and final
  `make lint smoke protocol-test` passed with zero exit.
- Updated completion/protocol documentation. This verifies worker-side payload
  compatibility; completion RPC delivery, durable retry/recovery, Rust transfers,
  and the production worker job loop remain separate required work.

### D11n: Rust completion RPC and lost acknowledgement recovery

- Added `ControlClient::complete_attempt` using the existing mTLS transport and
  five-second wire/local bounds. It validates the claimed digest before sending
  caller-owned evidence and never rewrites the identity or payload on retry.
- Validate decision/state combinations and bind accepted successful manifests to
  the request authority, outcome, and exact output references. Retain original
  manifest bytes with a 2 MiB bound; no metric float conversion or artifact I/O.
- Added Rust unit tests and a Rust executable probe driven by the real Go server
  and PostgreSQL. The fixture commits and discards the first acknowledgement for
  success, failure, and cancellation; exact retries recover one completion/event
  and one released reservation. Changed evidence conflicts, spoofed worker claims
  fail authentication binding, and unknown attempts are fenced.
- Initial tests failed for the missing client validation. Review then reproduced
  Serde accepting a positional array as a struct; added a manifest object check
  and a regression test. Four completion-client unit tests pass.
- `scripts/test-store.sh`, native `make test lint smoke`, and Linux worker tests
  passed. The first sandboxed native attempt could not bind fake-daemon Unix
  sockets; rerunning with socket access passed. After the object check, targeted
  PostgreSQL/mTLS tests, Linux worker tests, and `make lint smoke` passed again.
- Updated completion documentation. Durable completion journaling/restart recovery,
  Rust output transfers, and the production acquisition/execution/delivery loop
  remain required; this fixture verifies transport replay, not process recovery.

### D11o: Durable pending completion requests

- Added synchronous/asynchronous `persist_completion` and recovered request access.
  Complete caller-owned protobuf evidence is synced before returning, with full
  authority and payload/digest validation. Exact retries and assignment replay
  preserve the entry; changed UUIDs, evidence, or raw metrics conflict.
- Require matching observed exit presence/value on first persistence. Successful
  completion requires durable FINALIZING, zero exit, and no observed OOM. New phase
  progress/container binding stops once completion is pending; later cleanup may
  still persist exit observations without altering the original request.
- Added an optional attempt-record field using existing checksum, canonical decode,
  atomic replacement, poison, and storage-budget rules. New binaries read previous
  records; older binaries reject completion-bearing records instead of discarding
  unknown evidence. No dependency, wire protocol, or database schema changed.
- Initial tests failed for missing journal methods. Tests now cover concurrent
  persistence, reopen/replay, digest/authority/evidence conflicts, OOM, late cleanup,
  and tampered metrics with a recomputed frame checksum. The existing killed-owner
  subprocess test also recovers its exact pending completion and retains zero lease
  timing while choosing a new incarnation.
- Native `make test lint smoke` passed. `scripts/test-worker-linux.sh` passed on the
  isolated Linux volume, including 56 worker library tests and 15 journal tests;
  the ignored child fixture is exercised by its parent process-death test.
- Updated completion/journal documentation and corrected outdated coordinator
  descriptions. Persisting authoritative replies, safe cancellation handling after
  a rejected success request, cleanup/retention, and connecting recovered requests
  to the actual agent's delivery loop remain required. This slice stores pending
  evidence; it does not claim completion acceptance or restore execution authority.

### D11p: Durable completion acknowledgements

- Persist validated completion replies atomically beside their exact pending
  request. Recovered acknowledgements preserve original manifest bytes and are
  revalidated before use. Replies for changed/missing requests cannot resolve them.
- Repeated replies are idempotent; accepted/fenced/already-terminal outcomes cannot
  change. STOP_REQUESTED may advance only to a fenced/already-terminal rejection,
  never acceptance of the same payload after irreversible stop intent.
- Tests first failed for missing journal APIs. Native `make test lint smoke` and
  Linux worker tests passed after implementation. Journal tests cover reply binding,
  conflicting decisions, stop resolution, malformed successful replies, and original
  manifest formatting/large integers. The process-death fixture runs both pending
  and acknowledged cases and recovers the matching evidence after killing its owner.
- Updated completion/journal documentation. No network or runtime operation occurs
  under the journal lock. A persisted publication decision does not prove physical
  cleanup or release local capacity; delivery integration and retention remain open.

### D11q: Actual agent completion recovery after process death

- Added one-attempt `completion::deliver_pending`: read durable evidence, reuse an
  immutable saved decision when present, otherwise send the exact request and sync
  its validated acknowledgement before returning. Network I/O holds no journal lock.
- Connected recovery to the actual startup command after durable registration and
  predecessor fencing. A bounded attempt-ID queue and one completion RPC at a time
  run concurrently with health reporting/Docker cleanup through a cloned client.
  Retryable errors and stop responses requeue after one second; permanent errors
  retain evidence and stop the agent. Resolved events omit manifest/spec contents.
- The initial fixture build failed because delivery did not exist. The real
  PostgreSQL/mTLS test now withholds an already-committed reply and kills the Rust
  delivery process. The actual worker registers a new incarnation, retries an
  injected transient outage, recovers and persists the original accepted result.
  A second worker restart uses the persisted reply without another completion RPC.
- Added the complementary unaccepted case: startup fences the old attempt as LOST,
  persists ALREADY_TERMINAL, and produces no accepted manifest, completion row, or
  completion event. Both cases verify unchanged request evidence and no new storage
  reads. Runtime observations are fixture-seeded; these are completion recovery
  tests, not an acquired-workload execution/restart release gate.
- Native `make test lint smoke`, Linux worker tests, and the complete
  `scripts/test-store.sh` suite passed, including existing real Docker startup and
  Go/Rust RPC workflows. After adding the unaccepted fixture case, both recovery
  scenarios passed together and final `make lint smoke` passed.
- Updated README, operator guidance, completion, journal, and worker-agent docs.
  Live acquisition/execution still needs output verification and delivery wiring;
  safe cancellation supersession, local cleanup/retention, and remaining v0.1
  features/release gates are still required.

### D11r: Safe declared output collection after real container exit

- Added a bounded Rust collector that walks only validated declarations through
  directory descriptors. It rejects symlinks at every level, hard links, and
  non-regular files, and enforces required outputs and file/aggregate byte limits.
- Hashes fixed-size chunks, checks for changes during reads, and returns rewound
  open handles with names, sizes, and SHA-256. Path replacement cannot redirect a
  later read; open handles do not freeze contents, so upload checksum and immutable
  version verification remain necessary. No new dependencies were introduced.
- The integration assertion first failed with missing output evidence. Both real
  Docker execution/finalization scenarios now collect a workload-written `abc`
  file after confirmed exit and check its name, length, and known hash. The existing
  lost FINALIZING and uncertain RUNNING acknowledgement checks remain intact.
- Native `make test lint smoke`, Linux worker tests, and targeted PostgreSQL/mTLS/
  Docker `TestRustExecution` integration tests passed. Four filesystem tests cover
  empty files, missing outputs, exact limits, aggregate bytes, retained inode
  identity after path replacement, and unsafe path/file rejection.
- Added `docs/output-collection.md` and updated execution/README status. Collection
  currently uses the initial 64 MiB single-part limit; multipart, Rust transfer
  and durable upload evidence, live execution wiring, and remaining v0.1 release
  gates remain required. Collection alone neither accepts results nor frees capacity.

### D11s: Observe the intended job lock in the takeover race test

- The full upload verification run exposed an existing lease-test synchronization
  defect: observing any PostgreSQL lock wait could mistake contention on the
  database-wide scheduler advisory lock for a wait on the fixture's job row.
  Renewal could then legitimately reach the job before takeover, contradicting
  the test's assumed order. The isolated takeover test passed.
- Restricted the observation to the actual `SELECT ... FROM jobs ... FOR UPDATE`
  statement, matching the transaction ordering the test intends to prove. No
  production session, lease, or locking behavior changed.
- The complete store integration package passed after the correction, alongside
  admission, API, and worker RPC tests in the combined versioned-storage run.

### D11t: Rust single-part upload and exact-version registration

- Added validated Rust CreateUpload/FinalizeUpload methods with five-second local
  and wire deadlines, caller-owned stable request IDs, scoped object keys, bounded
  declarations/grants, and exact finalization reply binding.
- Added streaming HTTP PUT with independent TLS, explicit loopback-only development
  HTTP, no redirects/proxies/automatic retries, restricted signed headers, four
  shared permits, and an expiry-bounded 30-second queue/transfer budget. Fixed-size
  chunks recompute SHA-256 and verify length/EOF before releasing the final bytes.
  Empty files take an explicit verification path. Responses require exactly one
  non-null immutable version and expose no raw backend diagnostics/capabilities.
- Tests first failed because the component was absent, then caught missing explicit
  TLS crypto-provider initialization. Pinned reqwest 0.13.5 with default features
  disabled and selected the existing ring-backed rustls 0.23.40 dependency. Native
  and pinned Linux Rust 1.88 builds/tests pass with the updated lockfile.
- Six transfer tests cover bytes across multiple chunks, empty files, invalid
  grants, modified/truncated/grown files, redirects, response deadlines, and
  missing/null/duplicate version headers. The real PostgreSQL/mTLS/SeaweedFS suite
  now calls Rust grant/PUT/finalization, drops first committed replies, and verifies
  identical retries leave one upload and one exact-version artifact.
- `make test lint smoke`, Linux worker tests, and the complete combined object-store
  and PostgreSQL integration suite passed. The first full run exposed the unrelated
  lease-test observation defect corrected separately in D11s; the final run passed
  all store, admission, API, worker RPC, and server integration packages.
- Added `docs/worker-transfers.md`, refreshed artifact API docs and README. This
  component path is not yet connected to live acquisition/execution: durable upload
  intent/version recovery, authority-aware orchestration, multipart, and remaining
  v0.1 features and release gates are still required.

### D11u: Persist output upload declarations and exact-version evidence

- Added journal records for declared output uploads, stable grant scope, exact
  finalization requests, and matching artifact acknowledgements. Reopening retains
  request IDs and evidence; conflicting retries are rejected. Signed capabilities
  are omitted from disk, and journal/RPC paths share object validation.
- Added reopen and mutation-rejection tests, including asynchronous access and
  capability omission. `make test lint smoke` passed before committing this saved
  slice at the user's request. Updated `docs/worker-journal.md` with its contract.
- The broader build remains paused. Upload-specific process-death testing and
  live transfer/execution coordination remain unfinished.

### D11v: Deliver journaled uploads and recover a lost artifact reply

- Added `upload::deliver_output`, which advances an existing output declaration
  through grant, PUT, exact-version finalization, and a synced acknowledgement.
  A durable version skips PUT; a durable reply skips all network operations.
  Missing source bytes before a version is saved fail without network mutation.
- Connected the real-storage Rust probe to the journal and delivery component.
  The fixture loses a committed grant reply, then withholds a committed artifact
  reply while killing the Rust process. It deletes the source and reopens twice:
  first to replay the exact finalization, then to use the saved reply while upload
  RPCs are unavailable. PostgreSQL and version listing prove one upload, artifact,
  and object version. Changed declarations/finalizations are rejected by the fixture.
- The initial probe build failed for the missing component. Integration first
  exposed a noncanonical macOS fixture path, corrected without weakening journal
  path checks. Targeted real-storage verification then passed, followed by native
  `make test lint smoke`, Linux worker tests, and the entire combined storage/
  PostgreSQL/mTLS/Docker integration suite, including both real artifact workflows.
- Updated transfer/journal documentation. Runtime observations are seeded and the
  fixture retains its server session to isolate delivery; a full worker restart
  must still register a new incarnation and fence old unfinished attempts. Live
  authority/cancellation orchestration, execution integration, multipart, and the
  remaining v0.1 features/release gates are still required.

### D11w: Isolate subprocess creation from concurrent journal reopen tests

- Linux verification exposed `Busy` in an existing immediate drop/reopen test.
  Focused repetition reproduced it in another synchronous reopen case on the
  second run. Thirty runs excluding the process-death test passed: a concurrent
  child can briefly inherit another test's flock descriptor before exec closes it.
- Added a test-only read/write gate. Ordinary journal fixtures share the read
  side; process-death cases take exclusive access across child creation and
  recovery. Journal tests still run concurrently, and production lock ownership,
  immediate `Busy` errors, and durability behavior are unchanged.
- Thirty complete Linux journal runs then passed, including both killed-owner
  cases. Native journal tests, final lint, and the complete Linux worker suite
  also passed. No retry or delay was added to production locking.

### D11x: Connect observed container exit to verified output and completion

- Added `finalization::prepare_completion`, which binds the live finalizing
  handle to its workspace and durable assignment/exit, collects declared outputs
  off the async executor, delivers journaled uploads, and seals completion with
  acknowledged artifact IDs. Observed OOM and nonzero exit retain failure reasons;
  logs are explicitly incomplete until their delivery pipeline is connected.
- Retained the original local finalization deadline in `FinalizingAttempt`.
  Collection, uploads, journal access, and transient control-RPC retries share that
  deadline and live authority. Unit fixtures verify fencing before I/O,
  cancellation during pending work, and expiry despite repeated fresh grants.
- Extended the real Docker/PostgreSQL/mTLS/SeaweedFS fixture through successful
  and failed completion. It loses committed grant/artifact/completion replies,
  requires exact replay, and observes terminal lease rejection before completion
  retry. Assertions verify one upload, artifact, completion, and completion event;
  released reservation; durable worker acknowledgement; exact-version storage
  integrity; and an accepted manifest only for the successful job.
- New guard/probe compilation first failed on the missing APIs. Targeted integration
  exposed an incorrect fixture table name, corrected to `artifact_uploads`, then
  both publication scenarios passed. Native `make test lint smoke` and the complete
  combined storage/database integration suite passed. Linux initially exposed the
  independent journal-test race fixed in D11w; the final Linux suite and lint pass.
- Added `docs/worker-finalization.md`, updated launch documentation, and refreshed
  the concise README status. The daemon still needs acquisition/staging/capacity
  orchestration. Collection/transfer failure completion, cancellation supersession,
  logs/metrics, multipart, cleanup, and remaining v0.1 release gates are unfinished.

### D11y: Complete invalid-output and exhausted-transfer failures

- Finalization now seals `OUTPUT_INVALID` for missing, unreadable, unsafe,
  changing, oversized, or integrity-failing output, and `TRANSFER_FAILED` for
  unsuccessful storage delivery. A previously observed OOM or nonzero exit remains
  primary, preventing a later storage failure from making unchanged execution
  failures eligible for transfer-based retries.
- Bounded each output to three delivery rounds with one-second transient backoff,
  still inside the original phase/lease guard. Transient RPC errors and HTTP
  408/429/5xx, transport/deadline, or expired-grant errors can retry. Stable journal
  identities and exact-version recovery remain unchanged. Only acknowledged
  artifacts enter completion; malformed grants, journal faults, authentication,
  and control rejection remain coordinator errors.
- Added real Docker scenarios for missing output, oversized output, nonzero exit
  with missing output, and a data plane returning HTTP 503 while grants remain
  available. All four initially failed before completion. They now assert expected
  reasons, bounded requests, exact completion replay after a lost reply/terminal
  renewal, released reservation, and no accepted result or fabricated artifact.
- Native `make test lint smoke`, the complete pinned Linux worker suite, and
  targeted `TestRustExecution` PostgreSQL/mTLS/Docker/storage integration passed,
  including prior successful/failed publication and uncertain phase replies.
  Added classification checks for outage versus rejection/corrupt-evidence errors.
- Updated finalization documentation. Cancellation supersession, phase-expiry
  recovery, logs/metrics, daemon orchestration, and remaining v0.1 work are pending.

### D12a: Connect the actual worker daemon to one live attempt

- Added exclusive per-attempt workspaces beneath the private worker root. The
  agent waits for reconciled readiness, acquires with a replayable request ID,
  keeps lease renewal independent of execution, and admits only one assignment
  until verified completion and local container/workspace removal.
- The real-daemon PostgreSQL/mTLS/Docker/SeaweedFS test passed. It loses committed
  phase, upload, artifact, and completion replies, then verifies replay, one
  accepted result pinned to an exact object version, released reservation, and
  local cleanup. The workspace unit test first failed on the missing helper, then
  passed with private permissions, duplicate-ID, and symlink checks. Native
  `make test lint smoke`, the pinned Linux worker suite, and the real Docker
  startup/revocation regression passed.
- This test uses explicit soft-scratch policy in its service fixture. The server
  command still needs a development switch; strict quota-backed scratch is not
  implemented. The daemon currently handles one job at a time and requires a
  locally cached image. CLI-to-result, active-job crash/restart, input staging,
  logs/metrics, cancellation, retry reaping, and other release gates remain open.

### D12b: Expose soft-scratch admission on local development listeners

- Added `--worker-dev-soft-scratch` to the executable server. It maps to the
  existing acquisition policy only when both HTTP and worker listeners use
  literal loopback addresses, HTTP explicitly uses development mode, and the
  worker listener still has full mTLS configuration. The default remains strict.
- Configuration tests first failed because no policy mapping existed, then passed
  for default, opted-in, missing worker listener, public worker listener, and
  non-development HTTP cases. The real executable-server acquisition fixture
  now registers a `scratch.soft` worker and acquires jobs through this flag over
  mTLS with PostgreSQL backing.
- This enables the local cached-image path; it does not enforce a scratch quota
  or prove full CLI submission-to-download. Image pulling and strict Linux
  scratch enforcement remain release work.

### D12c: Verify CLI submission through accepted output download

- Extended the actual daemon test to issue a project token, submit a canonical
  input-free job with the CLI over the real HTTP API, run it through the mTLS
  worker service and Docker, inspect its accepted result, then download the
  verified bytes with the CLI. Real PostgreSQL and versioned SeaweedFS remain in
  the chain. The test passed under the race detector and still injects lost
  committed phase/upload/artifact/completion replies.
- A fixed fixture resolver accepts only the digest already cached in Docker;
  registry resolution is covered separately. The test does not exercise the
  executable `serve` command or image pulling. Strict scratch, active-job restart,
  logs, retries, and other release gates remain open.

### D10c: Clear abandoned workspaces before startup readiness

- Extended the real worker startup test with an old attempt directory and stale
  output. It first failed: Docker cleanup completed, but the directory remained
  when the new incarnation reported ready.
- Startup now removes old UUID-named attempt directories only after Docker reports
  no containers. The private root rejects unknown entries and symlinks; cleanup
  errors stop startup rather than allowing another admission. The workspace unit
  test covers the alias rejection and successful deletion paths.
- The targeted real Docker/PostgreSQL startup and CLI execution regressions,
  workspace unit test, native `make test lint smoke`, and pinned Linux worker suite
  passed. An agent-owned job kill/restart remains the next stronger recovery gate.

### D10d: Restart during an agent-owned Docker job

- Added a real-process fixture that lets the actual worker acquire and start a
  long-running Docker job, then kills that worker. The container and per-attempt
  workspace are observed still present before a replacement agent starts.
- The replacement emits a new session ID; the fixture explicitly approves only
  that takeover. Registration fences the old live attempt, startup removes its
  container and abandoned workspace, and only then announces readiness. The test
  verifies `LOST`/`WORKER_LOST`, a released reservation, cleared cleanup flag,
  failed one-attempt job, and no stale completion or duplicate attempt.
- The targeted PostgreSQL/mTLS/Docker test passed under Go's race detector.
  Automatic inactive-session takeover, retry scheduling after worker loss, and
  other fault-matrix scenarios still need independent evidence.

### D13a: Transactionally reap expired attempt authority

- Added a bounded store reaper that selects expired current attempts and rereads
  lease expiry from fresh database time after locking the job and attempt. It
  reuses the loss transition for retry/backoff or terminal failure, quarantines
  uncertain physical capacity, and removes the worker from admission.
- PostgreSQL integration tests first failed because the reaper was missing. They
  now pass for retryable loss, exhausted and non-opt-in policies, cancellation,
  exact-once replay, event-failure rollback, worker ineligibility, and a lease
  update committed while the reaper waits for the job lock.
- Native `make test lint smoke` and the full isolated PostgreSQL integration suite
  passed, including existing acquisition, lease, heartbeat, and recovery tests.
- This commits only the transaction. A periodic executable-server loop, real
  process loss/retry, and stale-result race gates remain to be implemented.

### D13b: Run the lease reaper at startup and every two seconds

- The executable server drains expired attempts before announcing either listener,
  then repeats the store pass on a two-second ticker tied to server shutdown.
  Periodic database errors remain visible in structured logs and retry on the
  next tick; startup errors prevent listener startup.
- PostgreSQL-backed executable-server tests first failed with an expired attempt
  still `ASSIGNED` both before and after listening. They now pass for startup
  reconciliation, periodic loss detection, and restart without duplicate events.
- Native `make test lint smoke` and the complete isolated PostgreSQL integration
  suite passed with the new server lifecycle.
- Full end-to-end worker loss, physical reconciliation, retry on another host,
  cancellation races, and measured loss-detection timing remain open.

### D13c: Execute a worker-loss retry through real Docker and storage

- A real-process fixture starts an agent-owned running Docker job, kills that
  worker, expires its database lease, and waits for the executable server's
  periodic reaper. A second mTLS worker identity acquires the retry, executes it,
  and publishes a verified exact-version output to SeaweedFS.
- Race-enabled integration passed twice. PostgreSQL shows two distinct attempts,
  one `LOST` event, no old-attempt completion, quarantined old capacity, one
  successful retry/completion, and an accepted pointer only to the new attempt.
- Both identities share the local Docker daemon. The fixture advances lease time
  to isolate transition semantics; it does not prove the natural 30-second
  detector or the two-independent-Linux-host release gate. Automatic old-host
  cleanup and broader failure classification remain open.

### D13d: Verify retry after the unmodified lease deadline

- Reused the real-process retry fixture without advancing database time. The
  first worker is killed during execution; the server waits for the original
  30-second lease to expire, records the loss, and the second identity executes
  and publishes a verified retry. The test checks the recorded loss is after
  expiry and within six seconds of it, then checks the same fencing and
  publication invariants as the accelerated case.
- Both race-enabled retry variants passed with isolated PostgreSQL and
  SeaweedFS. This verifies the natural detector path in the local fixture. It
  does not measure the spec's two-second interval excluding processing delay
  or prove worker migration between independent Linux hosts.

### D14a: Record scoped cancellation intent and order it against completion

- Added `POST /v1/jobs/{id}/cancel` for submit/operator tokens. The store locks
  the project-scoped job under the cluster transition lock used by completion,
  so whichever transaction commits first determines the durable outcome.
  Queued/retry-wait jobs become `CANCELLED`; active jobs become `CANCELLING`
  without releasing capacity before physical stop confirmation. Terminal and
  repeated requests retain their state and create no duplicate event or audit.
- PostgreSQL race tests exercise cancellation against accepted completion and
  verify either immutable success or stop intent, then cancellation
  acknowledgement. Additional tests cover state transitions, replay, rollback
  after event insertion failure, HTTP role checks, and project isolation.
- The worker's graceful stop acknowledgement, CLI command, physical-cancellation
  integration, and wider D14 fault matrix remain open.

### D14b: Expose idempotent cancellation in the CLI

- `dispatch cancel JOB_ID [--json]` validates the identifier locally, sends a
  project-scoped POST through the existing bounded authenticated client, checks
  the returned job identity, and displays the current durable state. The server
  performs the idempotency; the CLI does not invent a cancellation key.
- Client and command tests verify method/path/authority, invalid identifiers,
  and one JSON job on stdout. Physical stop acknowledgement remains open.

### D14c: Give user cancellation a bounded graceful stop

- The worker uses Docker SIGTERM with a five-second grace period only for
  `STOP_REQUESTED`, confirms observed exit, then falls back to its existing
  immediate kill path if the graceful stop cannot be confirmed. Lease loss and
  fencing keep the immediate path.
- Rust supervisor tests first failed when cancellation killed immediately. They
  now cover graceful success without SIGKILL and force-stop fallback. A running
  execution regression checks the same confirmed cleanup in the launch path.
- The complete Rust worker suite, Clippy, isolated Docker runtime tests, and
  the pinned Linux worker test profile passed.
- This proves stop selection in worker logic, not a live cancellation completion
  or release of the server reservation. Those remain D14 work.

### D14d: Acknowledge confirmed live cancellation and resume admission

- The agent now distinguishes confirmed `STOP_REQUESTED` cleanup from uncertain
  or unrelated execution failures. It seals one journaled `USER_CANCELLED`
  completion with exact attempt/exit evidence, verifies the stopped container's
  current authority and spec before removal, delivers the same completion after
  transient RPC errors, removes its workspace, and returns to acquisition.
- A real Docker/PostgreSQL test first failed because the worker exited after
  stopping the workload without acknowledgement. It now observes one accepted
  cancellation, released reservation, no remaining container or workspace, and
  a successful second job on the same worker. The stopped-container identity
  gate also passed its isolated Docker runtime test.
- Native `make test lint smoke`, the full isolated PostgreSQL/object-storage
  suite, and the pinned Linux worker test profile passed. The live fixture
  requests cancellation through `dispatch cancel` and the real HTTP API.
- Prelaunch cancellation, finalization cancellation, the configurable grace
  bound, and the broader concurrent fault matrix remained open after this slice.

### D14e: Bound graceful cancellation by the job and local authority

- Live launch/execution cleanup now passes the job's `terminationGraceSeconds`
  instead of a fixed five seconds. The supervisor retains its last observed
  conservative authority window after stop intent, caps grace to that remaining
  time with budgets for Docker RPC and forced cleanup, and kills immediately
  when the configured grace is zero or authority is nearly spent.
- A Rust execution test first failed with a five-second Docker stop instead of
  the job's two seconds. Supervisor tests first failed when a near-expiry stop
  used grace. Both now pass, along with zero-grace and fallback cases. The live
  Docker/PostgreSQL cancellation fixture passed with the example job's setting.
- Native tests, lint, and smoke checks passed; the pinned Linux worker profile
  also passed with the new authority-bound stop path.
- Full release fault-matrix and stress measurements remain open.

### D14f: Resolve cancellation during output finalization

- The agent now acknowledges cancellation after observed exit whether upload
  preparation was interrupted or a normal completion was already sealed. An
  upload's `UPLOAD_STOP_REQUESTED` response is treated as stop intent even if
  it arrives before the next lease renewal. Other upload errors remain errors.
- If completion was sealed, the worker first delivers that exact request. An
  accepted result keeps its terminal outcome; only a durable `STOP_REQUESTED`
  reply allows an atomic journal transition to a new stopped `USER_CANCELLED`
  request. The prior request and rejection remain in the record for replay and
  audit. Container/workspace cleanup precedes new worker admission.
- A real Docker/PostgreSQL/race-detector fixture forces cancellation at both
  the completion transaction and the upload gate. It checks cancelled jobs,
  physical cleanup and released reservations, then verifies the same worker
  completes another job. Journal tests reject supersession without a recorded
  stop response and reopen the complete evidence after replacement.
- Native `make test lint smoke`, the pinned Linux worker profile, the full
  isolated PostgreSQL/object-storage suite, and the targeted final Docker/
  PostgreSQL cancellation fixture passed.
- Prelaunch cancellation, expiry/fencing races, and broader v0.1 fault gates
  remain open.

### D14g: Acknowledge cancellation before container launch

- The agent now claims an assignment durably before preparing its workspace.
  The journal verifies the current acknowledged session and accepts that same
  normalized preclaim exactly once when STARTING is prepared. An unrelated or
  already-started record remains a conflict.
- A stop before workspace creation seals a `USER_CANCELLED` completion with
  `NotCreated` evidence. If a blocking workspace task was in flight, the agent
  waits for its filesystem writes to finish and removes the workspace before
  delivery; dropping the await alone would leave a late directory behind.
- The Docker/PostgreSQL fixture cancels after server assignment but before the
  reply reaches the worker. It verifies one cancelled attempt, released
  reservation, no container, and no workspace. Journal/launch unit tests cover
  preclaim session fencing, no-container cancellation, and one STARTING advance.
- Native `make test lint smoke`, the pinned Linux worker profile, and the full
  isolated PostgreSQL/object-storage suite passed.
- Wider cancellation/expiry/fencing fault interleavings remain open.

### D15a: Catalog verified log segments

- Migration 0012 adds immutable, attempt-scoped log ranges and verified artifact
  references. Each stdout/stderr stream starts at sequence 1, advances by
  contiguous inclusive ranges, and records internal missing ranges explicitly.
  Authenticated `RegisterLogSegment` checks fresh authority and exact upload
  scope; identical requests replay, changed requests and reused objects conflict.
- LOG declarations are capped at 1 MiB. Completion publishes only registered
  segments, rejects complete claims with pending objects or known loss, and
  requires registered gaps to appear in its frozen gap claims.
- Unit tests cover range normalization and gap coverage. Real PostgreSQL tests
  cover replay, ordering, immutability, stale cancellation, terminal replay,
  manifest publication, and upgrade from schema 11. A real mTLS gRPC test
  covers registration and changed retry errors. Native test/lint/smoke and the
  full isolated PostgreSQL/object-storage gate passed after the migration
  count assertion was updated.
- The worker spool, binary-safe record format, bounded saturation behavior,
  HTTP cursor, and reconnectable CLI follow remain required D15 work.

### D15b: Read registered segments through an authorized cursor

- `GET /v1/attempts/{id}/logs` now lists one stdout/stderr stream with a
  filter-bound cursor, 1–100 item limit, internal gap metadata, and exact-version
  60-second download grants. Empty polls retain the cursor for reconnect.
- The store checks project ownership before reading immutable ranges. The HTTP
  handler rejects malformed/foreign cursors, signs only catalog objects, and
  rechecks token revocation after grant creation. Cross-project attempts return
  404 without issuing a grant.
- Cursor unit tests and real PostgreSQL HTTP/store integration tests passed,
  including project isolation, pagination, reconnect, exact-version signing,
  and revoked-token rejection. Native test/lint/smoke and the full isolated
  PostgreSQL/object-storage gate passed.
- Completion-only gaps beyond the last registered segment, worker capture and
  bounded spool, binary-safe CLI rendering, and follow polling remain open.

### D15c: Include frozen completion gaps in log follow polls

- Every authorized log page now includes the nullable frozen completion claim.
  Its gap ranges remain visible even when there are no new segment objects.
  The store reads completion before segments so a new completion cannot appear
  alongside an older segment snapshot; follow clients can poll again if the
  terminal record commits during a read.
- Real PostgreSQL tests cover an empty cursor page after a successful attempt
  whose known tail loss extends beyond its final registered object. Native
  test/lint/smoke and targeted isolated PostgreSQL tests passed. The worker
  capture/spool and CLI follow paths remain open.

### D15d: Define a bounded binary segment format

- Rust writes one attempt/stream per `DSPLOG01` object with raw payload bytes,
  per-record sequence and worker capture time. The writer rejects invalid
  records and a full segment without advancing its sequence. Go decodes the
  same bounded format without treating bytes as terminal text.
- Fixed cross-language byte vectors include NUL, invalid UTF-8, an ANSI escape,
  timestamps, and a missing sequence. Tests also cover malformed headers,
  truncation, oversized objects, the 1024-gap bound, and the exact 1 MiB ceiling.
  Both targeted codec suites and native `make test lint smoke` passed.
- Docker streaming, disk spool, transfer/registration, and safe CLI display
  remain separate work; this format does not imply logs are being captured.

### D15e: Bound and isolate on-disk log segments

- `LogSpool` creates a private attempt-local directory outside the workload's
  bind mounts. It caps retained bytes at 256 MiB and segment files at 1024,
  publishes synced files without replacing an existing range, and frees space
  only when a tracked file is removed after delivery.
- Filesystem tests cover permissions, symlink/foreign-attempt rejection,
  immutable range collisions, exact-byte reads, cap reclamation, tiny-segment
  inode pressure, and collision cleanup that preserves existing files. Native
  `make test lint smoke` and the pinned Linux worker profile passed.
- Docker capture, upload and registration, retention-gap accounting, and CLI
  follow remain open. The spool alone does not make logs available to users.

### D15f: Validate worker log registration over gRPC

- The Rust control client now sends `RegisterLogSegment` with a five-second RPC
  deadline. Request validation binds complete authority, request/artifact IDs,
  stream, inclusive range, and bounded ordered gaps. Response validation rejects
  incompatible decision/state pairs while allowing exact terminal replays.
- Unit tests first failed against unimplemented validation, then passed for
  invalid scope/ranges/gaps and rejection semantics. Native `make test lint smoke`
  passed. Durable worker-side upload identity and replay journaling, live
  capture, and actual registration delivery
  remain required before logs appear in the CLI.

### D15g: Journal exact log transfer and registration evidence

- Added per-segment journal records keyed by stream and first sequence. They
  retain fixed declaration, scoped upload identity, observed object version,
  verified artifact, registration request, and accepted acknowledgement.
  Expiring signed URLs remain out of the journal. New same-stream ranges require
  a registered predecessor; exact retries survive worker journal reopen.
- Targeted tests first failed on missing methods, then passed for reopening,
  changed content/version, ordering, registration replies, and secret-free
  persistence. Worker lint passed. See [log-journal.md](../design/log-journal.md).
- The record is ready for the delivery loop, but the worker does not yet stream
  Docker logs or upload/register them; CLI follow remains pending.

### D15h: Drive log delivery from the durable journal

- `deliver_log` now resumes at the saved stage: create/PUT, exact-version
  finalize, or segment registration. An accepted registration is persisted
  before the caller can remove the spool file. Refusal remains explicit; the
  caller owns live authority and retry limits.
- Worker lint and native test/smoke gates passed. The delivery helper is not
  connected to Docker capture yet, so no live-log behavior is claimed.

### D15i: Bound live Docker log capture at the runtime boundary

- The runtime now follows stdout/stderr and feeds a nonblocking channel. It
  splits frames at 64 KiB and limits the queue to 256 chunks (16 MiB of
  payload). Each stream receives a monotone sequence and capture timestamp.
  Queue saturation still drains Docker; missing sequences and final counters
  expose both internal and tail loss.
- Focused tests cover binary bytes, splitting, saturation, and final dropped
  counts. Native test/lint/smoke gates passed. See [log-capture.md](../design/log-capture.md).
- The attempt runner does not consume the new queue yet; segment encoding,
  spooling, delivery scheduling, completion gaps, and CLI follow remain open.

### D15j: Assemble queued chunks into bounded private segments

- Added per-stream `LogAssembler` writers with format-limit and two-second
  flush points. It checksums sealed bytes, publishes them through the private
  spool, and retains pending entries until registration is acknowledged.
  Saturated writes leave the last stored sequence unchanged so the next object
  explicitly spans lost chunks. Final follower counters expose tail loss.
- Focused tests cover saturation, bridged gaps, stream independence, and
  cleanup. Native test/lint/smoke gates passed. See
  [log-assembler.md](../design/log-assembler.md).
- The runner still needs to supervise capture, schedule deliveries, and seal
  aggregate gap evidence before this reaches users.

### D15k: Summarize registered and missing log ranges for completion

- The summary builder combines registered internal gaps with an unregistered
  captured tail per stream. It marks logs complete only after clean capture,
  full registration, and zero known gaps. Adjacent gaps merge; more than 1024
  disjoint gaps fail explicitly rather than disappearing from the manifest.
- Tests cover registered and unregistered ranges, interrupted capture, stream
  independence, invalid ordering, and the limit. Native test/lint/smoke gates
  passed. See [log-summary.md](../design/log-summary.md).
- The runner has not yet wired final capture counters into completion sealing.

### D15l: Expose project-scoped attempt history

- Added `GET /v1/jobs/{id}/attempts` with ordered state, failure, exit, worker,
  cleanup, and timing evidence. Unknown and foreign jobs return the same 404;
  empty histories return `[]`. The ten-attempt job cap keeps the full response
  bounded without pagination.
- Store and HTTP integration tests verify an active attempt and cross-project
  isolation. Native test/lint/smoke and the full isolated PostgreSQL/object-
  storage suite passed. See [attempt-history.md](../guides/attempt-history.md).
- CLI attempt selection and safe log follow remain open.

### D15m: Validate attempt history in the Go client

- The client now requests project-scoped attempt history and rejects mismatched
  jobs, noncanonical identities, unknown states, nonsequential numbering, and
  malformed timestamps before a CLI command can choose an attempt.
- Client tests cover authorized scope and invalid responses. A parallel test
  exposed a new assembler fixture name collision; its process-local counter
  fixes that race. Native test/lint/smoke passed after the fix.

### D15n: Verify catalog log grants and binary objects in the Go client

- The client validates attempt/stream pages and grants, fetches exact object
  versions without project credentials, checks size and SHA-256, decodes the
  binary records, and verifies every catalog sequence gap against their bytes.
- Tests cover binary content, unsafe headers, changed versions, tampering, and
  mismatched gap claims. Native test/lint/smoke passed. See
  [log-client.md](../design/log-client.md).
- CLI rendering and reconnectable follow are still pending.

### D15o: Render verified logs safely and poll attempt cursors

- `dispatch logs JOB_ID` now resolves the newest attempt, fetches both streams
  through validated cursors, and prints escaped one-line binary records.
  `--follow` polls, switches attempts after retries, reports frozen incomplete
  ranges once, and exits after a terminal job/attempt. `--stream` selects one
  stream.
- Local HTTP/object tests cover exact-version download, absence of project
  credentials at storage, control-byte escaping, and terminal follow. Native
  test/lint/smoke passed. See [log-cli.md](../guides/log-cli.md).
- Worker capture/delivery is still disconnected; this command cannot yet show
  logs from ordinary runs until the runner publishes segments.

### D15p: Publish bounded logs from completed Docker attempts

- The worker now reads a bounded Docker stdout/stderr snapshot after exit,
  journals immutable segments, uploads exact object versions, registers each
  segment, and binds registered evidence to the completion claim. A rejected
  registration stops finalization; transfer failure leaves logs incomplete.
- The real daemon integration test emits both streams and verifies catalog
  registration, accepted completion, and safe CLI rendering through the
  isolated PostgreSQL/object-storage fixture. Native test/lint/smoke and the
  full integration suite passed.
- This is an interim 1 MiB combined snapshot after exit. It cannot provide
  live visibility or preserve arbitrary noisy output. The bounded follower,
  queue, assembler, and spool still need runner lifecycle wiring for the full
  D15 gate; truncation is reported as incomplete.

### D15q: Collect a live queue into bounded segments

- Added a collector that polls the Docker follower and bounded capture queue
  together, flushes segments every two seconds, drains the queue after follower
  exit, and carries final per-stream sequence counters for tail-loss reporting.
- Focused tests cover both streams and saturated queue counts, including a
  follower error. The collector is still a component: the attempt runner must
  start it after launch, supervise it through exit, and publish sealed segments
  before this becomes live user-visible logging. See [live-log-collector.md](../design/live-log-collector.md).

### D15r: Capture running Docker output and publish after exit

- The agent now polls Docker's bounded follower and log collector alongside
  execution. It carries the sealed spool and final sequence counters into
  finalization, then registers exact object versions before completing. Failed
  followers and unregistered tails cannot produce `logsComplete=true`.
- The real daemon fixture writes 1.1 MiB of binary stdout plus stderr, checks
  multiple stdout segments and verified CLI rendering, and still exercises
  output publication and terminal cleanup. The first run found Docker's 1 MiB
  JSON-file rotation had discarded early bytes before follower polling. A
  bounded 8 MiB × 2 daemon window passed the targeted fixture after that fix.
- The follower still attaches after the container starts, so a sufficiently
  fast burst can rotate both daemon files before it reads them. This cannot
  satisfy the full loss-accounting gate. Agent completions therefore mark logs
  incomplete even when all observed chunks were registered. Attach before
  start, then deliver segments while the job runs. The full isolated suite
  passed before the conservative flag; the focused noisy-job gate and native
  test/lint/smoke gate passed again after it.

### D15s: Attach to Docker before container start

- The production agent now establishes Docker's attached stdout/stderr stream
  before `start`, launches the bounded collector, and joins its result after
  exit. Launch cleanup aborts unclaimed capture tasks. A recovered container
  that already ran remains conservatively incomplete.
- The real Docker fixture writes 3.3 MiB of NUL bytes, exceeding both 8 MiB
  JSON-file retention windows after escaping. It verifies every byte was
  cataloged across at least four stdout segments, both streams rendered via
  the CLI, and the successful completion records complete logs. The targeted
  isolated fixture, native test/lint/smoke gate, and full isolated
  PostgreSQL/object-storage/Docker integration suite passed.
- Segments are still uploaded after exit; live follow during execution is the
  next D15 gate.

### D15t: Share sealed spool state with a running publisher

- The collector now owns an asynchronously shared assembler. A reader can
  inspect a sealed segment after its two-second flush while Docker continues
  producing output. Finalization locks only around local spool operations;
  it never holds that lock across a network upload or server registration.
- A focused concurrent test verifies a segment becomes available before the
  producer exits, alongside the existing dropped-tail and two-stream tests.
  Native test/lint/smoke and the full isolated PostgreSQL/object-storage/
  Docker integration suite passed. The network publisher is the next slice.

### D15u: Hand off the running capture and its shared assembler

- Docker now creates the shared spool before starting its output collector and
  returns the collector task with the same assembler handle. The launch path
  can retain both through execution, which is needed to publish sealed segments
  while Docker continues writing. Failed launch still aborts the collector.
- Native test/lint/smoke and the full isolated PostgreSQL/object-storage/Docker
  integration suite passed. An earlier full-suite run failed intermittently in
  cancellation and retry; both tests passed alone, and the whole suite passed
  on rerun. The failure was not reproduced or attributed to this change.
- No segment is published before exit yet; that remains the next D15 slice.

### D15v: Publish verified log segments before container exit

- The real-worker test first failed because no segment was visible during a
  running attempt. It now checks that `dispatch logs` reads a verified segment
  while the attempt is still `RUNNING`, then verifies the complete multi-segment
  stdout/stderr catalog and output after the container exits.
- A separate publisher reads sealed spool entries, journals their declaration,
  uploads and registers immutable versions under current lease authority, then
  acknowledges the local entry. It never holds the spool lock over network I/O.
  Execution stops and joins this task before finalization retries any remaining
  entries and freezes the completion summary.
- The focused real Docker test, `make test lint smoke`, and the full isolated
  PostgreSQL/object-storage/Docker integration suite passed. The first worker
  rebuild hit a full disk; deleting only generated Rust incremental cache and
  disabling incremental compilation allowed the same gate to pass.
- Live follow now has real producer-side publication. Interrupted-transfer,
  reconnect, and noisy-job fault scenarios still need explicit gates.

### D16a: Add immutable project-owned dataset records

- The first real PostgreSQL test failed because dataset upload tables did not
  exist. Migration 0013 now separates an upload declaration from the registered
  dataset, generates the writable key from server-owned IDs, and ties the
  registered project/name to its originating upload with a composite foreign key.
- Tests reject cross-project claims, renamed uploads, duplicate registered
  names, mutable declarations or registrations, and unversioned object IDs.
  Older-schema upgrade fixtures now roll back 0013 before replaying their
  original migration scenarios.
- The full isolated PostgreSQL/worker integration suite, native test/lint/smoke,
  and fresh migration/rollback/reapply gates passed. No dataset upload API,
  object verification, admission resolution, or worker staging exists yet.

### D16b: Allocate replay-safe dataset upload keys

- A real PostgreSQL test first failed because the upload operation was absent.
  `CreateDatasetUpload` now validates project identity and content metadata,
  locks the project against concurrent disablement, and creates a single
  server-scoped key for each project/request ID. A changed replay conflicts.
- Thirty-two concurrent identical requests returned one upload ID and key:
  one winner and 31 replays. The test also rejects an unsafe name, an upload
  above the current single-part bound, and allocation for a disabled project.
- The full isolated store/worker suite passed. Native test/lint/smoke passed.
  Grant issuance, exact-version verification, and registration remain next.

### D16c: Register one verified immutable dataset version

- A real PostgreSQL test first failed because registration did not exist. The
  store now validates a bounded sorted `tar.v1` file manifest, invokes an
  exact-version verifier outside database locks, then rechecks project state
  and upload ownership before committing the immutable name/version/manifest.
- Tests reject a corrupt object with no dataset row, changed-version replay,
  unsafe or ambiguous paths, and a project disabled during verification. A
  same-version replay returns the original registration without re-verifying.
- The full isolated store/worker integration suite and native test/lint/smoke
  passed. This slice uses an injected verifier to test the transaction; the
  public API must wire it to the real S3-compatible verifier and test that
  composition before claiming end-to-end dataset registration.

### D16d: Issue scoped dataset upload sessions

- The HTTP integration test first failed to compile without an upload response
  or route. `POST /v1/datasets/uploads` now accepts a bounded strict JSON
  declaration with a UUID request ID, calls the project-scoped allocation, and
  signs only its server-generated key for 60 seconds with the declared length
  and SHA-256. Identical retries return the same upload ID with a new grant;
  changed declarations conflict.
- Real PostgreSQL tests cover read-token denial, cross-project separation,
  malformed and oversized requests, signer failure with durable replay, and
  token revocation during signing. The endpoint returns no dataset registration;
  exact-version completion and a real storage-backed workflow remain required.
- The full isolated PostgreSQL/worker integration suite and native
  test/lint/smoke gate passed. A first unprivileged native run hit a local
  socket permission error in existing Rust fault tests; the permitted rerun
  passed without code changes.

### D16e: Complete an immutable dataset against real storage

- A new HTTP integration test first failed to compile without a completion
  response or route. The submit-scoped endpoint now accepts a bounded strict
  manifest request and calls `RegisterDataset` with the real S3-compatible
  exact-version streaming verifier. It rechecks token revocation after object
  verification, before registration.
- The isolated PostgreSQL and versioned SeaweedFS test writes a corrupt version
  directly at the allocated key and proves it returns an integrity error with
  no dataset row. It then uploads a valid archive through the signed grant,
  registers that returned version, and checks same-version replay, changed
  version conflict, read-token denial, and cross-project 404.
- Native test/lint/smoke and the full combined PostgreSQL, worker, and
  versioned-object-storage integration suite passed.

### D16f: Resolve registered names within one project

- The PostgreSQL test first failed because `ResolveDatasetNames` did not exist.
  The store now reads a bounded set of project-owned registrations and returns
  their immutable object versions and manifests in input order, preserving
  repeated names for separate mounts. A missing name rejects the entire set.
- The test covers ordered results, repeated names, cross-project isolation,
  missing and invalid names, and project disablement. The HTTP submission and
  worker execution paths still reject inputs until resolved bindings are
  included in the admitted execution contract and staged safely.
- Native test/lint/smoke and the full isolated store/worker integration suite
  passed.

### D16g: Add typed dataset client metadata calls

- The client test first failed to compile without dataset upload/completion
  types and calls. The Go client now sends bounded declarations and manifests,
  validates project-shaped upload keys and signed URL/header scope, and checks
  completion identity and manifest consistency before returning a registration.
- Tests cover the success contract and reject unscoped keys, changed URL paths,
  credential-bearing headers, and expired grants. The client does not yet
  transfer archive bytes; a separate slice will enforce transfer integrity and
  return the exact uploaded version to completion.
- Native test/lint/smoke passed.

### D16h: Transfer declared dataset archive bytes

- The client test first failed because there was no byte-upload method. The
  client now binds a session to the declared size and SHA-256, validates bytes
  before network I/O, uses only signed storage headers on a credential-free
  transfer client, refuses redirects, and requires a non-null object version
  from the PUT response. Completion checks the returned registration against
  the original declaration when available.
- HTTP fixtures verify a valid versioned transfer, same-length corruption
  rejected before transfer, expiry rejection, redirect refusal, missing-version
  rejection, and no project bearer token or cookies sent to storage. The real
  isolated PostgreSQL/SeaweedFS test additionally replays an API declaration
  through the Go client and uploads its signed bytes before exact-version
  completion. The command-line archive builder remains next.
- Native test/lint/smoke and the targeted real-storage composition passed.

### D16i: Build bounded deterministic dataset archives

- The CLI archive test first failed because no builder existed. The builder now
  reads regular files beneath an opened source root, sorts relative paths,
  writes stable `tar.v1` metadata, computes each file's SHA-256 from the bytes
  written, and caps the complete archive at 64 MiB.
- Tests confirm byte-for-byte stability across file timestamp changes and
  matching manifest content, while rejecting empty trees, symlinks, hardlinks,
  and oversized files before an upload session is requested. CLI command
  wiring and end-to-end upload remain next.
- Native test/lint/smoke passed.

### D16j: Expose dataset upload and completion in the CLI

- The CLI test first failed with usage because the command did not exist.
  `dispatch dataset upload` now builds the bounded archive, declares its hash,
  PUTs through a scoped signed grant, and completes exact-version registration.
  It prints recovery identifiers before uncertain network steps; a retry with
  `--request-id` and `--resume-version` completes without another upload.
- Local HTTP fixtures verify archive identity, no token on storage traffic,
  registration output, and no second PUT on resume. The isolated PostgreSQL
  and versioned SeaweedFS test runs the real CLI command through the API and
  storage adapter. Input-backed job execution remains blocked until staging.
- Native test/lint/smoke and the targeted real-storage CLI composition passed.

### D16k: Verify and publish dataset archives on the worker

- The new Rust worker test first failed because there was no staging module.
  `stage_archive` now validates the sorted `tar.v1` manifest, extracts only
  declared regular files into a private worker-owned directory, hashes every
  file, and publishes the sealed tree with an atomic no-replace rename.
- Tests cover valid publication, same-name replay rejection, changed bytes,
  undeclared or missing entries, symlinks, and unsafe paths. Failed staging
  removes the private tree and never publishes partial inputs. The archive is
  limited to 64 MiB and 1024 files, matching dataset registration.
- Native test/lint/smoke passed. This is a local staging primitive only:
  version-pinned download, cache ownership/eviction, admitted input bindings,
  and container mounts are still required before jobs can consume datasets.

### D16l: Download one exact dataset archive version on the worker

- The Rust worker test first failed because no dataset download module existed.
  `DatasetDownloader` now accepts only a bounded short-lived HTTPS grant (or
  loopback HTTP in development) whose path and `versionId` match the declared
  object. It uses a storage-only client with no proxy, redirect, decompression,
  or implicit retry, and never carries worker mTLS credentials to storage.
- The transfer writes to a private temporary file, bounds the stream to the
  declared 64 MiB maximum, checks exact length and SHA-256, and atomically
  publishes a read-only archive without replacing an existing file. Tests cover
  success, same-name replay, same-length corruption, redirect refusal, wrong
  version, and expired grants, with no partial published file on failure.
- Native test/lint/smoke passed. The primitive is not connected to admission,
  cache pinning, staging, or Docker mounts yet; input-backed jobs remain
  explicitly unsupported.

### D16m: Compose download with manifest-verified staging

- `prepare_dataset` now downloads the exact signed archive into a private
  temporary file, calls the worker's per-file manifest verifier, and removes
  the archive whether publication succeeds or fails.
- A local HTTP integration test serves an archive with a valid object digest.
  It first gives the worker a mismatched file manifest and verifies no input
  tree or temporary archive remains; with the correct manifest, only the
  verified read-only tree is published. Native test/lint/smoke passed.
- This handoff still runs independently of job acquisition. Cache pinning,
  admission bindings, Docker mounts, and a real storage-backed worker test
  remain before input-backed jobs are enabled.

### D16n: Define pin-aware cache capacity and eviction policy

- A focused Rust test first failed because no cache index existed. `CacheIndex`
  now tracks immutable entry sizes, pins, and deterministic recency. When an
  incoming archive would cross the high watermark, it selects least recently
  used unpinned entries and prefers reclaiming to the low watermark. It refuses
  an oversized entry or an admission that cannot fit without evicting a pin.
- Tests cover pin protection, multiple LRU victims, recency changes, capacity
  failure, duplicate insertion, and accounting after removal. Native
  test/lint/smoke passed.
- This is a policy component only. The filesystem cache must apply each plan
  and remove an index entry only after safe on-disk deletion; attempt-lifetime
  pins and restart reconciliation are still required.

### D16o: Store verified inputs in a pinned on-disk cache

- The focused worker test first failed because no cache store existed. A
  process-local `CacheStore` now accepts only an empty worker-owned private
  root, keys entries by exact object version and typed manifest, and composes
  download plus staging under a serialized cache operation. Cache hits reuse
  the sealed tree without a new storage grant.
- The store holds pins through `CachePin`, applies LRU plans only to unpinned
  trees, and removes index entries only after on-disk deletion succeeds. A
  partial deletion poisons the store rather than risking reuse of an incomplete
  tree. Tests cover reuse, pinned capacity refusal, unpinned eviction, corrupt
  transfer cleanup, and retry with a valid archive. Local HTTP fixtures are
  used; native test/lint/smoke passed.
- This store is not yet part of the agent lifecycle. Startup must reconcile
  prior mounts before it creates an empty cache root; worker assignment
  bindings, input mounts, disk-pressure admission, and real storage-backed
  execution remain open.

### D16p: Add immutable project-scoped job input bindings

- The PostgreSQL test first failed because `job_inputs` did not exist.
  Migration 0014 records each input's ordered mount path and dataset ID with
  composite foreign keys tying both the job and dataset to the same project.
  Bindings reject later updates or deletion, so retries cannot silently switch
  to a different registered dataset version.
- Tests reject cross-project bindings and mutation. Older-schema rollback
  fixtures now remove 0014 before 0013, and the migration-count check reflects
  fourteen applied migrations. Fresh apply/rollback/reapply, the full isolated
  store/worker integration suite, and native test/lint/smoke passed.
- Submission does not write `job_inputs` yet, and acquisition still rejects
  nonempty inputs. The schema is a durability boundary for the next admission
  slice, not an enabled input-backed execution path.

### D16q: Commit resolved bindings with job submission

- The PostgreSQL test first failed because `SubmitJobResolved` did not exist.
  The store now requires one ordered registered binding per declared input,
  checks each dataset ID/name/project again inside the admission transaction,
  and commits all `job_inputs` rows with the job, idempotency key, and first
  event. The original `SubmitJob` remains the input-free wrapper.
- Tests verify the bound dataset and mount path, same-key replay, and complete
  rollback when a forged dataset ID is supplied. Native test/lint/smoke and
  the full isolated PostgreSQL/worker integration suite passed.
- The HTTP endpoint still returns 501 for inputs, and acquisition still rejects
  them. Those gates remain until assignment delivery, worker validation,
  cache ownership, and mounts can execute the stored binding safely.

### D16r: Replay a job's exact durable input bindings

- The PostgreSQL test first failed because `LoadJobInputs` did not exist. The
  reader now joins ordered job bindings to immutable dataset registrations and
  upload object metadata, returning the exact object version, archive digest,
  file manifest, and mount path admitted with the job.
- The test verifies version and manifest replay, rejects cross-project reads,
  and detects a mount path that disagrees with the canonical job spec. Native
  test/lint/smoke and the targeted real PostgreSQL test passed.
- Acquisition does not yet attach these bindings to an assignment. The worker
  protocol must carry the typed manifest and a short-lived version-pinned
  download grant before input-backed execution can be enabled.

### D16s: Define the versioned archive assignment contract

- The protocol fixture first failed to compile because `InputManifest` could
  not carry a registered archive or file manifest. The assignment now has one
  `ObjectVersion` archive, its typed `tar.v1` manifest JSON, mount path,
  dataset ID, signed download URL, and expiry per input. Field 3 from the old
  unused per-file-object shape is reserved to prevent ambiguous wire decoding.
- Go bindings were regenerated. The Go → Rust → Go fixture checks the archive,
  manifest, mount, expiry, and 64-bit size on direct and paged assignments;
  generated-code parity and native test/lint/smoke passed.
- Store acquisition and worker execution still reject nonempty inputs. The
  server must populate this contract from durable bindings and sign the exact
  object version; the worker must validate it before staging and mounting.

### D16t: Validate dataset assignments on the worker

- The wire contract now also carries the dataset's logical name so the worker
  can compare it with the canonical job spec; Go/Rust bindings and the protocol
  fixture were regenerated. `validate_inputs` checks ordered names and mounts,
  dataset IDs, nonoverlapping paths, bounded typed file manifests, archive
  size, exact version URL, and grant expiry before transfer.
- Focused Rust tests cover a valid input and mismatched name, mount, manifest,
  archive, version, and expiry. Protocol round-trip, generated-code parity,
  and native test/lint/smoke passed.
- This validator is not yet called by `ExecutionSpec::from_assignment`, which
  still rejects all inputs. It will be connected only with cache ownership and
  Docker mounts, so an input-backed job cannot run without its data.

### D16u: Carry frozen bindings through acquisition and recovery

- A real PostgreSQL test first failed because `WorkAssignment` had no input
  metadata. Fresh acquisition now loads the ordered immutable job bindings in
  its transaction. Request replay and `ListAssignments` reload the same archive
  version and file manifest from the database rather than process memory.
- The test verifies one registered version across first acquisition, replay,
  and recovery paging. Native test/lint/smoke and the full isolated
  PostgreSQL/worker integration suite passed.
- HTTP still returns 501 for input jobs. The worker RPC response has not yet
  populated or signed the input fields, and the Rust execution path still
  rejects inputs; a container cannot launch without them.

### D16v: Sign exact dataset versions in worker assignments

- Acquisition and recovery now translate each durable input binding into the
  worker's archive contract, including its registered file manifest and mount.
  After the database transaction commits, the RPC signs a short-lived download
  grant for that exact object version. An uncertain acquisition reply can replay
  the same binding with a fresh grant; a missing signer returns an unavailable
  error rather than an incomplete assignment.
- Recovery page budgeting now includes manifests and signed URL headroom; the
  RPC checks exact serialized size after signing. Focused unit tests and an
  isolated PostgreSQL test verify the pinned version through acquisition replay
  and recovery. `make test lint smoke` and the full isolated PostgreSQL/worker
  integration suite passed.
- HTTP still rejects input jobs, and the Rust agent still rejects input-backed
  execution. Cache ownership, mounts, and disk-pressure admission remain next.

### D16w: Bind parsed job inputs to the worker assignment

- The Rust execution parser now accepts declared inputs only when ordered wire
  dataset names and mount paths exactly match the hashed job document. It also
  rejects malformed names, escaping paths, and overlapping mounts before the
  runtime receives them. A focused test first failed under the blanket input
  rejection, then passed with positive and negative binding cases.
- The control client still refuses input-backed assignments. This keeps worker
  execution closed until validated cache pins and read-only Docker mounts are
  connected. The focused Rust test and native tests passed; the first full gate
  stopped at formatting, then `make lint smoke` passed after formatting.

### D16x: Mount verified input trees read-only in Docker

- A container now requires exactly one prepared source for each declared input,
  in job order. Workspace preparation rejects aliases, overlapping or escaping
  mount targets, and sources that are not sealed worker-owned directories. The
  Docker adapter adds those binds read-only and includes them in inspection
  checks, so a replayed container with different mounts cannot be adopted.
- The first real Docker test exposed a nested-mount failure: Docker could not
  create `/inputs/data` after mounting `/inputs` read-only. Preparation now
  creates validated mountpoint directories in the private workspace first.
  The rerun passed with the container reading verified bytes from the exact
  mount and observing that mount as read-only. The runtime fixture also reopens
  sealed test directories only after removing its isolated containers.
- The worker client and HTTP submission still reject input-backed jobs. The
  agent must own cache pins across container cleanup and handle staging failure
  before that gate can open. Native tests and the real Docker suite passed; the
  first full gate stopped on test-module placement, then `make lint smoke` passed.

### D16y: Reconcile the cache root before worker readiness

- Once Docker inventory proves old containers absent, startup now reopens and
  removes the previous incarnation's sealed `.dataset-cache` tree, then creates
  a fresh empty 0700 cache root. A symlink in place of the reserved root stops
  readiness; it is never followed. A focused test first failed under the old
  unknown-directory guard, then passed for sealed contents, permissions, and
  alias rejection.
- The agent has not yet constructed `CacheStore` from this root or staged inputs
  into it, so the input admission gate remains closed. `make test lint smoke`
  passed.

### D16z: Compose assignment validation, cache staging, and mount preparation

- `stage_inputs` validates every signed archive against the hashed job's ordered
  dataset names and mount paths before touching the cache. It prepares each
  exact object version, binds only the sealed cache directory into the private
  workspace, and returns the pins for the agent to hold through container
  cleanup. Errors expose no bearer URLs.
- A local HTTP test first failed because this composition entry point was
  absent. It now verifies the downloaded file bytes and workspace mountpoint;
  a changed download URL is rejected even when the dataset is already cached.
  The agent still has not called this helper or opened input-backed acquisition.
  `make test lint smoke` passed.

### D16aa: Initialize the cache in the running worker

- Agent configuration now bounds optional cache high/low watermarks (defaults
  512/384 MiB). After reconciliation reports readiness, acquisition opens the
  fresh `.dataset-cache` root once. The assignment path calls the composed
  staging helper before Docker for input-backed work and retains returned pins
  until physical cleanup; a stopped authority cannot proceed to launch.
- The Rust client still rejects input-backed assignments, and HTTP submission
  still returns 501. This preserves the current execution gate while failure
  completion and grant refresh are implemented. Focused configuration tests
  passed, along with `make test lint smoke` and the full isolated PostgreSQL and
  worker integration suite. The first native gate stopped at Clippy's argument
  limit; grouping cache and downloader dependencies fixed that before rerun.

### D16ab: Complete unlaunched dataset transfer failures

- A failed input download or archive staging now seals a stopped
  `TRANSFER_FAILED` completion only when the journal has no container or exit
  observation. The worker delivers that exact request before removing its
  private workspace, allowing the server to release capacity and schedule the
  job's declared retry. If cancellation wins, the rejected transfer result is
  durably superseded by an unlaunched cancellation acknowledgement.
- Focused Rust journal tests prove replay and cancellation supersession.
  Isolated PostgreSQL tests prove an ASSIGNED attempt becomes FAILED/RETRY_WAIT
  with its reservation released, and prove the cancellation order. Other input
  validation/cache/mount errors still stop the agent; grant refresh and the
  input admission gate remain unfinished. `make test lint smoke` and the full
  isolated PostgreSQL/worker integration suite passed.

### D16ac: Reject dataset substitution during grant refresh

- `validate_replayed_input` compares a replayed assignment with the original
  durable assignment, ignoring only freshly computed authority time and signed
  URL/expiry fields. It then revalidates the full input manifest and the
  selected grant. A changed archive version, dataset ID, or job hash is never
  accepted as a refresh.
- The focused Rust test first failed because this comparison did not exist;
  it now passes positive refresh and substitution cases. The agent does not
  request per-input refresh yet. A parallel cache test exposed a collision in
  its timestamp-based temporary directory names; adding a process-local nonce
  fixed that fixture. The journal suite also exposed a lock-order deadlock in
  this test's second fixture; acquiring both fixtures before the async work
  resolved it. `make test lint smoke` passed with localhost socket access.

### D16ad: Admit validated input assignments and refresh each transfer grant

- The worker control client now accepts an input assignment only when its
  canonical job inputs match every pinned manifest and signed capability.
  Invalid versions or download grants are rejected before the agent claims
  the assignment.
- Before staging each input, the agent replays the same acquisition request
  ID to obtain a fresh grant. It compares the replay with the durable original
  assignment, stages only the selected validated input, and retains each cache
  pin until the container and workspace are removed. A replayed cancellation
  acknowledges the still-unlaunched attempt. Live end-to-end verification
  remains pending.

### D16ae: Open project-scoped HTTP dataset admission

- `POST /v1/jobs` resolves each input name under the authenticated project ID
  and passes those immutable bindings into the existing atomic job submission.
  Replayed submissions return the committed job before calling the registry or
  dataset resolver. Missing and cross-project names return 404.
- An isolated PostgreSQL HTTP test verifies the pinned ID/version, recovery
  during a resolver outage, and rejection of unowned names. A live job that
  downloads and mounts the dataset remains the next release gate.
  `make test lint smoke` and the full isolated PostgreSQL/worker integration
  suite passed.

### D16af: Run one dataset-backed job through the real worker and Docker

- The existing CLI-to-worker integration now uploads a local dataset to the
  isolated versioned object store, submits a job with that input, reads the
  read-only mount in Docker, and verifies the resulting output through the CLI.
  This exercises HTTP admission, acquisition replay, download, cache staging,
  mount, completion, and publication together.
- The targeted and full isolated object-store/PostgreSQL/Docker suites passed.
  Test cleanup now reopens only the fixture's sealed cache directories so the
  temporary test root can be removed. Dataset corruption, cancellation, and
  multi-input fault cases remain to be tested end to end.

### D17a: Add bounded sweep and child identity schema

- Migration 0015 adds a project-owned sweep record, a 1,000-child bound,
  concurrency and failure-policy checks, and child indices linked to the
  owning project's sweep. Duplicate indices and orphan sweep/index pairs are
  rejected by PostgreSQL before scheduling exists.
- Focused isolated PostgreSQL tests passed for valid children, duplicate
  indices, cross-project links, invalid pairs, count limits, and policy bounds.
  The older-schema upgrade fixtures now reverse migration 0015 before earlier
  migrations. `make test lint smoke` and the full isolated
  PostgreSQL/worker suite passed. Sweep submission and scheduling remained
  unimplemented at this slice.

### D17b: Commit expanded sweep children atomically

- `SubmitSweepResolved` validates a pinned template, expands stable child
  indices, and inserts the sweep, all children, their input bindings, events,
  and project-scoped idempotency claim in one transaction. Replay returns the
  same ordered child IDs. An over-quota sweep leaves no request claim. Sweep
  policy and child indices are immutable after admission.
- A race-enabled isolated PostgreSQL test submits the same 27-child matrix
  concurrently eight times, verifies one identity and stable environment
  values, and checks the quota rollback. `make test lint smoke`, focused
  migration tests, and the full isolated PostgreSQL/worker suite passed. This
  store operation remains internal until
  scheduler concurrency and failure-policy enforcement are ready.

### D17c: Enforce the active sweep-attempt cap during acquisition

- Candidate ranking counts ASSIGNED through FINALIZING attempts by sweep and
  reports `SWEEP_CONCURRENCY` once `maxConcurrent` is reached. The assignment
  transaction rechecks that count after locking, before reserving capacity.
  An unrelated runnable job can backfill while another sweep child is blocked.
- An isolated PostgreSQL test verifies the first child runs, concurrent fresh
  requests cannot start its sibling, and an unrelated job still acquires.
  `make test lint smoke` and the full isolated PostgreSQL/worker suite passed.
  Terminal release and fail-fast policy need separate verification.

### D17d: Apply sweep fail-fast with permanent child failure

- Permanent FAILED jobs now cancel QUEUED/RETRY_WAIT siblings atomically with
  completion, lease reaping, or session recovery. Retrying children do not trigger
  fail-fast. Optional active cancellation records stop intent while preserving
  reservations until stop acknowledgement or fencing; unrelated jobs are untouched.
- Failure paths acquire the complete sweep job lock set in UUID order before
  attempt locks. An observed blocked PostgreSQL transaction verifies completion
  does not hold a higher job while waiting for a lower sibling, protecting
  independent sorted lease-renewal batches from deadlock.
- The regression first failed for permanent completion and worker loss. Focused
  race-enabled PostgreSQL tests now verify both policies, retry preservation,
  reaping, session takeover, exact completion replay, sibling-event rollback,
  stop propagation/acknowledgement, and terminal sweep-slot release. The older
  reaper lock-observation fixture now identifies its dedicated connection rather
  than exact SQL text. `make test lint smoke` and the full isolated
  PostgreSQL/worker suite passed; a separate model review found no required changes.
- [Sweep behavior](../guides/sweeps.md) documents the internal contract. Public admission,
  progress, results, and real sweep execution remain required work.

### D17e: Admit bounded sweeps through authenticated HTTP

- `POST /v1/sweeps` checks submit permission and matching projects, rejects local
  template paths, resolves the template image and datasets, then inserts the
  sweep and all children through the existing bounded transaction. Original
  request identity is checked before resolution; replay returns stable child IDs
  during a registry outage. Canonical hashing normalizes retry sets while
  retaining parameter value order.
- The regression first returned endpoint-not-found. Focused race-enabled HTTP,
  spec, and store tests now verify eight duplicate 27-child submissions create
  one sweep, all children retain the frozen dataset, the image is pinned, roles
  and projects are enforced, changed requests conflict, dependency failures leave
  no rows, and malformed/oversized requests fail with structured status codes.
  `make test lint smoke` and the full isolated PostgreSQL/worker suite passed.
  Separate model review found no required changes; repeated bounded expansion
  remains an optional admission optimization for later measurement.
- [HTTP API](../guides/http-api.md#sweep-admission) documents the request/response contract.
  CLI submission, progress, result export, and live multi-host sweeps remain open.

### D17f: Resolve local templates and submit sweeps from the CLI

- `dispatch sweep validate FILE` performs offline bounded validation and reports
  child count/hash. `dispatch sweep submit FILE` resolves relative template paths
  beside the sweep file and sends only the embedded template. The server parser
  still rejects local paths. Inline templates and file references are mutually
  exclusive; nested Job fields retain strict parsing.
- The recovery key is written to stderr before submission; JSON stays on stdout.
  The typed client verifies unique child identities/count, concurrency, pinned
  image, and canonical template identity before accepting a response. The schema
  example validates as 27 children. Unit tests cover missing files, strict local
  source selection, preserved recovery keys, and malformed/tampered responses.
- A real CLI-to-HTTP-to-PostgreSQL test recovers the same 27 children during a
  resolver outage. `make test lint smoke` and the full isolated PostgreSQL/worker
  suite passed. A separate model review found no required changes.
  Progress inspection, result export, and real multi-host sweep execution remain.

### D17g: Read consistent sweep progress and bounded accepted-result pages

- Internal `GetSweep` scopes the parent and children to a project and reads one
  repeatable-read snapshot for aggregate counts and ordered child pages. Aggregate
  state finishes only after all children are terminal. Child metrics follow only
  accepted successful completion references, preserving decimal numbers rather
  than converting them to floating point.
- Pagination caps both rows (100) and child JSON (2 MiB), resuming before an
  overflow child. A wide 100-child matrix verifies multiple pages cover every
  child once within the byte limit. Focused PostgreSQL tests also verify mixed
  queued/retry/cancel/success progress, scope rejection, stable parameter indices,
  and exact 9007199254740993 metrics while excluding a retry's diagnostics.
- The initial SQL regression caught the completion manifest's byte storage;
  metric extraction now converts its validated UTF-8 bytes explicitly to JSON.
  `make test lint smoke` and the full isolated PostgreSQL/worker suite passed;
  separate model review found no required changes. An additional focused real
  database test commits cancellation between the two reads and verifies one
  page retains the old consistent snapshot while a fresh page sees cancellation.
  HTTP/CLI inspection and result export remain required.

### D17h: Expose project-scoped sweep progress over HTTP

- `GET /v1/sweeps/{id}` returns sweep-wide counts, logical aggregate state, and
  ordered child parameters/accepted metrics. The bounded page response includes
  a versioned cursor tied to the sweep; every continuation rechecks token scope.
  Limits default to 50, cap at 100 rows, and retain the store's 2 MiB child budget.
- Focused race-enabled PostgreSQL HTTP tests verify first/continuation pages,
  updated cancellation counts, read/submit roles, foreign-project concealment,
  and malformed/wrong-sweep cursor rejection. Unit tests cover missing cursor
  position, version, length, bounds, repeated/unknown query fields, and defaults.
  `make test lint smoke` and the full isolated PostgreSQL/worker suite passed.
  Separate model review caught an all-zero UUID returning 422 rather than 404;
  the new real-database regression failed before the fix and passed after it.
  Follow-up review confirmed no remaining blockers.
- [HTTP inspection](../guides/http-api.md#sweep-inspection) defines the response and cursor
  semantics. CLI inspection, result export, and live sweep gates remain required.

### D17i: Validate typed sweep inspection pages in the Go client

- `GetSweep` sends bounded cursor requests and returns typed summary, parameters,
  and accepted metrics. It rejects inconsistent progress, child identity/order,
  premature end of results, missing/reused cursors, unaccepted metrics, quoted
  numbers, and nonfinite/underflowing numbers while retaining decimal precision.
- Contract tests first failed for the missing client method. Focused client tests
  now pass, and a real HTTP/PostgreSQL test verifies first and continuation pages
  through this client. `make test lint smoke` passed. Separate model review found
  PostgreSQL's exponent expansion could exceed the original numeric-token limit;
  a real accepted-metric regression reproduced the rejection. The client now
  allows bounded normalized decimals. Focused store/API and native client/CLI
  tests plus affected-package vet passed after the fix; follow-up review found
  no remaining blockers.
- CLI inspection, CSV/JSON export, and live sweep execution remain required.

### D17j: Inspect sweep progress and child metrics from the CLI

- `dispatch sweep get ID` reads one bounded page, showing sweep-wide counts and
  ordered children with parameters/accepted metrics. `--json` emits the complete
  HTTP page; `--limit` and `--cursor` expose explicit continuation. Text escapes
  untrusted parameters and names while preserving exact numeric metric values.
- The CLI regression first failed for the unsupported command, then passed for
  text/JSON pages, continuation, terminal controls, precision, and invalid flags.
  A real HTTP/PostgreSQL integration test invokes the CLI with a project read
  token and verifies current cancellation counts and paged children.
- `make test lint smoke` and the focused real HTTP/PostgreSQL CLI test passed;
  separate model review found no blockers. CSV/JSON export and live sweep
  execution remain required.

### D17k: Export complete sweep child results as CSV or JSON

- `dispatch sweep export ID [--format json|csv]` follows pages, checking immutable
  identity, contiguous child indices, unique IDs, cursor progress, and final count.
  Collection completes before output with a 32 MiB encoded-JSON budget. Running sweeps can
  advance between page snapshots; export does not claim a single global snapshot.
- JSON preserves typed numeric tokens and result identity. CSV uses sorted metric
  columns, blank missing metrics, and JSON-encoded parameter objects for exact
  escaping and spreadsheet safety. A 256-column metric union cap prevents sparse
  output amplification; JSON remains available for wider metric sets.
- Collection tests first failed for the missing method, then passed for complete
  traversal, cross-page identity/membership rejection, and the real 32 MiB bound.
  CLI tests verify both formats, decimal precision, missing values, parameter
  controls/commas/quotes/formula-like strings, late-request failure without stdout,
  and CSV flush/column-bound errors. A real HTTP/PostgreSQL test invokes export.
- `make test lint smoke`, focused client/CLI tests, and real HTTP/PostgreSQL
  CLI export passed. Separate model review found no blockers. The collection
  fixture also verifies legitimate state/count advancement between pages.
  Live 27-child execution and sweep failure demonstrations remain required.

### D17 next gate: Connect real worker metric ingestion before live sweeps

This recorded gap is resolved by D17l/D17m below; the live sweep gate remains open.

- Inspection while preparing the real 27-child Docker gate found
  `prepare_completion` leaves `metrics_json` at its default. The existing server
  acceptance/store/client/export tests establish the downstream contract, but
  do not prove automatic ingestion from a real workload's `metrics.json`.
- The next atomic slice must bind bounded metric bytes to the declared, verified
  output artifact and durable completion, retaining the source file. It needs
  malformed/oversized/changing-file coverage before live sweep/export evidence.
  No live 27-child success or independent multi-host result is claimed.

### D17l: Read bounded metrics from the collected output inode

- `CollectedOutput::read_metrics` reads only the declared `metrics` output's held
  file handle, caps allocation at 64 KiB, and rechecks size, checksum, and metadata
  stability before returning raw bytes. It reuses completion signing's strict
  numeric-object parser and rewinds the source for artifact upload.
- Invalid or oversized metric content returns no canonical values while leaving
  the source available for diagnostic upload. Changed file identity/content is
  rejected. The reader never reopens a workload path to obtain metric bytes.
- Tests first failed for the missing reader, then passed for exact whitespace,
  large integer/exponent tokens, path replacement with a symlink, malformed and
  oversized retained diagnostics, and same-size/shrink/grow mutations. Separate
  model review found no blockers. `make test lint smoke` and the Linux worker
  suite passed, including every new file-reader regression on both platforms.
  Daemon finalization wiring and live sweep execution remain required.

### D17m: Bind real worker metric output to durable completion

- Finalization reads the collected metric source on the blocking I/O task and
  attaches exact validated bytes only after artifact upload is acknowledged.
  Invalid/oversized metrics force `OUTPUT_INVALID` while preserving an uploaded
  diagnostic source in the attempt catalog, without canonical metric references.
  Later transfer failures retain this classification; execution failures keep
  their existing precedence. Completion is sealed through the existing journal.
- A real daemon/Docker/PostgreSQL/S3 regression first reproduced an uploaded metric
  artifact followed by rejected completion and an ACTIVE job. After wiring, valid
  large integer/exponent/whitespace metrics become accepted results. Malformed and
  oversized files fail without canonical values, retaining verified source
  artifacts. A storage-outage case verifies invalid metrics do not become a
  transfer-retryable failure. Lost upload/artifact/completion replies replay exact
  evidence and preserve the raw source bytes.
- Focused real-stack cases, `make test lint smoke`, the Linux worker suite, and
  the complete combined PostgreSQL/Docker/object-store suite passed. One Linux
  fixture run failed compiler lookup; the configured compiler executed directly
  in a fresh container, and the controlled retry passed. Separate model review
  found no blockers and clarified diagnostic retention's declared-size boundary.
  Live 27-child sweep execution and failure demonstrations remain required.

### D17n: Execute and export a real 27-child sweep locally

- Added a CLI-to-HTTP-to-PostgreSQL-to-worker/Docker/S3 integration test for a
  3 algorithm × 3 rate × 3 seed matrix. Same-key submission recovers the same
  27 immutable child IDs. Three separately enrolled native worker processes
  share Docker Desktop; the sweep allows two active attempts.
- All 27 children succeeded with one attempt each, across three local worker
  identities. The acquisition probe observed a peak of two attempts across
  ASSIGNED through FINALIZING, and all terminal reservations were released.
  This live observation supplements the store's transactional concurrency tests.
- JSON export retains child order, parameters, accepted attempts, and exact
  large-integer/numeric metrics. CSV rows and seven-child inspection pages agree
  with JSON. CLI artifact download preserves the original metric source bytes.
- The focused race-enabled real-stack gate passed in 65 seconds. These are
  native macOS worker processes running Linux containers on one Docker daemon,
  using development soft scratch and a fixture image resolver. This does not
  establish independent Linux-host execution, strict scratch enforcement, or
  registry availability. Worker-loss/fail-fast sweep demonstrations remain open.
- `make test lint smoke` and the complete combined PostgreSQL/Docker/object-store
  suite passed, including the new sweep test. Separate model review found no
  required code or documentation changes.

### Operator guide: Reconcile dataset and sweep instructions

- Removed obsolete input-free-only and HTTP 501 statements from `running.md`.
  The guide now describes project-owned immutable dataset admission, verified
  staging/read-only mounts, and current sweep inspection/export commands.
- Checked the instructions against HTTP admission, CLI command parsing, worker
  configuration, and the passing dataset-backed and 27-child real-stack tests.
  Cached-image, soft-scratch, independent-host, and failure-demo limits remain
  explicit. This documentation change does not add runtime behavior.
- Binary help confirms the documented command syntax, relative guide links
  resolve, and `git diff --check` passed. Separate model review found no blockers
  and clarified that the JSON-output paragraph describes job commands.

### D17o: Share real sweep fixture setup before failure scenarios

- Extracted isolated storage/database, CLI submission, and three enrolled daemon
  setup from the 27-child test. Its execution/export assertions remain unchanged.
  Workers stop before fixture-owned containers are removed, and the service stops
  before its pool closes. Context cancellation is registered with fixture cleanup.
- The focused real-stack 27-child gate and `make test lint smoke` passed after
  extraction. Separate model review found no blockers. No production behavior or
  additional failure coverage is claimed by this refactor.

### D17p: Verify both fail-fast policies with live Docker siblings

- Added two real-stack 27-child scenarios: one child exits 7 with valid diagnostic
  metrics while another runs. A test-only RPC barrier waits for the sibling's
  accepted RUNNING report before committing the permanent application failure.
  A post-failure snapshot verifies 25 queued children are cancelled, only two
  attempts exist, and sibling capacity remains active until terminal acknowledgement.
- The default policy preserves the physically running sibling and its accepted
  exact metrics, ending with one failure, one success, and 25 cancellations.
  Running-sibling cancellation ends with one failure and 26 cancellations, with
  a confirmed `USER_CANCELLED` completion. Both release reservations and remove
  their real containers before fixture cleanup can hide a leak.
- The server commits the failure then drops its first reply. The worker replays
  the same sealed request and receives accepted FAILED again; each affected
  sibling retains one correctly linked fail-fast event. Failed/cancelled source
  metrics are absent from canonical JSON/CSV results despite their presence in
  the failed attempt's diagnostic completion evidence.
- Focused race-enabled real-stack tests passed for both policies. Review found
  and corrected a test observation race: replay progress is now published after
  evidence comparison under the same mutex. This gate uses local native workers
  and one Docker daemon; independent Linux hosts and sweep worker-loss recovery
  remain required.
- The final focused cases, `make test lint smoke`, and the complete combined
  PostgreSQL/Docker/object-store suite passed. Final separate model review found
  no remaining blockers; README and operator/sweep guides reflect this evidence.

### D19a: Recover a real 27-child sweep after killing a running worker

- Added a real CLI/worker/Docker/PostgreSQL/S3 scenario using the production
  two-second lease detector. It kills the daemon owning a designated RUNNING
  child and observes that child's container still running afterward. Lease
  timestamps are never advanced or rewritten by the fixture.
- All 27 children succeed with 28 historical attempts: one LOST and 27 accepted
  successful completions. The original lease expiry remains unchanged; loss is
  recorded after that expiry. The replacement has a higher generation on another
  worker, while the lost reservation stays quarantined. Retryable loss triggers
  no fail-fast events even with both failure flags enabled.
- Submission replay preserves ordered membership during recovery. The sweep cap
  is observed at two attempts; exports retain accepted numeric metrics and a CLI
  download verifies the replacement's exact metric-source bytes. The lost
  container remains fixture-owned cleanup, not evidence of worker reconciliation.
- The initial focused run passed and recorded loss 1.556337 seconds after the
  issued lease expired. Review requested a wider kill window; the designated
  child now sleeps ten seconds, while other children remain short. Fixture process
  stops are idempotent so test-triggered termination and cleanup share one wait.
  These remain native workers sharing Docker Desktop with soft scratch and a
  fixture image resolver; independent Linux hosts, delayed real old completion,
  and the broader fault/benchmark gates remain open. The sweep retry operation
  creating new jobs linked to failed originals is also still required by §5.
- The revised focused race-enabled run passed in 101.70 seconds, recording loss
  1.576592 seconds after natural expiry. `make test lint smoke`, final lint, and
  the complete combined PostgreSQL/Docker/object-store suite passed (server
  package: 416.750 seconds). Final separate model review found no blockers.

### D19b: Reject a real delayed completion after replacement succeeds

- Added a three-child real-stack scenario that delays the first child's actual
  successful worker completion before server acceptance. Both declared outputs
  already have verified immutable versions owned by that attempt. The worker is
  killed in FINALIZING after its container has stopped, with its natural lease
  still issued. The production detector expires it and another worker accepts
  the next generation. This complements D19a's kill during RUNNING.
- The unchanged old request is replayed through the real worker listener using
  the killed worker's enrolled TLS leaf and original session/generation. The
  response is `ALREADY_TERMINAL/LOST` with no accepted manifest. The replacement's
  canonical manifest is byte-identical before and after replay, only three
  completions exist across four attempts, and the old attempt has no completion.
- Each real container writes its unique attempt ID to a required result file.
  CLI download returns the replacement's bytes and checksum, distinct from the
  old artifact, while the old exact object version still verifies as diagnostic
  evidence. Sweep export retains the replacement's accepted ID and exact metrics.
  Fixture daemon handles expose their existing listener/TLS identity solely for
  authenticated replay; production code and wire contracts are unchanged.
- The focused race-enabled PostgreSQL/Docker/object-store test passed in 32.83
  seconds. Separate model review found no blockers. The scenario uses native
  workers sharing Docker Desktop with soft scratch and a fixture image resolver;
  it does not prove independent Linux hosts, killed-worker reconciliation,
  the remaining fault matrix, or release benchmarks.
- `make test lint smoke` and the complete combined PostgreSQL/Docker/object-store
  suite passed (server package: 447.543 seconds). Final documentation review and
  `git diff --check` found no blockers.

### D17q: Preserve project-scoped immutable retry lineage

- User selected retry of failed/cancelled children only, retaining successful
  original jobs. Added migration 0016 as the prerequisite for fresh linked jobs
  and a new linked sweep; the executable retry operation/API/CLI remain pending.
- The initial real PostgreSQL regression reproduced a cross-project parent link
  being accepted. The migration adds a composite project/job foreign key and
  immutable job-parent trigger, plus same-project sweep parents protected by
  existing sweep immutability. Both tables reject self-parent links.
- Focused race-enabled tests pass for valid chains, ownership/self-parent checks,
  unchanged links, and rollback/reapply with a real FINALIZING attempt. Its
  authority, reservation, lease/phase deadlines, and existing job parent survive.
  Invalid legacy links reject the upgrade atomically without losing data or
  leaving partial DDL/history. Explicit development rollback discards new sweep
  parent links and restores the previous job-parent contract.
- Historical populated upgrade fixtures now roll migration 0016 back before
  removing its dependencies; the expected embedded migration count is 16.
- Focused lineage tests, fresh/full-rollback/reapply schema tests, the complete
  PostgreSQL suite (server package: 92.536 seconds), and `make test lint smoke`
  passed. Separate model review found no blockers. This slice does not add a
  retry execution path or claim new object-store/independent-host evidence.

### D17r: Atomically retry failed/cancelled sweep children

- Added `store.RetrySweep` after the initial test failed to compile because the
  operation was missing. It requires a terminal source with failed/cancelled
  children, creates fresh linked jobs, and leaves successful jobs and all source
  history untouched. Frozen specs, resources, priority, dataset IDs/mounts, and
  sweep concurrency/failure policies carry forward without name resolution.
- Partial retries may select nonrectangular combinations. The stored spec adds
  a server-owned immediate-parent selector included in its hash. Ordered response
  mappings expose the new job IDs, dense indices, and original job IDs; retry
  chains preserve immediate provenance and start with fresh attempt numbering.
- Race-enabled PostgreSQL tests verify eight concurrent same-key requests create
  one retry, stable replay after project policy changes, ownership/state/quota
  rejection, nondefault policy/priority copying, and all 1,000 selected children
  with their input bindings/events. Injected failures at four write stages leave
  every table unchanged and permit the same key to be reused successfully.
- The authenticated retry endpoint, CLI command, and real worker execution of a
  retry sweep remain separate gates. These tests exercise actual PostgreSQL
  transactions with frozen input fixtures, not live object-store transfers or
  independent Linux hosts.
- Focused race-enabled retry tests passed (7.701 seconds), followed by
  `make test lint smoke` and the complete PostgreSQL suite (store: 42.388 seconds;
  server: 90.380 seconds). Separate model review and `git diff --check` found no
  blockers. This slice adds no new object-store or independent-host evidence.

### D17s: Expose authenticated sweep retry over HTTP

- Added `POST /v1/sweeps/{id}/retry` after a real PostgreSQL API regression
  returned 404 for the missing endpoint. It requires submit authorization,
  a canonical non-nil source UUID, and a visible ASCII recovery key. Bodies and
  query parameters are rejected so ignored options cannot alias the durable
  source-only request identity. Body rejection reads at most one byte.
- New/replayed requests return 201/200 with Location and the same typed ordered
  parent/new-job mapping as the store operation. Terminal-source conflicts get
  a contextual 409 error. Existing API authentication, rate/concurrency limits,
  response headers, and bounded contexts apply before every operation/replay.
- Focused race-enabled PostgreSQL HTTP tests passed (1.578 seconds), covering
  eight concurrent same-key calls, source-specific namespaces/chained retries,
  malformed input/no row leaks, quota-change replay versus fresh rejection,
  read-only/foreign/revoked tokens, and disabled-project replay rejection.
  A failing resolver proves neither fresh retries nor replay depend on registry
  availability. Client/CLI and live worker retry execution remain pending.
- `make test lint smoke` and the complete PostgreSQL integration suite passed
  (API: 4.668 seconds; server: 90.063 seconds). Separate model review and
  `git diff --check` found no blockers. No new live worker/storage execution or
  independent-host evidence is claimed by this HTTP slice.

### D17t: Add validated client and CLI sweep retry

- Added `Client.RetrySweep` after a compile-failing regression for the missing
  client contract. It sends the source-specific empty-body request, validates
  identity/hash/time/count/concurrency bounds, requires every dense index, and
  rejects repeated or aliased new/parent IDs before exposing a result. Its tests
  cover fresh/replay responses, the 1,000-child boundary, malformed mappings,
  pre-network input rejection, and structured API errors without implicit retry.
- Added `dispatch sweep retry ID [--idempotency-key KEY] [--json]` after CLI
  regressions rejected the command. The CLI generates a key if omitted and
  records it before sending. Tests cover uncertain reply recovery, text/JSON
  output, unsupported options, and refusal to submit if the key cannot be saved.
- Focused race-enabled client/CLI tests passed (1.371/1.554 seconds). The actual
  HTTP/PostgreSQL test now executes fresh and repeated CLI requests, checks an
  unchanged mapping, and reads ordinary progress for the new sweep (1.683 seconds).
  This verifies admission/replay, not live Docker execution of the new children.
- Updated the operator/API/sweep guides, command help, and README. Live worker
  retry execution and independent Linux-host gates remain pending.
- `make test lint smoke` and the complete PostgreSQL suite passed (API: 3.767
  seconds; server: 89.395 seconds). Separate model review corrected wording to
  distinguish terminal job state from physical stop/quarantined cleanup; no
  code blockers remained. `git diff --check` and built CLI help inspection passed.

### D17u: Execute failed/cancelled-only sweep retry with real workers

- Added a real three-child mixed-outcome fixture through CLI admission, native
  mTLS workers, Docker, PostgreSQL, and versioned SeaweedFS. Killed the first
  child's agent while its container was RUNNING; the production reaper waits
  for its unmodified lease to expire. Its one-attempt policy permanently fails
  that job and fail-fast cancels the unstarted third child.
- The second child's real successful two-output completion is captured and held
  in FINALIZING until failure/cancellation are observed, then accepted. Explicit
  capture/state checks prove this barrier was exercised instead of depending on
  worker startup timing. The source ends with one failed, one cancelled, and one
  successful job. The old reservation stays quarantined.
- CLI retry and same-key replay create two ordered linked jobs with copied specs
  and exact dataset IDs. Both execute across the remaining two worker identities
  with fresh generation/attempt numbering, accept results, and release their
  reservations. Export preserves selected parameters and exact integer metrics;
  CLI downloads prove frozen input bytes and fresh job/attempt identities. The
  input directory is changed after upload to distinguish frozen storage data.
- Full source sweep/job/attempt/event/completion snapshots and export remain
  byte-identical after retry execution. No successful source job is repeated or
  replaced, and the lost worker never executes a new retry assignment.
- The initial runtime run passed behavior assertions but failed TempDir cleanup
  because verified dataset directories are sealed read-only. Reused the existing
  dataset-test cleanup pattern inside the shared sweep fixture: stop each worker,
  then reopen only its isolated cache directories before temporary removal.
  Separate model review also strengthened the captured-completion assertion.
  The corrected focused race-enabled test passed (43.64 seconds; package 45.120).
- This gate uses one Docker Desktop daemon, soft scratch, and a cached digest
  resolver. Independent Linux hosts, reconciliation of the killed worker, strict
  scratch, external image resolution, and later release gates remain open.
- `make test lint smoke` and the full combined PostgreSQL/Docker/S3-compatible
  storage suite passed (server package: 493.623 seconds). Final read-only model
  review and `git diff --check` found no remaining blockers.

### D18a: Rotate admission among eligible projects durably

- Reproduced cross-project starvation with a failing real PostgreSQL regression:
  the existing global priority/FIFO order gave both available grants to one
  project's older high-priority queue. Selection now chooses the next eligible
  project after a durable UUID cursor, wrapping at the end, then applies priority,
  creation time, and job UUID within that project. Blocked jobs still allow backfill.
- Added migration 0017's singleton scheduler row. The existing cluster transition
  lock serializes rotation across connections; cursor advancement commits with
  assignment ownership, reservations, events, and response identity. Replays,
  no-work decisions, and failed transactions never advance it. Missing singleton
  state fails closed rather than silently weakening the scheduling policy.
- Race-enabled PostgreSQL tests cover priority/FIFO, wraparound, a distinct pool
  reconnect, concurrent worker requests, replay/no-work cursor stability, and
  disabled/unauthorized/placement/resource/quota/backoff skips. An injected response
  write failure after cursor advancement leaves the original cursor/time intact,
  no partial assignment, and a reusable request identity.
- Migration tests cover the singleton, project foreign key, finite timestamps,
  deleting an empty referenced project, and populated downgrade/reapply with
  unchanged FINALIZING ownership/deadlines. Updated historical downgrade fixtures
  and the migration-count assertion. Focused tests passed (3.818 seconds), and
  fresh schema/constraints/full rollback/reapply passed. Read-only separate-model
  review found no blocking issues.
- This is approximate admission fairness, not equal CPU time or preemption.
  Priority aging, per-job blocker history, scheduling measurements, and independent
  Linux-host execution remain pending.

- `make test lint smoke` and the full combined PostgreSQL/Docker/S3-compatible
  storage suite passed (store: 45.244 seconds; server: 494.871 seconds). Final
  documentation review and `git diff --check` found no remaining blockers.

### D18b: Admit bounded public job priorities

- Found a prerequisite to useful priority aging: only the database exposed
  priority; public job documents could not set it. Go and Rust regressions first
  rejected valid priority-bearing documents. Added optional `spec.priority`, an
  integer from 0–3 with default 0. Nonzero priority is part of canonical identity;
  omission/explicit zero preserve existing default documents and hashes.
- Real PostgreSQL regressions then exposed admission dropping the decoded value.
  Job and sweep insertion now populate the scheduler column. Children inherit the
  template value, and linked failed/cancelled-only retries retain frozen priority.
  Updated fairness/retry tests to use public submission fields rather than direct
  SQL priority edits. Store/scheduling focused checks passed (3.408 seconds).
- CLI/HTTP tests cover all four levels, exact replay, changed-priority conflicts,
  explicit-default normalization, invalid types/ranges, and no leaked rows/keys.
  The 27-child HTTP sweep check verifies every child's scheduler and frozen spec
  priority. Initial focused API checks passed (1.998 seconds); later additions are
  included in the full verification gate.
- Updated real worker job and failed/cancelled retry fixtures to use priority 3,
  checking stored/frozen values. Their full runtime gate passed on the final rerun.
  Separate-model code review found no blockers. Documented coordinated binary
  upgrades: older strict workers reject the new nonzero field; default documents
  remain compatible. No rolling-upgrade support is claimed.
- Priority remains subordinate to project rotation and all eligibility checks.
  Aging, blocker history, and independent-host execution remain pending.
- `make test lint smoke` passed. The initial combined run passed the PostgreSQL
  packages but failed two unchanged default-priority worker-loss gates: a retry
  also lost its lease, and the recovery sweep recorded a second lost attempt
  (server package: 499.301 seconds). macOS power logs show repeated sleep/dark-wake
  intervals during this run, consistent with the extra losses; cleaned-up fixtures
  prevent retrospective correlation of every loss with its exact lease deadline.
  Started focused reruns with temporary idle-sleep inhibition and unchanged lease
  limits/assertions. Documented awake-host verification separately from deployment.
- Both failed scenarios passed on focused rerun (156.850 seconds): natural retry
  completed once, and the sweep had exactly 28 attempts/one loss/27 accepted results.
  Its intended loss was detected 1.521 seconds after expiry. The earlier extra
  sweep loss was logged at 11:49:40, after power logs show sleep from 11:47:10
  through 11:49:31. This supports host suspension as the explanation without
  replacing the original lease assertions. Full rerun retains verbose evidence.
- The complete combined PostgreSQL/Docker/S3-compatible rerun passed with temporary
  idle-sleep inhibition (store: 42.401 seconds; server: 495.624 seconds), including
  the real priority-bearing job and linked sweep retries. Verbose evidence is kept
  locally under ignored `.local/verification/priority-full.log`. Separate-model
  review and `git diff --check` found no blockers. The next slice is priority aging.

### D18c: Promote jobs by eligible queue age

- PostgreSQL ordering regressions first failed at each promotion level, confirming
  older low-priority work could not advance. Added a bounded effective priority:
  one level per 10 eligible minutes, capped at 3. Ten minutes is an initial policy
  choice, not a benchmark-derived optimum. One materialized database wall-time
  sample governs candidate eligibility and promotion; locked final checks retain
  their fresh time sample.
- Age starts at persisted `next_eligible_at`, so execution/backoff do not count,
  and automatic retries reset promotion age while retaining creation-time FIFO
  seniority. Linked retry jobs start fresh. Base priority and frozen spec/hash are
  unchanged. Aging cannot override resource fit, access, quotas, sweep caps, or the
  durable project rotation. No preemption or start deadline is claimed.
- Real PostgreSQL checks cover microsecond boundaries at 10/20/30 minutes for all
  four base levels, negative elapsed time, long waits, and extreme finite timestamps.
  Promotion is clamped before integer conversion. Fixed timestamp fixtures avoid
  waiting 30 minutes or introducing a production test clock. Initial promotion and
  boundary checks passed (2.622 seconds).
- Added actual completion/reaper retry transitions to check eligibility reset,
  original identity/FIFO preservation, and aged assignment replay. Extended the
  project fairness fixture with old high-priority work. Focused PostgreSQL/race
  checks passed (4.569 seconds). Separate-model review found no blockers.
- `make test lint smoke` and the complete combined PostgreSQL/Docker/S3-compatible
  runtime gate passed (store: 45.009 seconds; server: 497.985 seconds), including
  the local real worker-loss/retry and 27-child sweep scenarios. Temporary idle-sleep
  inhibition remained active for the combined command; verbose local evidence is
  under ignored `.local/verification/aging-full.log`. Separate-model review and
  `git diff --check` found no blockers. Per-job blocker history and independent
  Linux-host execution remain pending.

### D18d: Bound durable queue-blocker history

- Added migration 0018 and internal observation storage as the first step toward
  spec §9.2/15 visible blockers. A fixed-slot ring enforces at most 16 rows per job;
  increasing sequence IDs order history despite clock corrections. Each sample
  records worker/session/request identity, attempt counter, one of six bounded
  reason codes, and finite server time. Provenance does not authorize the caller.
- The recorder requires the cluster transition lock and prior caller authorization.
  It uses a vacant slot or replaces the oldest retained sequence, not a global ID
  modulo the bound. Only queued, uncancelled jobs gain new samples. Retained
  request replay leaves history unchanged; changing its reason conflicts. Eviction
  ends recorder-level replay, so scheduler integration must check durable acquisition
  replay before recording. No frozen job, lifecycle, reservation, or cursor writes.
- Real PostgreSQL regressions first failed for the missing table and missing store
  operations. Constraints, interleaved-job eviction, clock correction, 24 concurrent
  duplicate/fresh requests, rollback restoration, invalid context/terminal rejection,
  and project-scoped empty/absent/history reads passed. Migration checks preserve
  active job/attempt/reservation bytes, upload authority/deadlines, and project cursor;
  development rollback discards diagnostics only. Updated historical rollback chains
  and the migration-count fixture in this same slice.
- `make test lint smoke`, complete fresh-schema/rollback/reapply, and all affected
  PostgreSQL integration packages passed (store: 47.372 seconds; admission: 1.565;
  API: 3.830; worker API: 22.093). Separate-model review and `git diff --check` found
  no blockers. Logs are local under ignored `.local/verification/blocker-foundation-*`.
  Scheduler/runtime behavior is unchanged; no new live-worker execution is claimed.
- [The remaining diagnostics slices](../guides/queue-diagnostics.md) connect fresh acquisition
  sampling (including backfill) and project-scoped public job status. This foundation
  alone does not satisfy visible blockers or the independent Linux-host D18 gate.

### D18e: Record scheduler blocker observations

- Fresh initially ready acquisitions now sample up to 16 blocked authorized jobs,
  including work bypassed by backfill. Disabled projects and retry backoff enter
  diagnostics only; winner ordering, project rotation, and no-work decisions remain.
  One captured database time governs reasons and timestamps. A global per-job
  30-second cooldown applies before the bound, favoring unsampled/oldest checks.
- Lock the full selected/sampled union in UUID order before worker/accounting rows
  to preserve ordering with renewal batches. Recording and acquisition response
  commit together. Durable replay precedes sampling, including after history eviction;
  final fresh readiness/time checks and lease issuance follow diagnostic writes.
- Focused PostgreSQL/race checks passed for backfill/frozen identity, fairness/aging,
  all six reason codes, unauthorized/unready/cancelled exclusion, sampling bounds,
  cooldown/coverage, replay after eviction, rollback, and competing sorted job locks.
  The lock test proves ordering against a competing transaction; it does not run a
  real renewal batch. Retention/write bounds do not establish bounded scan latency.
- `make test lint smoke` passed with authorized local-listener access after the
  sandbox denied a dataset test fixture's loopback bind. Separate-model review
  found no blockers. The first runtime run passed store tests (44.330 seconds),
  but a Docker Desktop port-publication race supplied an empty storage endpoint.
  Stopped that invalid run and verified cleanup; preserved its logs. Fixed the
  wrapper separately in `59ccab5`, with delayed/absent publication and cleanup checks.
- The complete corrected PostgreSQL/Docker/S3-compatible run passed: store 45.403
  seconds, admission 1.384, API 3.962, worker API 19.722, and server 495.422.
  This includes the local 27-child sweep, fail-fast, natural worker-loss recovery,
  linked failed/cancelled retries, and delayed-result rejection. Temporary idle-sleep
  inhibition remained active. Local logs are under ignored `.local/verification/`
  as `blocker-scheduler-native-authorized.log` and `blocker-scheduler-full-retry.log`.
  Review and diff checks found no blockers. Public job/CLI diagnostics and independent
  Linux-host execution remain pending; the whole v0.1 goal is not complete.

### D18f: Expose historical blockers in job status

- Job GET now returns optional additive `queueDiagnostics`: database read time,
  current attempt counter, and newest 0–16 retained observations. One SQL statement
  reads lifecycle, accepted result, counter, and history under the same snapshot.
  Project ownership scopes the whole lookup. No locks, history writes, or lifecycle
  transitions are added. Submission/replay and cancellation response shapes stay
  unchanged; terminal job inspection retains historical observations.
- The client accepts absent diagnostics for older servers, but rejects explicit
  null, missing/unknown/duplicate object fields, invalid canonical IDs/times/reasons,
  negative/overflow/future-attempt counters, invalid sequence order, duplicate
  observation identities, and oversized histories. Strictness stays inside the new
  objects. Clock rollback and older-attempt context remain visible.
- Normal CLI inspection labels checks historical and prints server timestamps,
  worker IDs, reasons, and observation counters. JSON retains all provenance.
  Empty history reports no recorded observations without claiming availability.
  Output failures propagate. Public contract and interpretation are documented in
  contracts.md and queue-diagnostics.md; README/acquisition docs are aligned.
- Client/store regressions first failed for dropped/missing diagnostics and accepted
  malformed responses. CLI integration first failed because text output omitted
  context. Focused checks now pass (store: 1.518 seconds; initial client: 1.646;
  API/real CLI: 4.480). Additional boundary/output tests and separate-model review
  found no blockers. Final boundary/output checks passed (client: 1.392; CLI: 1.591).
- `make test lint smoke` and all affected PostgreSQL/race packages passed: store
  54.815 seconds, admission 1.624, API 3.935, worker API 18.427. Evidence is local
  under ignored `.local/verification/blocker-status-native.log` and
  `blocker-status-postgres.log`. Review and diff checks found no blockers. No
  scheduler, migration, or worker protocol/runtime logic changed in this slice.
  Independent Linux-host execution and broader v0.1 release gates remain; the next
  missing public workflow is filtered, paginated job listing (spec §4/15).

### D05h: Add filtered job-listing storage

- Added read-only project-scoped summary listing with an optional job state and
  exact AND matching of metadata labels. Creation-time/UUID keyset ordering handles
  timestamp ties, new submissions, and deleted anchors. Each page reads a live
  statement snapshot; mutable state filters do not provide a frozen scan.
- Requests specify 1–100 rows; pages stop before an 8 MiB encoded response
  budget, with 1024 bytes reserved for the future public envelope/cursor. Empty
  results return an empty array. Standard JSON byte counting includes escaping;
  the admitted metadata bounds ensure one summary fits. Review caught and
  corrected the initial 3 MiB design, which could strand valid escaped labels.
- Migration 0019 adds the ordered project index without changing job identity,
  authority, reservations, scheduler state, or queue diagnostics. Rollback chains
  and the migration-count assertion include it. Its transactional index build can
  block writes; filtered scan latency has not been benchmarked.
- Initial focused compilation failed because the listing interface was absent.
  Focused PostgreSQL/race listing and populated migration checks passed (5.067
  seconds). Fresh migrations, full rollback, and reapply passed. Separate-model
  review found no remaining blockers. Details and bounds are in job-listing.md.
- `make test lint smoke` and all affected PostgreSQL/race packages passed: store
  52.828 seconds, admission 1.956, API 4.282, worker API 13.322. Verification logs
  are local under ignored `.local/verification/job-listing-{focused,native,schema,postgres}.log`.
  No scheduler or worker runtime behavior changed; no new live-worker run is claimed.
- HTTP/client/CLI listing remains the next slice. The current generic client
  response allowance is 4 MiB and must gain an explicit listing-specific allowance.
  This foundation does not satisfy the public-list workflow or complete v0.1.

### D05i: Expose filtered listing through HTTP and CLI

- Added authenticated `GET /v1/jobs`, client listing, and `dispatch jobs list`
  with project/state filters, repeated exact-match labels, page limits, opaque
  cursors, and JSON/human output. Project defaults to the token's project; another
  project is forbidden. Every SQL read independently uses authenticated ownership.
- Canonical versioned cursors bind project UUID, state/label hash, and the last
  creation-time/UUID tuple. Label order and page size can change without altering
  filter identity. Unknown/duplicate/null/missing cursor fields are rejected by
  canonical re-encoding. Positions remain unsigned and confer no authority.
- Encoded raw queries are capped at 12 KiB before parsing, within the executable
  listener's existing 16 KiB header allowance. The API checks the complete 8 MiB
  response envelope before writing headers. Only listing increases the client
  response allowance; other requests keep their existing 4 MiB cap.
- Strict client validation checks complete objects, nested labels, IDs, project
  scope, requested filters, submitted priority, UTC times, descending tuple order,
  and unchanged continuation cursors. Human output quotes names and includes job IDs; both output
  modes propagate write failures. Each page remains a live statement snapshot.
- Initial integration checks failed for the absent HTTP route and CLI command;
  client tests first failed to compile for the absent interface. Focused HTTP
  checks passed (1.661 seconds), client checks passed (1.448), and full real
  CLI/client/HTTP/PostgreSQL listing passed (5.436), including a response above
  4 MiB. Additional client/CLI/cursor checks passed. All PostgreSQL HTTP integration
  tests passed (7.270), including exact/over-budget queries through a net/http
  listener configured with the executable's 16 KiB header limit.
- `make test lint smoke` passed. A final adversarial timestamp test then reproduced
  acceptance of a value that normalized outside the supported UTC year range;
  validation now checks UTC before returning a summary. Final Go race tests,
  lint, and smoke checks passed after the correction. Review found no blockers.
  Local logs are under ignored `.local/verification/` as
  `job-listing-public-{red,native,postgres}.log`, `job-listing-public.log`,
  `job-listing-http.log`, and `job-listing-final-{go,lint-smoke}.log`.
- No scheduler, migration, or worker runtime behavior changed. Existing schema and
  runtime gates are not rerun or claimed as new evidence. Documentation describes
  the URL budget, mutable-filter semantics, and one-page command contract. The
  full v0.1 release audit remains open.

### D05j: Wait for terminal job outcomes from the CLI

- Added `dispatch wait JOB_UUID` with optional timeout, bounded polling interval,
  and one final JSON or human-readable result. Success returns 0; failed/cancelled
  jobs return 1; timeout, interruption, invalid responses, and client/output errors
  return 2. Ordinary timeout and parent interruption do not mutate the job.
- Explicit `--cancel-on-timeout` requires a positive wait timeout and sends one
  bounded request under the live parent context. Lost responses report uncertain
  cancellation; terminal races report the returned state without claiming cleanup.
  Authentication and authorization use the existing job APIs.
- Tests first failed for the missing command. Final focused CLI checks passed
  (4.745 seconds). Real CLI/HTTP/PostgreSQL checks passed (2.366), including an
  unchanged job/event snapshot after ordinary timeout and forbidden cancellation.
  Separate review found no blockers.
- `make test lint smoke` passed, as did all HTTP PostgreSQL/race integration tests
  (7.938 seconds). Local evidence is under ignored `.local/verification/` in
  `wait-{red,focused-final,postgres-focused,native,postgres}.log`. Operator usage
  and the complete wait contract are documented in running.md and wait.md.
- No server, schema, scheduler, or worker runtime logic changed. Independent
  Linux-host execution and the remaining v0.1 release gates remain open.

### D05k: Expose ordered attempt history in the CLI

- Added `dispatch attempts list JOB_UUID [--json]` using the existing read-only
  project-scoped history API. Both formats preserve job identity; human rows show
  attempt identity/number, state, worker, reason, exit code, cleanup status, and UTC
  timestamps. Missing optional values remain explicit; reasons escape terminal
  controls. JSON matches the existing API envelope and includes empty arrays.
- Invalid arguments fail before credential lookup. API/transport/validation and
  output failures return 2 without rendering a history for failed reads. Successful
  inspection returns 0 regardless of attempt outcome or pending cleanup.
- Tests first failed for the absent command. Focused CLI race checks passed
  (4.245 seconds). Real CLI/HTTP/PostgreSQL checks passed (1.525), exercising
  acquisition, lease-loss reaping, replacement acquisition, unchanged attempts
  after reads, and denied foreign-project/invalid-token requests. The fixture
  advances lease/retry eligibility only in its disposable database.
- `make test lint smoke` passed, including additional CLI error-response tests.
  All HTTP PostgreSQL/race integration tests passed (8.238 seconds). Read-only
  review and diff checks found no blockers. Local evidence is under ignored
  `.local/verification/attempts-cli-{red,focused,postgres-focused,native,postgres}.log`.
  Usage and evidence boundaries are documented in attempt-history.md and running.md.
- No server, client, schema, scheduler, or worker runtime logic changed. The
  remaining public interfaces and v0.1 release audit remain open.

### D05l: Expose bounded resumable job events

- Added authenticated `GET /v1/jobs/{id}/events` with sequence ordering, default
  50/maximum 100 rows, and a 1 MiB encoded envelope budget. A read-only repeatable
  snapshot scopes both job existence and event rows to the authenticated project.
  Existing `(job_id,sequence)` ordering supports continuation without a migration.
- Canonical versioned cursors bind project, job, and sequence; query strings are
  bounded to 2 KiB and cursors to 256 bytes. Cursors carry no authority, remain
  usable after anchor deletion, and retain their position on empty/end pages so
  clients can poll newly committed events. Page size can change between reads.
- Encoded-byte accounting includes JSON escaping and reserves envelope space.
  A lookahead row is never skipped, and the complete response is checked before
  headers. Invalid queries return 400; invalid/unknown/foreign jobs return 404.
  Raw payload JSON preserves event-specific metadata without floating conversion.
- The initial HTTP/PostgreSQL test failed for the missing route. Focused checks
  passed (1.694 seconds), then escaped-payload traversal and query-boundary checks
  passed (1.904). Unit tests cover canonical shape, scope, integer overflow, query
  bounds, and pre-database input rejection. Final focused HTTP/PostgreSQL checks
  passed (2.103), including real assignment/loss/replacement attempt identities.
- `make test lint smoke` passed. All HTTP PostgreSQL/race integration tests passed
  (8.789 seconds). Review and diff checks found no blockers. Logs are local under
  ignored `.local/verification/events-{red,focused,bounds,native,postgres,final-focused}.log`.
  The public contract, retention limits, and polling behavior are in job-events.md.
- No event writers, lifecycle transitions, schema, or worker runtime changed.
  Optional SSE is not implemented; worker administration and the full v0.1 release
  audit remain open.

### D06j: Expose audited operator drain through HTTP and CLI

- Added operator-only `POST /v1/workers/{id}/drain` and `dispatch workers drain`
  with JSON/human acknowledgements. The worker must be authorized for the token's
  project; drain affects the entire shared host. Empty bodies and no queries are
  required. Read/submit tokens receive 403, unauthorized workers 404, and malformed
  options 400. Client acknowledgements validate identity, state, and explicit intent.
- Drain serializes with acquisition, revalidates token/project authorization under
  locks, and atomically writes both host and project/operator audits. Concurrent
  repeats add one audit pair. READY becomes DRAINING; unhealthy states persist.
  Existing attempts, reservations, and lease authority remain unchanged. Lost
  replies are unconfirmed; repeating the fixed operation is safe.
- Initial store/client tests failed for absent interfaces, then focused checks
  passed. Store PostgreSQL/race checks cover concurrent idempotency, preservation
  of assignment replay/renewal, heartbeat drain without stop, revoked tokens,
  shared-host scope, and rollback if either audit fails (final: 1.794 seconds).
  Real CLI/HTTP/PostgreSQL checks passed (1.481); focused client/CLI checks passed
  (1.431/1.244), including malformed responses, write failures, and lost replies.
- `make test lint smoke` passed. All affected PostgreSQL/race packages passed:
  store 50.631 seconds, API 9.708, worker API 15.963. Initial execution baseline
  and live-drain Docker gates passed with versioned object storage (26.84/30.71).
  Review identified a timing assumption in the drain test; a bounded release
  barrier now requires the agent's drain event and current RUNNING authority.
  The final barrier gate passed (15.84), preserving verified output/download,
  container/workspace cleanup, and continued heartbeat with a second job queued.
- Review and diff checks found no remaining blockers. Evidence is local under
  ignored `.local/verification/worker-drain-{store-final,http-focused,cli-focused,native,postgres,live,live-final}.log`;
  initial absent-interface checks use `worker-drain-{red,http-red,client-red,cli-red}.log`.
  Host-wide maintenance and evidence boundaries are documented in
  worker-administration.md and running.md. No schema or Rust runtime code changed.
  Fleet listing and the full v0.1 release audit remain open.

### D06k: Add bounded read-only fleet snapshots

- Added the internal project-scoped `ListWorkers` query, ordered by worker UUID.
  A read-only repeatable snapshot returns observed health, drain, heartbeat time,
  labels, advertised capacity, global active/quarantined reservations, and clamped
  free headroom. It takes no scheduler locks and writes no lifecycle state.
- Pages accept 1–100 workers and bound escaped JSON to 1 MiB with 1 KiB reserved
  for a future public envelope. Continuation uses the last returned UUID, so
  membership removal cannot strand later hosts. Shared-host reservations include
  other projects without job identities, credentials, or session details.
- Initial checks failed for the missing query. Focused PostgreSQL/race checks
  passed (2.027 seconds), covering assignment, quarantine/release accounting,
  reduced claims, shared hosts, large escaped labels, and complete traversal after
  membership removal. Fixture SQL advances time and marks release for accounting;
  it does not prove runtime cleanup. Full store regressions passed (50.089 seconds)
  and native test/lint/smoke gates passed. Review found no blockers.
- Evidence: ignored `.local/verification/worker-listing-{red,store,store-bounds,postgres,native-final}.log`.
  HTTP and CLI exposure is the next dependent slice; the release audit remains open.

### D06l: Expose bounded authorized fleet listing through HTTP and CLI

- Added read-authorized `GET /v1/workers` and `dispatch workers list`, with one-page
  human/JSON output, limits of 1–100, and canonical project-bound continuation.
  Hosts are ordered by UUID ascending. Membership removal at the previous anchor
  does not strand later hosts. Actual escaped responses are bounded to 1 MiB;
  raw queries and cursors are bounded to 2 KiB and 256 bytes respectively.
- Read-only repeatable snapshots expose recorded health, drain, labels, heartbeat
  time, current advertised capacity, and global active/quarantined reservations.
  Available headroom clamps to zero after reduced claims; reserved evidence remains
  intact. Shared-host totals include other projects without disclosing their jobs.
  Listing takes no scheduler locks and writes no lifecycle state. Credentials,
  certificates, and session IDs are excluded. Freshness and headroom limitations
  are documented in worker-listing.md, running.md, and README.
- Store/API/client checks first failed for absent interfaces; the real CLI/HTTP
  check failed on the former drain-only usage. Focused PostgreSQL/race store
  checks passed (2.027 seconds), including assignment, lease expiry/quarantine,
  released reservations, reduced claims, shared scope, large escaped labels, and
  full traversal after membership removal. Fixture SQL advances time and marks
  release for accounting assertions; it does not establish runtime cleanup.
- Real CLI/HTTP/PostgreSQL checks passed (final: 1.520 seconds), including all
  project roles, empty scope, pagination, drain visibility, and private-field
  exclusion. Focused client/CLI checks passed (4.250/4.408 seconds), covering strict
  evidence validation, nullable heartbeat, ordering, missing/duplicate fields,
  response bounds, malformed options, empty pages, and output errors.
- `make test lint smoke` passed, including a final run after review corrections.
  All store and API PostgreSQL/race regressions passed (50.089/9.560 seconds).
  Review found no blockers; empty continuation output was clarified to avoid
  claiming the whole authorized fleet is empty. Diff checks passed. Evidence is
  local under ignored `.local/verification/worker-listing-*.log`.
- No schema, scheduling, or Rust runtime changes. The full v0.1 release audit,
  independent Linux-host evidence, strict scratch quotas, and broader runtime
  fault/security gates remain open.

### D08p: Add bounded pinned-image preparation to the Docker adapter

- Added `DockerRuntime::prepare_image` against Bollard 0.21.1. Only an exact cache
  miss starts a digest pull; successful stream completion requires reinspection.
  Preparation creates no container, has a startup-sized bound, caps progress
  records, and omits daemon/registry diagnostic contents. No job credentials or
  image import URLs are accepted. Shared image cache pruning is not performed.
- Initial tests failed for the absent method. Four isolated Unix-socket fault
  checks passed: cache reuse, exact digest pull/reinspection, non-404 inspection
  failures, stream errors, missing post-pull image, and stalled startup budget.
  The component contract and official sources are in image-preparation.md.
- Additional progress-stream cases passed: continuous records cannot reset the
  startup deadline, and record overflow fails before post-pull inspection.
  `make test lint smoke` passed. Agent integration and a real missing-image
  execution gate are next. Private credentials and broader strict-scratch/runtime
  release gates remain open. Evidence is local in ignored
  `.local/verification/image-pull-{red,focused,bounds,component-native}.log`.
  Review found no code blockers; full digest assertions now cover both pull and
  inspection requests. Final focused checks (five tests, 2.02 seconds) and worker
  clippy passed in `image-pull-component-final.log`.

### D08q: Prepare missing pinned images in the worker agent

- The agent now prepares the admitted digest before staging inputs or creating
  its container. Live authority supervises the operation so renewals preserve
  the original startup deadline, and cancellation/fencing interrupt preparation.
  Observed preparation errors seal replayable `RUNTIME_UNAVAILABLE` evidence only
  when no container or exit observation exists. Cancellation winning delivery
  uses the existing confirmed unlaunched-stop path.
- RED evidence: the new journal test failed for the absent helper; the real
  missing-image workflow timed out before integration. Journal checks then
  passed, covering stable completion identity, incompatible reason rejection,
  and refusal to claim an unlaunched failure after a container is bound.
- Actual worker execution passed with a cached digest (27.64 seconds) and an
  initially absent public BusyBox digest (27.35 seconds), using real PostgreSQL,
  mTLS, Docker, and versioned SeaweedFS. Both verify CLI submission, dataset
  staging, live logs, exact response replay, verified output publication/download,
  and cleanup. The cold fixture performs no manual pull and removes only its
  newly introduced image reference without forced deletion.
- Evidence: ignored `.local/verification/image-agent-{journal-red,cold-red,
  journal-green,live-green}.log`. Review found no correctness/security blockers.
  `make test lint smoke` passed in `image-agent-native.log`, including journal,
  image-pull fault checks, protocol parity, lint, and all three binary smoke checks.
  Private registry credentials, complete phase-timeout failure classification,
  strict scratch, independent Linux hosts, and the wider v0.1 release gates remain
  open.

### D13e: Reap expired phase deadlines without worker-loss retries

- The reaper now selects the earlier lease/phase deadline and rereads both after
  job/attempt locks with fresh database time. Earlier or equal phase expiry maps
  ASSIGNED/STARTING to `STARTUP_TIMEOUT`, RUNNING to `EXECUTION_TIMEOUT`, and
  FINALIZING to `FINALIZATION_TIMEOUT`. These fail without retry; earlier lease
  loss retains the existing `WORKER_LOST` policy. Cancellation takes precedence.
  Session takeover uses the same durable classification.
- Timeout transitions append one `ATTEMPT_TIMED_OUT` event, clear ownership,
  quarantine uncertain reservations, require host reconciliation, and apply the
  existing permanent-failure sweep policy atomically. No worker completion is
  invented. Late success cannot publish a canonical result.
- Migration `0020_active_deadlines` adds a partial expression index for earliest
  active deadlines. Populated rollback/reapply preserves job/attempt/reservation
  bytes. Existing upgrade fixtures now also remove migration0020; the first full
  store run exposed their missing rollback step rather than a lifecycle failure.
- RED tests reproduced ignored phase-only expiry and incorrect retryable worker
  loss when the phase expired first. Focused PostgreSQL tests pass all four phases,
  earliest/equal deadline ordering, cancellation, replay, late-success rejection,
  session takeover, event-failure rollback, and a phase advancement committed
  while the reaper waits on the job lock. Affected store/API/RPC/server checks and
  fresh-schema/full-rollback/reapply passed. `make test lint smoke` passed.
  Review found no correctness/security blockers. Evidence is ignored under
  `.local/verification/phase-timeout-*.log`.
- After fixture repair, the full PostgreSQL store/API suites passed with race
  detection (52.565/10.211 seconds) in `phase-timeout-full-store-final.log`.
- Contract and evidence boundaries are in `phase-timeouts.md`. Real-worker timeout
  termination/reconciliation, strict Linux scratch, and the remaining v0.1 release
  gates are not claimed by these durable server tests.

### D13f: Verify actual-worker execution timeout and replacement cleanup

- Extended the existing active-job restart fixture with an execution timeout
  case. A real worker starts a 120-second Docker workload with a five-second
  execution budget and worker-loss retries enabled. The production periodic
  reaper runs against the same real PostgreSQL fixture.
- The gate observes physical stop and the durable `EXECUTION_TIMEOUT` failure,
  quarantined capacity, and cleanup pending before stopping the old agent. An
  explicitly approved replacement session then removes the old container and
  private workspace, becomes ready, clears cleanup pending, and releases capacity.
  Exactly one attempt exists and no completion is accepted.
- Both the new gate (6.53 seconds) and existing running-job crash/restart gate
  (0.94 seconds) passed with race detection, real mTLS, Docker, and PostgreSQL.
  No worker production code changed in this slice. Evidence:
  `.local/verification/agent-execution-timeout.log`. Review found no blockers;
  formatting and whitespace checks passed.
- This covers one local Docker engine and soft scratch. Startup/finalization
  stalls, interrupted termination, independent Linux hosts, strict scratch, and
  the broader v0.1 fault matrix remain open.

### D13g: Verify startup expiry during stalled image preparation

- Added a private Unix-socket proxy that holds image inspection while forwarding
  other requests to real Docker. Its short test-owned path avoids the macOS Unix
  socket path limit; cleanup closes only this fixture and does not alter images.
- The actual worker receives a five-second startup budget with worker-loss retries
  enabled. The gate observes its pending image read, then the nonretryable
  `STARTUP_TIMEOUT` and quarantined capacity. Releasing that read after expiry must
  not create a container; the agent exits autonomously before test-driven stop.
  An approved replacement clears the workspace and reservation before readiness.
- The shared restart fixture retains the running-container observation after
  agent kill, execution-timeout stop checks, one-attempt/no-completion assertions,
  and replacement reconciliation. Evidence is ignored in
  `.local/verification/agent-startup-timeout{,-final}.log`.
- Final startup (6.47 seconds), execution (6.44), and crash/restart (0.75) gates
  passed with race detection, real PostgreSQL, mTLS, and Docker. Integration-tagged
  Go vet, formatting, and whitespace checks passed. Review found no blockers.
- This proves a real-daemon image-inspection stall on local Docker Desktop with
  soft scratch. Registry download, dataset transfer, and filesystem startup stalls,
  finalization faults, strict Linux scratch, and independent hosts remain separate
  release gates.

### D13h: Verify finalization timeout during a stalled output-grant RPC

- Extended the actual-worker restart fixture with a job that writes a required
  output and exits zero. The test observes those bytes, durable FINALIZING and
  exit status, and a stopped real Docker container before timeout recovery.
- A scoped service wrapper withholds the required output's CreateUpload reply
  until RPC cancellation. The five-second finalization budget records permanent
  `FINALIZATION_TIMEOUT` with quarantine despite enabled worker-loss retries.
  The agent exits autonomously; approved replacement reconciliation removes the
  exited container and workspace and releases capacity before readiness.
- The assertions retain one attempt, no accepted completion, no verified artifact,
  and no canonical result. The initial run exposed an assertion SQL mistake:
  artifact ownership joins through artifact_uploads. That query is corrected.
  Evidence is ignored in `.local/verification/agent-finalization-timeout*.log`.
- All four gates passed together with race detection: crash/restart 1.84 seconds,
  execution timeout 6.80, startup timeout 6.80, and finalization timeout 6.80;
  package total 26.672 seconds. Integration-tagged Go vet, formatting, whitespace,
  and review checks passed. No worker production code changed.
- This is an upload-grant stall before storage access, using real PostgreSQL,
  mTLS, worker, and local Docker. Stalled S3 PUTs, uncertain verification replies,
  interrupted termination, strict scratch, and independent-host gates remain open.

### D09h: Verify actual-worker control-channel partition and cleanup

- Added a loopback TCP proxy forwarding opaque TLS between the actual worker and
  real control service. After durable RUNNING, it closes existing connections and
  rejects reconnects, including connections accepted just before the cut. Docker
  stays reachable; neither the agent nor the server reaper is killed, and the
  fixture never edits lease deadlines. An already-forwarded renewal may commit.
- The 120-second workload stops while its server lease is still valid. The real
  periodic reaper subsequently records LOST / WORKER_LOST and quarantines capacity.
  The agent exits autonomously before test-driven stop. Restoring connectivity and
  approving the exact replacement session removes the old container/workspace,
  clears cleanup pending, and releases the reservation before READY. Exactly one
  attempt exists and no completion is accepted.
- The initial targeted gate passed in 32.56 seconds. Final race-enabled verification
  passed all five shared-fixture cases: crash/restart 0.83 seconds, execution timeout
  6.55, startup timeout 6.55, finalization timeout 6.54, and partition 32.55; package
  total 54.481 seconds. The partitioned container stopped 25.056 seconds after the
  cut with 4.864 seconds remaining on the database lease. Integration-tagged Go vet,
  formatting, whitespace, and review checks passed. No production code changed.
- Evidence is ignored under `.local/verification/agent-control-partition*.log`.
  Contract and test boundaries are documented in `worker-leases.md`. This is one
  local Docker Desktop engine with development scratch, not evidence for host
  suspension, runtime failure during termination, asymmetric packet loss, strict
  scratch, or independent Linux-host release gates.

### D19c: Verify real memory exhaustion versus application exit 137

- Added an actual-worker failure fixture using real mTLS, PostgreSQL, Docker, and
  versioned local object storage. It keeps two attempts and infrastructure retries
  enabled so a permanent failure misclassified as infrastructure loss cannot pass.
- A finite AWK array exceeds its 128 MiB cgroup limit. A separate shell exits 137
  without exhausting memory. Before completion cleanup, the fixture independently
  inspects the stopped container's exit status, OOMKilled flag, hard memory limit,
  and memory-plus-swap limit. Both exit 137; only the first reports OOMKilled.
- Dispatch records OOM and APPLICATION_EXIT respectively. Each job has one FAILED
  attempt, one accepted failure completion, no accepted result, released capacity,
  and no surviving container or workspace. The failure jobs retain normal log
  delivery through real object storage; no runtime exit or object is fabricated.
- Both cases passed with race detection: memory exhaustion 3.63 seconds, intentional
  exit 1.34; package total 6.787 seconds. Integration-tagged Go vet, formatting,
  whitespace, and review checks passed. No production code changed. Evidence:
  `.local/verification/agent-oom{,-vet}.log`; contract in `runtime-failures.md`.
- This verifies one local Docker Desktop engine with development scratch. Dedicated
  Linux hosts, unsafe/missing outputs, disk pressure, strict scratch, and the rest
  of the runtime/release matrix remain required.

### D19d: Verify missing and unsafe required outputs from actual jobs

- Extended the verified failure fixture with four real jobs declaring one required
  regular file at `/outputs/result`, bounded to 4096 bytes. Workloads leave it
  missing, write 4097 bytes, create a symlink to `/etc/passwd`, or create a directory.
  Independent Docker inspection requires exit zero and no OOM for every case,
  preventing a command failure from impersonating output validation.
- Each job records permanent OUTPUT_INVALID, one accepted failure completion, one
  attempt, no canonical result, released capacity, and completed container/workspace
  cleanup. The database contains zero OUTPUT upload declarations for each attempt;
  invalid paths and bytes never cross that boundary. Normal logs still use real
  versioned object storage.
- The four new cases first passed in 3.23 seconds. Final shared-fixture regression
  passed all six runtime failure cases with race detection: OOM/exit-137 1.78 seconds
  and invalid outputs 2.86; package total 6.096 seconds. Integration-tagged Go vet,
  formatting, whitespace, and review checks passed. No production code changed.
  Evidence: `.local/verification/agent-invalid-outputs{,-final,-vet}.log`.
- Updated `runtime-failures.md` and the worker guide. This local Docker Desktop
  evidence does not establish nested-path/concurrent filesystem mutation cases,
  dedicated Linux hosts, disk pressure, strict scratch, or the remaining release
  matrix.


### D19e: Report rejected container starts after verified removal

- Reproduced a real agent gap: rejecting Docker POST start with HTTP 503 left a
  journal-bound CREATED container, exited with cleanup uncertainty, and never
  reported runtime failure. The regression failed before the fix. A missing
  executable instead really exited 127; retained it as an APPLICATION_EXIT
  counterexample rather than treating it as a start rejection.
- Current-session cleanup accepts owned CREATED containers only through nonforced
  deletion followed by independent absence inspection. Fault tests cover lost
  deletion replies, surviving containers, and a racing start. Running or relabeled
  containers remain rejected. The three real Docker component tests passed.
- Added a durable failure helper requiring matching identity, bound container,
  STARTING phase, and no exit evidence. It seals RUNTIME_UNAVAILABLE with no exit
  code, incomplete logs, and a stable completion identity/digest. Journal guards
  and exact replay passed (28 tests, one existing ignored test).
- The agent removes the container before sealing/delivering completion and uses
  the existing cancellation supersession if the server returns STOP_REQUESTED.
  The actual-worker gate independently checks container absence before acceptance,
  one completion, no canonical result, released reservations, and local cleanup.
  It allows one attempt; runtime retry execution and completion-loss/cancellation
  races on this branch remain separate unverified gates.
- Final race-enabled regression passed in 87.366 seconds with real PostgreSQL,
  local versioned object storage, mTLS, and Docker: successful publication,
  OOM/exit-137, invalid outputs, rejected start, missing executable, restart,
  startup/execution/finalization deadlines, and control-channel partition.
  `make test lint smoke`, integration-tagged Go vet, formatting, and diff checks
  passed. Production cleanup/replay review found no blockers.
  Evidence: `.local/verification/agent-start-failure-{regression,native,vet}.log`,
  `start-cleanup-{red,green,docker}.log`, and `start-failure-journal-{red,green}.log`.
- Updated README and runtime/worker guides. Evidence still uses one Docker Desktop
  engine and development scratch. Strict Linux quotas, independent hosts, the
  remaining fault matrix, benchmarks, and release requirements remain open.


### D08q: Verify the ext4 project-quota primitive on a dedicated Linux VM

- Added a Linux-only filesystem primitive that sets hard bytes/inodes on a new,
  private, empty ext4 project directory before mount children exist. It rejects
  aliases, prior project ownership, existing project limits/usage, invalid units,
  unsupported filesystems, and inactive enforcement. Limits and inheritance are
  read back. Setup errors retain installed limits and quarantine the caller's ID.
- Docker Desktop kernel 6.10.14-linuxkit rejected the disposable ext4 quota mount
  because CONFIG_QUOTA and CONFIG_QFMT_V2 are absent. Added a foreground QEMU
  fixture using checksum-pinned Debian 13 ARM64, loopback-only SSH, a private
  disposable key, 2 vCPUs, and 1 GiB RAM. Its independent kernel is
  6.12.111+deb13-cloud-arm64 with the required quota support. Fixture state uses
  about 413 MiB under ignored `.local/quota-vm/`; virtual disk ceiling is 4 GiB.
- The new test first failed to compile because the primitive was missing. The
  actual VM gate then verified EDQUOT at an 8 MiB hard limit as UID/GID 65532,
  shared scratch/output charging, independent sibling writes, and EDQUOT at a
  16-inode limit while byte usage stayed below 1 MiB. Reattachment, symlinks, and
  project-ID collisions are rejected. The test owns, formats, and detaches only
  its freshly allocated 128 MiB loop-backed filesystem.
- Review found that accounting-only ext4 could retain readable limits without
  enforcing them. A real remount without prjquota reproduced the defect before
  the fix. Added Q_XGETQSTATV project ACCT/ENFD checks before mutation and during
  verification. Final enforced and accounting-only gates passed (0.03 and 0.00
  seconds); review found no remaining blockers in the bounded primitive.
- Linux regular tests and all-target Clippy passed with pinned Rust 1.88.0.
  `make test lint smoke` passed with local listeners permitted; the first sandboxed
  run had blocked existing dataset HTTP fixtures. Formatting, shell syntax, and
  whitespace checks passed. Evidence: `.local/verification/project-quota-red.log`,
  `project-quota-accounting-red.log`, `project-quota-vm-verified.log`,
  `project-quota-linux-verified.log`, and `project-quota-native-final.log`.
- Documented the filesystem choice, reproduction, and enforcement prerequisites
  in `project-quotas.md` and linked it from README. This primitive is not connected
  to the agent and does not advertise scratch.quota. Durable project-ID allocation,
  restart/cleanup integration, runtime protection against project-attribute
  changes, and a real quota-exhausting container job remain the next slice.
  AMD64, two-host execution, remaining runtime faults, benchmarks, and release
  requirements remain open. Added an explicit remaining release order above.


### D08r: Persist exclusive, worker-bound project-ID allocation

- Added `journal::ProjectIds` using the existing private Directory lock,
  checksummed records, atomic replacement, file/directory sync, and poisoned-writer
  behavior. Initialization requires an unused control directory; reopen requires
  the original worker identity and valid counter. The counter commits before an
  ID becomes available for quota installation. Missing state is never reset, IDs
  are never recycled, and exhaustion at the signed kernel-ID ceiling cannot wrap.
- The public acceptance test first failed because the allocator API was missing.
  Tests cover exclusive ownership, worker mismatch, reopen monotonicity,
  initialization refusal, aliased roots, and missing/corrupt counters. Five
  durable-write failpoints prove uncertain reservations poison the writer and
  reopening cannot reuse a previously returned ID; a separate test checks exhaustion.
- Native `make test lint smoke` passed. Linux tests on an actual anonymous Docker
  volume passed 80 library tests and all three allocator integration tests with
  pinned Rust 1.88.0. Review found no correctness blockers. Evidence:
  `.local/verification/project-ids-{red-final,green,linux,native}.log`.
- Updated quota documentation and README. Exclusive ownership of the full quota
  filesystem remains a caller prerequisite to enforce in strict agent integration.
  This slice does not change advertised scratch capabilities or workspace cleanup;
  runtime attribute protection and the full real-container strict profile remain
  required next.

### D08s: Protect quota workspaces in real Docker containers

- Added a Linux `PreparedWorkspace::project_quota` profile retaining the quota
  descriptor. It verifies the exact directory inode and enforcement before
  creation, requires an exact match to the job's scratch byte reservation, and
  labels containers `ext4-project-quota-v1`. Recovery recognizes that profile
  for owned cleanup. The existing agent still selects only development scratch.
- Strict create/start checks require rootful daemon user namespace remapping and
  Docker's built-in seccomp profile. Inspection rejects `UsernsMode=host`.
  Linux's noninitial-user-namespace attribute checks protect project IDs and
  inheritance without replacing Docker's syscall baseline with a custom profile.
- The acceptance test first failed on missing runtime APIs. On the dedicated
  Debian VM, the actual Docker adapter launched a 64 MiB quota-backed job. Its
  own nested directory rejected retagging and inheritance removal via both
  attribute interfaces with `EINVAL`; scratch and outputs shared the limit and
  returned `EDQUOT`. Root mismatch, reservation mismatch, recovery discovery, and
  fixture cleanup passed. A separate real-daemon test rejected strict support
  with remapping disabled, then restored the VM's remapping configuration.
- Native `make test lint smoke`, 80 Linux library tests, the quota primitive
  checks, and Linux all-target Clippy passed. Review found a fixture inventory
  failure could be hidden by shell substitution; cleanup now retains evidence on
  inventory failure. No production blockers remained. Updated README and runtime
  and quota documentation. Evidence: `.local/verification/quota-runtime-{red,
  native,linux,linux-clippy,daemon-negative,vm-final}.log`.
- This proves the adapter profile on ARM64 Debian kernel
  `6.12.111+deb13-cloud-arm64` and Docker `26.1.5+dfsg1`. Exclusive filesystem
  ownership, agent configuration/allocation/readiness/cleanup, and a submitted
  quota-exhausting job through the complete agent remain the next required slice.

### D08t: Connect strict scratch to the complete Linux agent

- `dispatch-worker run --config FILE` now defaults to strict Linux scratch;
  `init-scratch --config FILE` explicitly initializes a fresh dedicated filesystem.
  The development flag retains the existing soft profile. Strict startup verifies
  root-owned mode-0700 ext4 storage and enabled quota enforcement before claiming
  `scratch.quota`, and requires Docker user namespace remapping and built-in seccomp.
- The agent holds a filesystem-root inode lock, including across bind aliases,
  and keeps the worker-bound durable counter outside its `work/` cleanup tree.
  IDs commit before attempt creation and are never recycled. Restart refuses
  missing/corrupt counters and wrong-worker identity; initialization cannot reset
  existing state. Attempts install byte and bounded inode limits before children.
- Health checks revalidate storage identity, counter state, enforcement, and daemon
  support. An unhealthy strict profile revokes readiness and requests active-job
  termination even when a pending heartbeat holds an older healthy snapshot.
  Cleanup checks the storage and exact attempt parent, then syncs removal. The
  live enforcement-loss stop transition remains code-reviewed rather than fault-tested.
- RED checks established missing workspace APIs and rejection of the new CLI forms.
  Native focused tests, 80 Linux library tests, Linux all-target Clippy, and full
  `make test lint smoke` passed. The final dedicated-VM component gate passed byte
  and inode exhaustion, sibling isolation, quota attribute protection, exact limits,
  restart, bind-alias exclusivity, missing-counter refusal, and accounting-only rejection.
- `TestWorkerDaemonEnforcesStrictScratchQuota` passed in 26.03 seconds through the
  actual Linux worker, PostgreSQL, mTLS, versioned SeaweedFS, CLI submission and
  download. A 128 MiB write hit `EDQUOT` within the job's 64 MiB reservation; after
  freeing that payload the job completed with verified live logs, output, strict
  capability claims, one attempt, and no surviving container or workspace.
  The fixture used isolated host services over SSH loopback tunnels and removed
  only its own containers and new loop-backed filesystem.
- Read-only review found no production blockers. Updated README, worker setup,
  quota instructions, and release order. Evidence under `.local/verification/`:
  `quota-workspace-red.log`, `quota-agent-{red,focused,linux,linux-clippy,native,e2e,
  component-final}.log`. Verified profile: Debian ARM64 kernel
  `6.12.111+deb13-cloud-arm64`, Docker `26.1.5+dfsg1`. Independent hosts, AMD64,
  remaining fault gates, benchmarks, and release requirements remain open.

### D19a: Prepare two independent Linux VM runtimes

- Added an optional bounded VM name to `scripts/run-quota-vm.sh`, preserving the
  default paths and cloud-init identity. Named VMs share only the pinned read-only
  Debian base; writable disks, firmware, SSH keys, cloud-init identity, and kernels
  are separate. Reusing the base avoids another 322 MiB image download.
- Booted `sweep-worker-2` with 2 vCPUs, 1 GiB RAM, a 4 GiB sparse virtual disk,
  and SSH exposed only on loopback port 22232. Verified different kernel boot IDs
  and Docker daemon IDs from the original quota VM. Configured user namespace
  remapping only inside the new VM and pulled the pinned small Debian image.
- The second VM passed real byte/inode `EDQUOT`, sibling isolation, and rejection
  of accounting without enforcement. Both daemons report built-in seccomp and
  user namespace remapping. Shell syntax, diff checks, and read-only review passed.
  Evidence: `.local/verification/sweep-vm-{1-identity,2-identity,2-docker,2-quota}.log`.
- Documented named-VM setup. This closes the independent runtime prerequisite;
  the 27-job recovery/fencing sweep itself remains required next.

### D19b: Verify independent-VM sweep recovery and delayed-result fencing

- Reused the existing real sweep scenarios with an explicit two-VM fixture.
  It checks different boot and Docker daemon IDs, provisions separate worker
  certificates/identities, and runs the actual strict Rust agent on each VM.
  Reverse SSH loopback tunnels preserve mTLS control and signed object origins;
  each worker owns its own new ext4 quota filesystem. Added a reproducible wrapper
  that stages the Linux binary/helper and uses disposable PostgreSQL/SeaweedFS.
- The 27-child recovery gate requires accepted children from both VMs before
  selecting a fresh RUNNING attempt. Review caught that a fixed child index was
  an unreliable barrier; the final gate instead checks committed successful worker
  IDs and a fresh phase report in one database snapshot. A bounded job delay leaves
  time to kill the agent and independently inspect its still-running container.
- The final recovery run passed in 267.46 seconds: 28 attempts, one naturally LOST,
  27 accepted completions, both strict workers contributing successes, a peak of
  two authoritative attempts, no fail-fast cancellations, and a replacement on
  the surviving VM at the next generation. Loss recorded 1.144223 seconds after
  the issued lease expired; the old reservation stayed quarantined. All exported
  child parameters/metrics and the replacement artifact download were verified.
- The separate delayed-result gate uses actual verified old outputs and original
  mTLS identity/session/generation, then replays completion after natural loss and
  replacement. It verifies `ALREADY_TERMINAL/LOST`, unchanged accepted manifest and
  history, distinct replacement download bytes, and intact rejected diagnostic
  versions. The final delayed-result gate passed in 33.55 seconds; the combined
  reviewed wrapper run passed in 302.514 seconds, including successful cleanup.
- The affected local recovery and fencing tests passed with race detection in
  101.52/32.86 seconds. Integration-tagged Go vet, formatting, shell syntax,
  whitespace checks, and read-only code/documentation review passed. Evidence:
  `.local/verification/sweep-vm-{red,e2e,final,local-regression,vet-final}.log`.
- Updated README, sweep/worker/quota guides, release order, and added
  `independent-workers.md`. These tests use two 2-vCPU/1-GiB Debian ARM64 VMs on
  one physical macOS host, with synthetic commands and deliberate delays. They
  establish independent VM recovery/fencing, not benchmark targets or practical
  research use. Old-worker restart/reconciliation, wider runtime/fault coverage,
  AMD64, measured benchmarks, and remaining release requirements stay open.


### R01: Persistent local development dependencies

- Added `make dev-up` / `make dev-down`, a pinned PostgreSQL/SeaweedFS Compose
  topology, and a bounded loopback-only bucket-versioning initializer. Dynamic
  host ports avoid shared-service conflicts; named volumes and generated private
  credentials survive service removal. Bare `make` retains its build behavior.
- The generated environment overrides saved local access/secret credentials and
  clears an ambient session token. No AWS account or CLI is required. Shutdown
  removes only this development stack's services/network and preserves its data.
- Verified a PostgreSQL marker and two distinct exact object versions before and
  after `dev-down`/`dev-up` with conflicting ambient credentials. The successful
  check removed its own verification records/versions. Started the actual server,
  applied migrations, verified HTTP health and versioned-storage startup, then
  stopped the owned server and development services. Volumes/credentials remain.
- `go test -race ./...`, `go vet ./...`, server build, Go formatting, shell syntax,
  default-target inspection, and `git diff --check` passed. Review caught and fixed
  the Make default target and inherited session-token issues. No Rust runtime
  changes; prior VM recovery/fencing gates were not repeated.
- Evidence: `.local/verification/dev-persistence-final.log`, `dev-server.log`, and
  `dev-go-tests.log`. The first verification helper failed before writing objects
  because its upload source was not seekable; the final helper uses the supported
  SDK checksum profile and a seekable source. No production transfer change was
  needed. This slice proves reusable dependencies, not production backup/restore
  or a second user's tutorial. Updated README, operator guide, development guide,
  and release checklist; R02 multipart remains the next implementation gap.


### R02a: Multipart storage lifecycle

- Added bounded create, part-capability, ordered completion, and scoped abort
  operations. A part grant binds key, backend upload ID, part number, exact
  length, and SHA-256. Completion returns only the exact non-null storage version;
  full-object byte verification and fenced publication remain separate gates.
- Missing uploads have an explicit stable error, and embedded HTTP-200 errors
  remain failures. No operation guesses the latest version after an uncertain
  completion. All calls use existing concurrency/deadline and error-redaction
  controls. Abort verifies absence with a bounded part query and can clean up
  uploads even after admission limits are lowered.
- Started with failing tests for the absent lifecycle. Real SeaweedFS gates now
  verify two independent multipart versions after overwrite, reject modified
  part content and wrong full-object SHA-256, and prove replayed abort removes
  only its upload while preserving completed versions. Tests own fresh buckets
  inside the disposable backend. The reviewed real gate passed in 4.826 seconds;
  the multipart case took 1.21 seconds.
- Full Go race tests and vet passed before review; targeted object-store race,
  vet, and real storage regressions passed after the cleanup-policy fix. Go
  formatting, documentation links, and diff checks passed. Evidence:
  `.local/verification/multipart-go-tests.log` and `multipart-reviewed.log`.
- Updated README, release checklist, and [multipart contract](../design/multipart-uploads.md).
  R02 remains open: durable initialization/completion replay, bounded RPCs,
  journaled Rust parts, larger size policy, and a submitted large-output job are
  still required. Public uploads remain single-part with the existing 64 MiB cap.

### R02b: Durable multipart declarations and backend identity

- Migration `0021` adds immutable part sizing and an initialization UUID with a
  set-once backend upload ID. Internal output declarations allow bounded plans up
  to 8 GiB while preserving single-part canonical replay and the aggregate
  attempt budget. Public storage/worker limits remain unchanged.
- Concurrent declaration replay returns one identity; competing backend bindings
  produce one winner. Authority is checked with fresh database time after locks.
  Binding and its event commit atomically, with backend IDs omitted from events.
  The future coordinator must abort an unused backend upload when binding fails.
- Race-enabled real PostgreSQL tests prove 16-way replay/binding, expired-owner
  rejection, unchanged single-part replay/deadlines through downgrade/upgrade,
  SQL identity protection, and refusal of a lossy multipart downgrade. The final
  affected store gate passed in 6.247 seconds. Fresh schema, rollback and reapply
  passed. The initial full store run had exactly two failures from the backend-ID
  regex constraint; its corrected form passed both cases and upload/migration
  regressions. Logs: `.local/verification/multipart-state-{store,final,schema-final}.log`.
- Full Go race tests passed before the final event-order correction; affected
  store/API/worker API race tests and integration-tagged store vet passed after
  it. Read-only code review found no blockers. Updated README, multipart guide,
  and release checklist. R02 remains open for storage coordination and ambiguous
  completion recovery, bounded RPCs, Rust delivery, and a real large-output job.
- Final repository `make test lint smoke` passed, including Go race tests, Rust
  tests, paired protocol checks, vet, Clippy, and all three binary smoke checks.
  Evidence: `.local/verification/multipart-state-gate.log`.

### R02c: Exact-version recovery after multipart completion reply loss

- Added identified multipart creation and bounded recovery using the saved
  initialization UUID in server-owned object metadata. Recovery lists at most
  16 versions/markers, inspects exact versions, and requires one metadata/size
  match. Truncated, ambiguous, duplicate, null, or substituted versions fail
  closed. Full SHA-256 verification and fenced metadata publication remain
  separate required operations.
- The real versioned-storage gate discards successful completion replies after
  storage commits, reconstructs the client, recovers both exact versions, and
  recovers the original again after overwrite. Full-byte verification and
  scoped-abort regressions pass. The full object-store gate took 4.407 seconds;
  the real multipart case took 0.65 seconds. Unit tests cover identity validation
  and missing, ambiguous, truncated, wrong-size, and wrong-version recovery.
- Integration-tagged object-store vet and read-only review passed. Updated README,
  multipart guide, and release checklist. Evidence:
  `.local/verification/multipart-recovery-{red,unit,real}.log`. Durable completion
  intent, database coordination, worker RPCs/delivery, larger transfers, and the
  submitted-job demonstration remain required for R02.
- Final `make test lint smoke` passed, including paired protocol checks and all
  three binaries. Evidence: `.local/verification/multipart-recovery-gate.log`.

### R02d: Durable multipart completion and exact-version publication guard

- Migration `0022` persists one immutable ordered completion intent per upload
  and binds one exact storage version. Internal completion commits intent before
  network work and rechecks authority with fresh database time afterward.
  Storage/event failures preserve prepared intent. Stored replay skips storage;
  concurrent prepared callbacks must use safe storage completion/recovery.
- Multipart artifact finalization now requires the stored version in both the
  Go preflight and SQL guard, then retains the trusted full-byte verifier and
  fenced artifact transaction. Storage completion alone creates no artifact and
  does not accept a job. Downgrade refuses to discard prepared or stored intent.
- Real PostgreSQL race tests prove durable intent before unlocked storage work,
  retry and changed-payload conflict, 16-way completion replay with one version/
  event, expiry during storage, event rollback/recovery, exact-version artifact
  gating, SQL immutability, and binding/deadline preservation through migration.
  Final affected tests passed in 13.551 seconds; all migration fixtures passed
  in 4.113 seconds. Fresh schema/down/reapply passed. The earlier broad run read
  newly edited rollback SQL after compiling the previous embedded up migration;
  those mixed-revision fixture failures were resolved by the finalized runs.
- Read-only review, integration-tagged store vet, and `make test lint smoke`
  passed. Updated README, multipart guide, and release checklist. Evidence:
  `.local/verification/multipart-completion-{red,final,migrations-final,schema-final,gate}.log`.
  R02 remains open for public coordination, part grants/protocols, Rust delivery,
  larger object policy, and a submitted large-output job.

### R02e: Immutable multipart part content and completion binding

- Migration `0023` saves one SHA-256 per upload/part number. Part preparation
  checks current worker/session/attempt authority and finalization phase after
  ownership/replay locks. Changed hashes conflict; stored uploads cannot mint
  another part grant. Completion requires all part hashes to match saved evidence
  in Go and SQL before any storage completion call.
- The migration preserves legacy completion hashes by backfilling part evidence
  and refuses to discard it on downgrade. Shared multipart loading preserves the
  same scope and lock order for preparation and completion.
- Full real PostgreSQL store race tests passed in 57.828 seconds, including
  16-way part replay, checksum rebinding rejection, missing/changed completion
  evidence, expired replay, SQL immutability, legacy-intent upgrade, and existing
  migration/concurrency regressions. Fresh schema/down/reapply, integration-tagged
  store vet, read-only review, and `make test lint smoke` passed.
- Updated README and multipart guide. Evidence:
  `.local/verification/multipart-parts-{red,store,schema,gate}.log`. Public part
  capabilities, paired worker protocol/delivery, larger size policy, and the
  submitted-job demonstration remain open in R02.

### R02f: Authenticated multipart coordination and paired worker contracts

- Connected public initialization, one-part capability grants, and multipart
  finalization to the durable store and identified storage lifecycle. Plans and
  expected object identity are checked before storage completion. Full-byte
  verification and fenced publication use the saved exact version.
- Initialization replay returns the winning public identity. Confirmed losing
  or fenced initializers abort their unused backend with a separate bounded
  context. Review found that a generic bind error could hide a successful commit;
  the fix preserves that backend for replay/reconciliation. Its focused regression
  failed before the fix and passed afterward. Unknown creation outcomes and
  abandoned-upload reconciliation remain required.
- Part grants persist immutable SHA-256 before signing one 30-second capability,
  then recheck authority. Added matching Rust control-client contracts and five
  Go-to-Rust-to-Go fixtures for initialization, part grants, and completion.
  Existing Rust execution still requests single-part uploads.
- Real mTLS/PostgreSQL/versioned-storage verification passed: two-part upload,
  changed-checksum rejection, mismatched object rejection before completion,
  exact-version verification, stable replay, and cancellation. Final affected
  store and worker API gates passed in 4.071 and 2.193 seconds respectively;
  the real multipart case took 0.68 seconds.
- Repository `make test lint smoke` and `make generate-check` passed. Read-only
  review confirmed the initialization fix and found no remaining blockers.
  Evidence: `.local/verification/multipart-rpc-{bind-red,bind-green,regression-final,gate,generated-check}.log`.
  Updated README, multipart guide, and release checklist. R02 remains open for
  automatic journaled Rust transfers, configurable thresholds, larger size policy,
  cleanup, and a submitted-job fault demonstration. Public uploads remain capped
  at 64 MiB.

### R02g: Durable Rust multipart part and completion evidence

- Added immutable journaled part sizing, checksum preparation before a grant,
  set-once ETags after PUT, and one sealed ordered multipart finalization request.
  Reopen validation checks scope, ordering, declared bounds, and exact part-list
  equality. URLs and signed headers are never persisted. Existing single-part
  records retain their original behavior and encoding when part evidence is empty.
- The async journal serializes independent acknowledgements without losing a
  part. Completion/finalization sealing blocks new evidence while equal retries
  remain readable. ETags are opaque printable evidence; the separate version
  validator continues to reject null object versions.
- Five new journal cases passed: partial/reopened evidence and exact finalization
  replay, changed/incomplete evidence rejection, concurrent acknowledgements,
  completion sealing, and corruption rejection even with a recomputed frame hash.
  The full journal suite passed 33 tests with one existing ignored test in 1.43
  seconds. Read-only review found no blockers; `make test lint smoke` passed.
  Evidence: `.local/verification/multipart-journal-{red,green,regression,gate}.log`.
- Updated README, multipart/worker transfer guides, and release checklist.
  Automatic HTTP part delivery, threshold selection, larger size policy, cleanup,
  and submitted-job fault demonstration remain required for R02 and v0.1.

### R02h: Streamed Rust multipart delivery and interrupted-transfer recovery

- Connected the output delivery loop to durable part evidence: hash a bounded
  range, save its checksum, request one capability, stream and rehash the range,
  then save its ETag. Retries skip acknowledged parts; after every ETag is saved,
  finalization needs no local source. Existing sealed requests and replies retain
  their replay behavior. Storage URLs, headers, and bodies remain outside the journal.
- Added operator threshold/part sizing (16/8 MiB defaults, 5–64 MiB bounds,
  part size at most threshold), wired into the daemon's finalization path.
  Retries preserve the saved plan across setting changes. Parts run sequentially
  to avoid shared file-cursor races; existing permits, timeout budgets, and live
  finalization cancellation apply. Public collection/publication stays at 64 MiB.
- Focused transfer/configuration regressions failed before implementation.
  Ten transfer tests now cover exact ranges, checksum/ETag binding, source
  mutation/length changes, expiry, missing/duplicate ETags, policy bounds, and
  existing single-part safety. Three agent configuration tests pass.
- Real mTLS/PostgreSQL/versioned-storage verification passed for both multipart
  (1.33 seconds) and existing single-part (0.43 seconds) Rust delivery. Multipart
  loses initialization, is killed between parts and skips the saved first part
  on reopen, then is killed after finalization commits. Deleting the source and
  reopening recovers the same artifact/version; a cached reply also works with
  upload RPCs unavailable. Counts require one declaration/artifact/object version.
  This seeded FINALIZING fixture preserves its test session; it does not prove
  a full daemon restart can resume authority from a predecessor incarnation.
- `make test lint smoke` passed, and read-only implementation review found no
  blockers. Evidence: `.local/verification/multipart-{transfer-red,delivery-red,policy-red,delivery-unit,delivery-recovery,delivery-gate}.log`.
  Updated README, worker settings, multipart/transfer guides, and release checklist.
  Larger coherent size policy, a submitted daemon job above 64 MiB, fault coverage,
  and retention/orphan cleanup remain required for R02 and v0.1.

### R02i: Coherent larger-output bounds and verification deadlines

- Extended collection, multipart API admission/completion/publication, exact-version
  storage verification/signing, and client/CLI download validation to 8 GiB.
  Single-part uploads and dataset archives retain 64 MiB caps; diagnostics retain
  their smaller bounds. The aggregate attempt declaration budget remains 8 GiB,
  including logs/manifests. Migration 0021 already enforces this transfer shape;
  artifact registration still matches the immutable declaration and stored version.
- Collection and verification remain streamed with fixed memory. Verification
  above 64 MiB allows 30 seconds plus one second per started 16 MiB, capped at
  542 seconds. The server finalization RPC adds 30 seconds for other work, and
  Rust bounds its local/wire deadline to ten minutes. Earlier caller and live
  authority/phase deadlines still apply. Large CLI downloads allow ten minutes.
- Review caught possible renewal starvation from long finalizations occupying
  shared RPC capacity. Four independent large-finalization slots now preserve
  the existing 256 short/control slots. Overflow returns retryable Unavailable;
  authentication keeps its own five-second bound. A real mTLS/PostgreSQL
  saturation regression failed before the fix, then verified fifth-request
  refusal and authenticated control access while all four long slots were held.
- New boundary regressions failed on the original policy. They now cover 8 GiB
  admission/metadata limits, rejection above the cap, the retained single-part
  bound, collection above 64 MiB with fixed buffering, early sparse-file rejection,
  size-based verification budgets, and preservation of earlier caller deadlines.
- The real mTLS/PostgreSQL/SeaweedFS recovery fixture now uses 64 MiB plus three
  bytes. It interrupts delivery between parts, skips the acknowledged part on
  reopen, delays finalization six seconds to cross the old RPC bound, loses its
  committed reply, deletes the source, and recovers one exact artifact/version.
  Accepted client and freshly built CLI downloads return the original bytes;
  overwrite and post-acceptance part grants are rejected. Multipart passed in
  13.70 seconds and the existing single-part case in 0.50 seconds. The disposable
  storage fixture uses two 256 MiB volumes within its existing 512 MiB tmpfs.
- Publication fencing regressions passed for lease/phase expiry, cancellation,
  and credential revocation during body reads. `make test lint smoke` passed;
  final read-only review found no remaining blockers. Evidence is in
  `.local/verification/large-output-{go-red,rust-green,go-green,integration-green,capacity-red,capacity-green,gate,integration-vet}.log`;
  collection's initial failure is also in `large-output-red.log`.
- Updated README and collection/upload/publication/storage/download/agent guides.
  Boundary tests do not establish an actual 8 GiB throughput measurement. The
  seeded FINALIZING recovery probe does not prove full daemon restart authority.
  A submitted large-output daemon job on the supported Linux profile, deployment
  faults, and abandoned-upload retention remain required; R02 and v0.1 stay open.

### R02j: Submitted Linux multipart job and progress-aware retries

- Added a CLI-submitted large-output gate running the actual Rust daemon on the
  second dedicated ARM64 VM with strict ext4 project quotas. The container creates
  65 MiB plus its attempt ID under a 128 MiB scratch limit; default 16/8 MiB
  transfer settings select nine parts. Shared fixture configuration now respects
  the job's declared resources. An optional `DISPATCH_TEST_VM_RUN` selects this
  gate without changing the wrapper's default two-worker sweep tests.
- The first real run failed with `TRANSFER_FAILED` despite exit zero and durable
  upload progress: lost initialization, part capability, and finalization replies
  consumed the three total delivery rounds. Multipart retries now allow three
  consecutive failures at the current durable position. Acknowledged ETags or a
  sealed finalization request renew that budget; grants and prepared checksums
  do not. Progress is bounded by the part plan, while the original phase deadline
  and live authority continue to bound the entire transfer. Single-part output
  and log retry behavior are unchanged.
- Focused regression tests cover budget renewal after durable progress and
  exhaustion with unchanged or regressed evidence. The strict Linux gate now
  recovers committed initialization, part-two capability, finalization, and
  completion replies; it skips acknowledged part one, proves one backend object
  version and one accepted artifact/completion, releases capacity, and checks
  the CLI download's full SHA-256 and 68,157,477-byte length. It passed with race
  detection in 9.82 seconds, including injected failures and backoff.
- The full Linux Rust worker suite, integration-tag Go vet, and native
  `make test lint smoke` passed. Read-only review found no blocker in the retry
  fix or exact backend-version inventory. Evidence is under ignored
  `.local/verification/multipart-{daemon-vm,daemon-vm-diagnostic,progress-red,progress-green,progress-linux,daemon-vm-green,daemon-vet,daemon-gate}.log`.
- Updated README, multipart/finalization/VM guides, and release checklist. This
  synthetic execution gate does not establish 8 GiB throughput or resumption of
  predecessor-incarnation authority after a daemon restart. Remaining deployment
  faults and abandoned-upload retention still keep R02 and v0.1 open.

### R03a: Exact-version storage deletion foundation

- Added `objectstore.Store.DeleteVersion` for metadata-selected immutable
  versions. It validates the key/non-null version before I/O, deletes only that
  version, and requires exact-version HEAD absence before acknowledging cleanup.
  It shares the bounded storage slot/deadline and redacted errors; storage
  uncertainty, forbidden reads, mismatched reply versions, delete markers, or a
  still-present object remain errors. It neither bypasses governance locks nor
  applies newer upload-size caps to previously stored objects.
- Focused regressions failed before implementation, then passed with race
  detection. They cover invalid identities, cancellation/deadline, missing
  versions, still-present content, storage/permission failures, missing buckets,
  substituted response versions, and unexpected delete-marker responses.
- Extended the disposable real-storage gate to lose a successful committed
  deletion reply, reconstruct the adapter under a smaller upload-size cap, and
  replay deletion twice. Full-byte verification and backend inventory confirm
  both other versions survive, the target alone is absent, and no marker exists.
  Review found that initial fault injection also discarded failed responses;
  it now requires HTTP 204 and asserts injection occurred. The tightened gate
  passed with race detection in 2.30 seconds. Integration-tag Go vet and
  `make test lint smoke` passed; read-only review found no production blocker.
- Added the [retention implementation sequence](../guides/retention.md) with specification
  defaults and acceptance gates, and updated README, storage guide, and release
  checklist. Evidence: `.local/verification/retention-delete-{red,green,storage-final,vet,gate}.log`.
  No automatic retention process is enabled. Project policies, durable tombstones,
  reference exclusion, orphan/multipart reconciliation, metadata expiry, and
  registered-dataset preservation remain required; R03 and v0.1 stay open.

### R03b: Project retention policy and durable artifact tombstones

- Migration 0024 adds project-configurable durations with the specification
  defaults (90 days metadata, 30 days successful artifacts, 7 days failed-attempt
  artifacts, 24 hours orphan uploads). Store and SQL enforce positive durations
  up to ten years. The trusted policy setter serializes with lifecycle decisions
  and records an audit event in its transaction; operator HTTP/CLI controls are
  not exposed yet.
- Added bounded, project-scoped `TombstoneExpiredArtifacts` batches for verified
  attempt artifacts. Both the job and attempt must be terminal and the attempt's
  finish time plus its applicable duration must have elapsed. Live replacement
  and retry-wait jobs preserve old attempt artifacts. Registered datasets use a
  separate catalog and cannot enter this cleanup table. Missing/nonfinite finish
  times and unverified uploads do not become deletion targets.
- The insertion trigger locks the job, attempt, and project policy and rechecks
  expiry. Tombstones reference immutable artifact/declaration records for exact
  key/version identity and save the chosen duration and timestamps. Pending
  identity cannot be erased or rebound; policy changes do not revoke already
  committed tombstones. The store uses the existing bounded lifecycle transaction
  lock, with no external storage I/O inside it.
- PostgreSQL race gates verify defaults, project isolation, audit and duration/
  batch bounds, young/active exclusions, successful/failed expiry, eight concurrent
  callers producing one tombstone, immutable pending identity, live retry and
  dataset-catalog preservation, policy extension, and a blocked verifier rejected
  after terminal completion. The initial contract tests failed before implementation.
  Migration gates preserve an actual live authority/verified artifact snapshot,
  reject out-of-range SQL policy values, and refuse downgrade over nondefault
  policy or tombstones. Historical downgrade fixtures and migration count were
  updated in the same slice.
- The full race-enabled PostgreSQL store suite and `make test lint smoke` passed.
  Read-only review found no production or test blocker. Evidence is under ignored
  `.local/verification/retention-policy-{red,green,migration,races,store,gate,vet}.log`.
  Updated README, retention/verified-artifact guides, and release checklist.
  Metadata tests use fixture object versions and do not establish a complete
  storage cleanup cycle. Automatic scheduling/deletion, expired download responses,
  operator controls, orphan/multipart reconciliation, dataset removal, and metadata
  expiry still remain; R03 and v0.1 are not complete.

### R03c: Explicit expiration at download boundaries

- Accepted-result and log-page endpoints check project-scoped artifact identities
  against durable tombstones before signing and again after reauthentication.
  Pending or acknowledged deletion returns nonretryable HTTP 410
  `ARTIFACT_EXPIRED` with no capabilities, including when expiration commits
  during signing. Missing/foreign resources remain 404; log pages never silently
  skip expired ranges. History and accepted metadata remain intact.
- The availability query is bounded to one 100-entry page and rejects invalid or
  duplicate identities. Ownership is checked before reporting expiration, so a
  mixed missing batch cannot disclose another project's state. Signing holds no
  database lock. The final snapshot cannot revoke an already returned URL;
  physical cleanup must respect the existing 60-second grant window.
- The initial PostgreSQL/mTLS/HTTP regression returned 200 and exposed a grant
  both before and during expiration. It now returns 410, including with storage
  unconfigured; the download client preserves its typed API error and creates no
  destination file. Log tests cover expiration during signing, subsequent reads
  avoiding signing, foreign reads, and retained attempt history. Store tests cover
  bounds, identity validation, project isolation, missing batches, and pending/
  acknowledged tombstones.
- Focused race tests, complete API/worker API PostgreSQL suites, integration-tagged
  vet, and `make test lint smoke` passed. Read-only review found no blockers. Evidence:
  `.local/verification/retention-read-{red,green,focused,api,final,vet,gate}.log`.
  Updated retention, artifact and log contracts, README, and release checklist.
  Automatic deletion, operator controls, orphan/multipart reconciliation,
  dataset removal, and metadata expiry remain open; R03 and v0.1 are incomplete.

### R03d: Bounded, replayable exact-version cleanup batches

- Added `DeleteTombstonedArtifacts` for pending immutable tombstones at least two
  minutes old. The grace covers public 60-second grants plus delivery margin;
  it does not guarantee completion of transfers already in progress. Batches
  validate a 1–100 limit and an optional canonical artifact UUID cursor, enforce
  a 30-second pass deadline and five-second deletion deadline, and release all
  database resources before storage I/O.
- A confirmed-absent exact key/version is acknowledged durably with an idempotent
  timestamp. Storage failures retain the tombstone and advance the cursor so later
  identities can progress. End-of-scan wraps for retry; restart needs only the
  durable catalog. Concurrent callers can duplicate exact deletion safely without
  an exclusive claim lease. Cancellation or an uncertain database write does not
  report that target as acknowledged.
- PostgreSQL tests cover fresh-grace exclusion, failed deletion, cursor wrap,
  progress past a failed first identity, eight concurrent acknowledgements,
  cancellation, invalid arguments, and restart after storage success followed by
  cancellation before database acknowledgement. Initial acceptance tests failed
  because the cleanup operation did not exist.
- The combined disposable PostgreSQL/SeaweedFS gate accepts a fully verified
  result, creates another version at its key, and registers a valid tar dataset.
  It verifies grace exclusion, actual deletion followed by an injected lost
  acknowledgement, fresh-adapter replay, exact-version disappearance, unchanged
  replacement and dataset bytes, no delete marker, retained accepted history,
  and persistent expiration. The final fixture passed in 0.51 seconds; this is
  correctness evidence, not a cleanup-throughput benchmark.
- Full race-enabled PostgreSQL store tests passed in 66.065 seconds, along with
  integration-tagged vet and `make test lint smoke`. Read-only review found no
  blockers. Evidence:
  `.local/verification/retention-cleanup-{red,green,races,storage-final,store,vet,gate}.log`.
  Updated README, retention guide, and release checklist. Server scheduling is
  next; operator controls, orphan/multipart reconciliation, dataset removal, and
  metadata expiry remain open. R03 and v0.1 are incomplete.

### R03e: Periodic server artifact retention

- `dispatch-server serve` now schedules artifact retention when object storage is
  configured. `--retention-interval` defaults to one minute, accepts one second
  through 24 hours, and allows zero to disable both automatic tombstoning and
  deletion. `--retention-batch` defaults to 100 and accepts 1–100 artifacts.
  Startup still requires explicit credentials and a reachable versioned bucket.
- Each pass visits at most ten projects with a stable UUID cursor, including
  disabled projects. It creates bounded tombstone batches under an independent
  ten-second metadata budget, then gives deletion its own existing 30-second
  budget. Project failures advance that cursor; deletion retains its cursor across
  passes. A busy metadata phase cannot consume the deletion budget. Restart
  recovers durable pending identities; overlapping servers can repeat safe
  exact-version deletion and idempotent acknowledgement.
- Scheduling starts after TLS/listener validation and waits one interval before
  its first pass. The lease reaper remains independent. Shutdown cancels and joins
  both maintenance loops before shared-pool closure. Progress/failure JSON events
  contain counts and a stage, without backend/database diagnostics, object keys,
  signed capabilities, or credentials. Project policy operator commands and
  backlog metrics remain open.
- PostgreSQL/server tests verify periodic tombstoning, grace exclusion, retry
  after restart, redacted failures, and shutdown cancellation during a blocked
  delete. The real SeaweedFS/server gate resumes a pending tombstone after restart
  and confirms exact-version disappearance; unconfigured and disabled scheduling
  preserve bytes. Grace is exercised with disposable fixture timestamp adjustment.
  Project cursor tests cover 13 projects, disabled entries, pagination, and bounds.
  The initial acceptance tests failed because retention flags were absent. A
  fixture-only SQL parameter type error was corrected before its cursor gate passed.
- Server submission/restart, reaping, operator, storage configuration, actual
  HTTP/mTLS listener startup and invalid-worker-TLS regressions passed. The real
  server gate passed in 5.17 seconds; timing is fixture evidence, not a benchmark.
  Integration-tagged vet and `make test lint smoke` passed. Read-only code review
  found no blockers. Evidence:
  `.local/verification/retention-server-{red,green,projects,storage,regression,listeners,vet,gate}.log`.
  Updated README, operator/development guides, artifact identity guide, retention
  controls, and release checklist. Project policy controls, orphan/multipart
  reconciliation, dataset removal, and metadata expiry remain required; R03 and
  v0.1 are incomplete.

### R03f: Project retention operator commands

- Added `dispatch-server project retention get|set --project NAME`, using the
  existing direct-database operator authority. Both return project identity and
  the policy as JSON. `set` requires all four explicit integer-second periods,
  validates 1–315,360,000 before database access, and replaces the policy without
  a read-modify-write merge. Disabled projects remain configurable.
- The existing store operation commits the complete policy and audit event
  together, serialized against expiration decisions. The setter reports its own
  committed policy even if another operator later replaces it. Database failures
  are redacted; output errors propagate, including when delivery fails after a
  successful commit. Operators can confirm with `get` before retrying.
- Argument tests first failed because the commands did not exist. Race-enabled
  PostgreSQL command tests verify default/boundary values, fresh-pool persistence,
  project isolation, disabled projects, exact audit counts, missing projects,
  writer failures, and atomic rollback/redaction under an injected database
  exception. A real failed-attempt artifact aged eight days stays available under
  a ten-day policy, expires after changing to seven days, and stays expired after
  extension to ten days. No new storage deletion behavior is introduced.
- Command, existing worker operator, and server submission/restart regressions
  passed in 2.898 seconds. Integration-tagged vet and `make test lint smoke`
  passed. The initial repository gate hit a sandbox loopback-listener denial;
  rerunning with the required permission passed. Read-only review found no
  blockers. Evidence:
  `.local/verification/retention-operator-{red,integration-red,green,integration-green,regression,vet,gate}.log`.
  Updated README, running/retention guides, and release checklist. Job metadata
  and orphan periods are persisted settings, but their cleanup remains pending.
  Orphan/multipart reconciliation, dataset removal, metadata expiry, and the other
  release gates remain required; R03 and v0.1 are incomplete.

### R03g: Bounded backend multipart discovery

- Added `ListMultipartUploadsForKey` as the storage prerequisite for resolving
  initialization replies lost before backend IDs are recorded. It returns one
  page of exact-key identities from a fixed-prefix request, limited to 1–16 raw
  entries under existing concurrency, 30-second, and bounded XML budgets. Size
  admission changes cannot strand discovery. Inventory alone authorizes no abort.
- Cursor replay preserves backend key/upload markers unchanged. AWS-style paired
  markers and SeaweedFS upload-only markers are supported without sorting opaque
  IDs or assuming key order. Neighbor-only pages retain their continuation.
  Invalid scope/markers, duplicates, repeated positions, oversized responses, and
  ambiguous truncated pages fail without partial output. The caller must bound
  total scan work and retain durable progress or rescan after restart.
- Initial tests failed because discovery did not exist. The first real gate
  exposed an invalid assumption that the pinned backend returned AWS-style key
  markers and ordering. Inspection of SeaweedFS 4.47's listing source established
  its upload-only marker behavior; the adapter now replays returned markers rather
  than inventing them. A subsequent fixture assertion incorrectly expected no
  continuation while a neighboring key filled the page; it now traverses all
  indicated pages before asserting preservation.
- The real versioned-storage gate loses a committed initialization reply, then
  finds the unbound upload using two-entry pages and reconstructed adapters. It
  aborts only selected fixture uploads and verifies that a same-key upload, a
  neighboring upload, and two completed versions survive. The real gate passed
  in 0.65 seconds, with focused tests passing in 2.084 seconds including race
  startup. These timings are correctness evidence, not benchmarks. AWS marker
  behavior is covered with a controlled server, not a live AWS account.
- Integration-tagged vet, `make test lint smoke`, and read-only review passed.
  Evidence: `.local/verification/retention-inventory-{red,green,markers,storage-verified,vet,gate}.log`.
  Updated multipart/retention contracts and the release checklist. Next: durable
  orphan eligibility, tombstones, retry/rescan, and server scheduling. Dataset
  removal, metadata expiry, and broader release gates remain open; R03 and v0.1
  are incomplete.

### R03h: Durable multipart abort eligibility

- Migration `0025` records immutable multipart cleanup decisions after an actual
  terminal attempt and elapsed project orphan policy. Decisions freeze upload and
  optional backend identity, policy, and finite completion/expiry timestamps.
  A two-minute minimum protects short grant delivery under shorter policies;
  in-flight backend initialization still requires repeated discovery.
- The bounded store action creates at most 100 decisions per project transaction.
  Database guards recheck ownership, policy, and binding under lifecycle locks.
  Concurrent policy updates serialize with decisions; existing snapshots survive
  extension. Unbound declarations cannot gain a winning binding after sealing.
  Populated cleanup state prevents downgrade.
- Old terminal attempts can become eligible while their jobs retry, because a
  replacement has a separate immutable upload key. Active attempts, single-part
  declarations, registered datasets, and completed object versions cannot be
  targeted by this abort-only catalog. Accepted artifact availability is unchanged.
- Initial tests exposed fixture attempts to rewrite immutable terminal outcomes.
  Fixtures now reach success, cancellation, and worker loss through real lifecycle
  APIs and adjust only clock evidence. Focused race-enabled PostgreSQL checks pass
  for eligibility, replay, short policies, invalid timestamps, concurrent policy
  extension/late binding, project isolation, bounded batches, replacement protection,
  accepted artifacts, migration replay, and downgrade refusal.
- Full race-enabled store regressions, integration-tagged vet, and
  `make test lint smoke` passed. Read-only review found no blockers. Evidence:
  `.local/verification/retention-multipart-policy-{red,fixed,complete,regression,vet,gate}.log`.
  Updated retention/multipart contracts and the release checklist. This slice
  performs no storage I/O and is not scheduled by the server. Durable scan progress,
  abort/retry/rescan execution, dataset removal, metadata expiry, and broader release
  gates remain open; R03 and v0.1 are incomplete.

### R03i: Replayable multipart cleanup executor

- Migration `0026` persists scan markers/revisions and pending backend IDs before
  aborts. A frozen bound ID is seeded even if listing fails. The runner visits
  1–100 sealed declarations per batch, with at most one 16-entry inventory page
  and 16 pending aborts per visit, a 30-second batch budget, and five-second
  storage operations. Storage I/O holds no transaction or pooled connection.
- Scan compare-and-swap rejects stale pages. Rediscovery increments the candidate
  revision and reopens confirmation; an older in-flight abort cannot acknowledge
  that newer evidence. Pending records survive failures, lost acknowledgements,
  and restart. Failed candidates rotate by last attempt to avoid starving later
  IDs. Completed inventories reset their markers and rescan after one minute,
  including empty scans. Populated progress prevents downgrade.
- Initial tests failed because the runner did not exist. Focused race-enabled
  PostgreSQL tests pass for persisted discovery, opaque marker continuation,
  pending bound IDs during listing failure, uncertain abort replay, cancellation,
  stale pages, rediscovery during abort, exact-key scope exclusion, bounded
  failure rotation, and migration preservation.
- The first real gate used an overly specific SDK error type; the backend's
  generic `NoSuchUpload` response is now checked by API error code. Review also
  required proof that injected reply loss followed successful real aborts; an
  explicit committed-abort count now enforces that evidence. The expanded real
  gate finds 18 abandoned IDs, resumes after aborted continuation IDs, replays
  uncertain aborts with a fresh adapter, and reclaims a late byte-bearing upload.
  Active replacement/neighbor parts and both completed same-key versions survive.
  The real registered-dataset/exact-version cleanup regression also passed.
- Full race-enabled store regressions passed in 71.327 seconds. Integration-tagged
  vet, `make test lint smoke`, and read-only review passed. Evidence:
  `.local/verification/retention-multipart-executor-{red,green,races,storage-verified,regression,vet,gate}.log`.
  Updated retention/multipart contracts and release checklist. Next: server
  scheduling for multipart eligibility/execution. Unverified completed-object
  orphan cleanup, dataset removal, metadata expiry, and broader release gates
  remain open; R03 and v0.1 are incomplete.

### R03j: Scheduled multipart retention in the server lifecycle

- Configured storage now starts a separate multipart maintenance loop after
  listener/TLS validation, using the existing retention interval and batch flags.
  Defaults remain one minute and 100; zero disables artifact and multipart cleanup.
  Each loop waits one interval before its first pass. Missing storage seals no
  multipart decisions and performs no aborts.
- Each pass visits at most ten projects, including disabled projects, under a
  ten-second metadata budget. It then gives the durable executor an independent
  30-second budget and declaration cursor. Backend scan positions and pending
  aborts survive restart. Artifact deletion and lease recovery retain independent
  loops; shutdown cancels and joins all maintenance before shared-pool closure.
  Multipart logs contain stage/counts without backend IDs, object keys, capabilities,
  credentials, or backend/database diagnostics.
- The acceptance test first failed because the server never scheduled multipart
  work. It now passes periodic eligibility, failed abort retry, durable restart,
  log redaction, and cancellation during a blocked abort. A 13-project test
  verifies bounded pagination, wrap, disabled-project eligibility, and replay.
- The real SeaweedFS/server gate discovers an unbound backend initialization,
  records a failed abort, resumes it after restart, and rescans a late initialization.
  Unconfigured and disabled modes preserve catalog state and backend uploads.
  The rescan deadline is aged only in the disposable fixture. Its initial compile
  failure was an unused test import, removed before the gate passed in 6.10 seconds.
- Existing real artifact cleanup/restart passed in 5.26 seconds. Server retention,
  operator, lease-recovery, and submission/restart regressions passed in 13.698
  seconds; HTTP/mTLS startup and invalid TLS passed. Integration-tagged vet,
  `make test lint smoke`, and read-only review passed. Evidence:
  `.local/verification/retention-multipart-server-{red,green,storage-fixed,storage-regression,regression,listeners,vet,gate}.log`.
  Updated README, running/development guides, multipart/retention contracts, and
  release checklist. Unverified completed-object orphan cleanup, explicit dataset
  removal, metadata expiry, and broader release fault gates remain open; R03 and
  v0.1 are incomplete.

### R03k: Bounded completed-object version discovery

- Added one-page exact-key data-version inventory, capped at 16 combined data
  versions/delete markers under the existing XML, concurrency, and time budgets.
  Neighboring keys and delete markers never become data candidates. Inventory
  neither authorizes deletion nor changes multipart completion recovery behavior.
- Opaque key/version positions survive marker-only and neighbor-only pages.
  Invalid identities, duplicate entries, oversized pages, null data versions,
  ambiguous truncation, and unchanged continuation positions fail without partial
  results. Discovery remains available after reducing upload admission limits;
  diagnostics redact storage identities.
- Initial tests failed because the inventory interface did not exist. Review then
  caught rejection of an incoming marker identifying the first unreturned entry.
  The added regression failed before the fix and passes after permitting that
  entry while retaining same-page duplicate and unchanged-continuation checks.
- The final real SeaweedFS gate traverses 18 data versions and four interleaved
  delete markers with four-entry pages. Full SHA-256 checks preserve every data
  version and the neighboring object's bytes; all delete markers remain. The
  test passed in 0.89 seconds. Full race-enabled adapter regressions passed in
  1.610 seconds; integration-tagged vet, `make test lint smoke`, and read-only
  review passed. Evidence:
  `.local/verification/retention-version-inventory-{red,green,marker-red,storage-final,regression-final,vet-final,gate-final}.log`.
  Updated retention contracts and the release checklist. This prerequisite has
  no scheduler or deletion wiring. Durable completed-object orphan eligibility,
  reference protection, deletion/replay, dataset removal, metadata expiry, and
  broader release gates remain open; R03 and v0.1 are incomplete.

### R03l: Durable completed-upload orphan eligibility

- Migration `0027` seals ended attempts' single-part and multipart upload keys
  after project orphan retention, with a two-minute grant-delivery floor. It
  freezes policy/clock evidence and the already verified version, if present.
  Publication and sealing use the same ownership lock order: a published version
  is protected, or sealing prevents later publication. API terminal responses are
  unchanged, including a verifier returning after the attempt has ended.
- Bounded 1–100 upload/version batches persist exact-version deletion authority
  before external work, exclude verified bytes, and deduplicate retries. Immutable
  keys, version targets, and exclusions survive policy changes and future artifact
  metadata removal. A confirmed deletion cannot regress. Registered datasets and
  live replacements cannot enter these catalogs; disabled projects remain eligible.
  Populated state blocks downgrade, and migration fixtures include `0027`.
- Initial tests failed because the store interfaces were absent. Focused
  race-enabled PostgreSQL checks pass for all terminal outcomes, single/multipart
  eligibility, late verification and direct-publication races, policy extension,
  short-policy floors, invalid clocks, bounded concurrency, replacement/dataset
  protection, immutable evidence, migration replay, and downgrade refusal. The
  publication race test revisits legitimate `SKIP LOCKED` deferrals before checking
  its frozen outcome; the revised test passed three repeated runs.
- Full race-enabled store regressions passed in 80.468 seconds. Integration-tagged
  vet, `make test lint smoke`, and read-only review passed. Evidence:
  `.local/verification/retention-orphan-policy-{red,green,races,complete,race-final,regression,vet,gate}.log`.
  Updated retention contracts and release checklist. This slice performs no
  storage I/O. Durable discovery progress, exact-version deletion/retry/rescan,
  server scheduling, dataset removal, metadata expiry, and broader release gates
  remain open; R03 and v0.1 are incomplete.

### R03m: Replayable completed-object orphan cleanup

- Migration `0028` persists sealed-key inventory positions/revisions and deletion
  retry times. Each 1–100-key batch has a 30-second budget; each key seeds at most
  16 known versions, lists one 16-entry page, and attempts at most 16 deletions.
  Storage calls have five seconds and hold no transaction or pooled connection.
- Candidate authority and opaque continuation commit before deletion. Stale pages
  lose their compare-and-swap race. Known verification/multipart versions remain
  reclaimable during listing outages. Failed targets rotate, uncertain replies
  remain replayable, and only confirmed exact-version absence acknowledges work.
  Completed scans restart after one minute to find late uploads. Populated scan
  or retry evidence prevents downgrade.
- Focused PostgreSQL coverage verifies committed discovery, one-connection pools,
  continuation/restart, cancellation, stale and unscoped pages, bounded failure
  rotation, concurrent acknowledgement, and migration preservation. Review found
  inconsistent candidate insertion order. The corrected BEFORE INSERT lock
  barrier reproduces a deadlock against the old code via a Go source overlay;
  consistent insert ordering passes without changing backend continuation order.
- The real backend test initially omitted required multipart part SHA-256 values.
  Correcting the fixture passes actual completion and cleanup. Injected reply loss
  follows confirmed real deletion; a fresh adapter drains 18 unknown versions and
  one stored multipart completion, then reclaims a late version. Verified artifact,
  live replacement, registered dataset, neighboring bytes, and four delete markers
  survive. Absence checks require NotFound and perform no corrective deletion.
- Full race-enabled store regressions passed in 85.363 seconds. Integration-tagged
  vet, `make test lint smoke`, and read-only review passed. Evidence:
  `.local/verification/retention-orphan-executor-{green,races,order-red,order-green,storage,regression,vet,gate}.log`.
  Updated retention contracts and release checklist. Next: completed-object server
  scheduling. Dataset removal, metadata expiry, and broader release gates remain
  open; R03 and v0.1 are incomplete.

### R03n: Scheduled completed-upload orphan cleanup

- Configured storage starts completed-upload cleanup after listener/TLS validation,
  using the existing retention interval and batch settings. The first pass waits
  one interval; zero and missing storage disable all three retention loops.
  Orphan cleanup has independent project/declaration cursors and budgets. Each
  pass visits at most ten projects, including disabled projects, within ten seconds,
  then gives the persisted executor its own 30-second budget. Shutdown cancels and
  joins all loops before pool closure. Logs expose only stages and counts.
- The initial executable-server acceptance test failed because no orphan loop ran.
  It now passes automatic eligibility, durable failed deletion across restart,
  redaction, protected-artifact exclusion, and cancellation during blocked storage.
  A 13-project test covers bounded pagination, disabled projects, and cursor wrap.
  Existing controlled artifact/multipart fixtures now handle the separate valid
  version inventory without weakening deletion-identity checks. Coexistence tests
  passed in 13.794 seconds.
- The real gate initially used nonexistent artifact columns in its final assertion;
  resolving project ownership through the upload fixes the fixture. The server
  resumes a persisted backend position and pending deletions, reclaims 18 unknown
  versions and a late completed version, and preserves verified/neighbor bytes.
  Disabled and unconfigured modes preserve all bytes and create no orphan seals.
  All three real server retention gates passed together in 20.955 seconds.
- Lease recovery, submission/restart, configuration, and operator regressions
  passed in 17.479 seconds; actual HTTP/mTLS startup, invalid worker TLS, and worker
  provisioning/revocation passed in 5.293 seconds. Integration-tagged vet,
  `make test lint smoke`, and read-only review passed. Evidence:
  `.local/verification/retention-orphan-server-{red,green,regression,storage-fixed,lifecycle,listeners,vet,gate}.log`.
  Updated README, operator/development guides, multipart/retention contracts, and
  release checklist. Next: explicit dataset removal with reference protection.
  Metadata expiry and broader release gates remain open; R03 and v0.1 are incomplete.

### R03o: Explicit dataset removal with reference protection

- Migration `0029` persists immutable removal evidence for registered datasets.
  Operator-only `DELETE /v1/datasets/{id}` and `dispatch dataset remove` return the
  original timestamp on replay and audit only the first removal. Names remain
  reserved; any retained job input blocks removal. `deletedAt` remains null until
  a future executor confirms physical deletion. No storage deletion runs here.
- Dataset ownership locks serialize removal with job/sweep input insertion.
  Triggers protect direct writers and stale resolution; rejected admission rolls
  back children and idempotency claims. Removed datasets reject resolution,
  registration replay, and upload-grant replay. Signing rechecks availability
  after storage I/O; live scoped operator authorization is held through removal.
- Both commit-order tests use observed PostgreSQL lock waits. Review identified
  a stale-snapshot hole under repeatable-read isolation; both directions reproduced
  before the fix. Dependency-write triggers now require read-committed isolation,
  matching application transactions, and both regressions pass. Migration tests
  preserve existing registration and refuse downgrade once removal evidence exists.
- Actual HTTP/CLI tests verify roles, project scope, request validation, stable
  replay, and pending-cleanup output. Full race-enabled store/API suites passed
  in 81.725/11.822 seconds. Integration vet, `make test lint smoke`, the real
  storage registration gate (2.807 seconds), and sweep rollback (1.507 seconds)
  passed. Evidence:
  `.local/verification/retention-dataset-removal-{regression,gate,vet,storage,sweep}.log`.
  Updated README, API/database/operator/retention docs, and release checklist.
  Next: exact-version dataset deletion and server scheduling. Metadata expiry and
  broader release gates remain open; R03 and v0.1 are incomplete.

### R03p: Replayable removed-dataset cleanup

- Added a bounded executor for explicitly removed, unreferenced registrations.
  It reuses exact-version confirmed-absence deletion after the two-minute grant
  grace. Batches accept 1–100 targets under 30 seconds; each storage call has five
  seconds. The pooled connection is released before I/O. Failed identities advance
  the cursor, disabled projects remain eligible, and acknowledgements are idempotent.
- PostgreSQL tests verify grace, exact identity, failure rotation, restart,
  concurrent replay through one pooled connection, cancelled acknowledgement,
  operator cleanup status, and invalid argument rejection. They failed before
  the executor existed and passed in 2.114 seconds after implementation.
- Real storage confirms deletion before injecting lost reply, then a fresh
  adapter replays exact-version absence. SHA-256 checks preserve referenced and
  unreferenced retained datasets, later same-key versions, and neighboring bytes;
  job input history survives and no delete marker is added. Gate passed in 1.930
  seconds. Full race-enabled store regressions passed in 86.262 seconds.
  Integration vet, `make test lint smoke`, and read-only review passed. Evidence:
  `.local/verification/retention-dataset-cleanup-{red,green,storage,regression,vet,gate}.log`.
- Updated README, API/database/operator/retention docs, and release checklist.
  This executor deletes only the registered version. Next: server scheduling.
  Unregistered dataset upload cleanup, metadata expiry, and broader release gates
  remain open; R03 and v0.1 are incomplete.

### R03q: Scheduled removed-dataset cleanup

- Added a fourth independent maintenance loop using the existing retention interval
  and batch flags. Operator removal already commits eligibility; each pass only
  resumes the bounded executor with its own cursor. It starts after listener/TLS
  validation, supports disabled projects, and is disabled by zero interval or
  missing storage. Shutdown cancels and joins it before pool closure. Logs expose
  stages/counts without backend identities or private diagnostics.
- The executable-server test failed before scheduling existed (8.014 seconds),
  then passed grace, failed deletion, restart, blocked-I/O cancellation, and log
  redaction. All four controlled retention domains passed together in 18.187
  seconds. The real server gate verifies disabled/unconfigured preservation,
  storage failure/restart, disabled-project reclamation, exact-version absence,
  and retained dataset/later-version bytes with no delete marker. All four real
  retention domains passed together in 25.997 seconds.
- Lease reaping, command submission/restart, configuration, actual HTTP/mTLS
  startup, and invalid worker TLS regressions passed in 4.720 seconds. Integration
  vet, `make test lint smoke`, and read-only review passed. Evidence:
  `.local/verification/retention-dataset-server-{red,green,storage,lifecycle,vet,gate}.log`.
  Updated README, operator/development guides, storage lifecycle contracts, and
  release checklist. Registered dataset removal now reclaims bytes automatically;
  unregistered dataset upload cleanup, metadata expiry, and broader release gates
  remain open. R03 and v0.1 are incomplete.

### R03r: Dataset upload orphan authority and publication fencing

- Migration `0030` seals old dataset declarations under the project orphan policy,
  freezing any registered exact version as a permanent exclusion. Eligibility uses
  the immutable declaration clock with a two-minute minimum age. A separate
  two-minute grace starts at sealing because old declarations may still receive
  replayed grants. Frozen policy, clocks, exclusion, and key authority are immutable;
  populated evidence prevents downgrade. No storage deletion or scheduling runs here.
- Registration and sealing share project -> upload locks with read-committed checks.
  Either a committed registration is protected or an earlier seal rejects late
  publication. Write-grant replay returns `DATASET_UPLOAD_EXPIRED`, including sealing
  during signing. Registered completion replay and admission remain available;
  explicit removal takes precedence. CLI grant-first recovery cannot resume a
  sealed session. These lifecycle changes are documented in API/operator guides.
- Tests failed before the foundation existed, then basic eligibility/replay and
  verification-race tests passed in 1.816 seconds. Actual lock/commit orders,
  stale-snapshot rejection, and migration preservation passed with HTTP expiry
  gates in 2.967/1.755 seconds. Concurrent bounded batches, short-policy floors,
  fresh/future/nonfinite clocks, and forged eligibility timestamps passed in 1.809
  seconds. Updated all downgrade chains and the migration count to 30.
- Full race-enabled store/API suites passed in 87.430/13.157 seconds. Existing real
  dataset completion and removed-dataset server cleanup passed in 4.725/9.085 seconds.
  Integration vet, `make test lint smoke`, and read-only review passed. Evidence:
  `.local/verification/retention-dataset-orphan-policy-{red,green,races,bounds,regression,storage,vet,gate}.log`.
  Updated README, retention/database/API/operator docs, and release checklist.
  Next: bounded dataset orphan inventory and exact-version deletion, then scheduling.
  Metadata expiry and broader release gates remain open; R03 and v0.1 are incomplete.

### R03s: Replayable dataset orphan inventory and exact-version deletion

- Migration `0031` persists opaque scan positions/revisions and immutable candidate
  versions. Candidate insertion independently requires an elapsed post-seal grace
  and excludes the frozen registered version; populated progress blocks downgrade.
  Upgrade preserves existing seals and registrations. Updated downgrade fixtures
  and the expected migration count to 31.
- `ReconcileDatasetOrphanCleanup` handles 1–100 sealed declarations within a
  30-second batch budget. Per key it lists one 16-entry page and attempts 16 pending
  exact-version deletions, with five-second storage deadlines and no retained
  database connection through I/O. Discovery and continuation commit under one
  revision CAS. Lost replies remain replayable; concurrent acknowledgements count
  once; failures rotate fairly even when inventory is unavailable. Finished scans
  repeat after one minute for late writes.
- Extracted the existing artifact page validator unchanged for both cleanup domains.
  Foreign keys, duplicate/invalid versions, malformed and stationary continuations
  cannot introduce deletion authority. Separate dataset evidence preserves the
  registered-version exclusion without changing artifact lifecycle behavior.
- Tests failed before the executor existed, then core dataset and artifact cleanup
  passed in 2.162 seconds. Race-enabled cleanup/migration tests passed in 4.668
  seconds, including single-connection execution, cancellation/restart, concurrent
  pages/acknowledgements, failure rotation, and direct protected-version rejection.
  Combined real dataset/artifact orphan storage gates passed in 3.646 seconds:
  deletion occurs before injected reply loss, a new adapter resumes persisted
  pagination, and late versions are reclaimed. Exact absence is verified while
  registered data, a fresh declaration, neighboring bytes, and delete markers stay
  intact. Full race-enabled store/API suites passed in 91.100/12.393 seconds.
  Integration vet and `make test lint smoke` passed; read-only review found no
  material blockers in the implementation, real storage test, or documentation.
- Updated README, retention/database/operator documentation, and release checklist.
  Evidence: `.local/verification/retention-dataset-orphan-executor-{red,green,races,storage,regression,vet,gate}.log`.
  Server scheduling is the next slice. Metadata expiry and broader release gates
  remain open; R03 and v0.1 are incomplete.

### R03t: Scheduled dataset orphan cleanup

- Added the fifth independent maintenance loop with separate project/upload cursors.
  Eligibility scans at most ten projects under a ten-second budget, sealing at most
  the configured batch per project, including disabled projects. Durable storage
  work keeps its independent 30-second budget even when eligibility fails. The
  executor's page/deletion limits, frozen exclusions, grant grace, retry rotation,
  and rescan interval remain unchanged.
- Server startup enables it only with configured storage and a nonzero retention
  interval, after listener/TLS validation. Shutdown cancels and joins it before
  closing the pool. Zero interval and missing storage perform no automatic sealing
  or cleanup. Logs expose stages/counts without backend identities or diagnostics.
- The executable-server test failed before wiring existed (6.836 seconds), then
  automatic sealing, post-seal grace, failure/restart, blocked-I/O cancellation,
  log redaction, and disabled-project cursor wrap passed in 7.299 seconds. All five
  controlled retention domains passed together in 24.012 seconds.
- All five real storage domains passed together in 39.550 seconds. The strengthened
  dataset gate passed in 14.910 seconds: unconfigured/disabled modes preserve bytes
  and catalogs; failed deletion and pagination survive restart; disabled projects
  still reclaim abandoned and late versions; exact absence is checked directly.
  Registered data, a fresh dataset, neighbors, and four real delete markers survive.
- Lifecycle/configuration, command restart, lease reaping, HTTP/mTLS startup,
  invalid worker TLS, and shutdown gates passed in 4.868 seconds. Integration vet
  and `make test lint smoke` passed. Read-only review found no material blockers.
  Evidence: `.local/verification/retention-dataset-orphan-server-{red,green,controlled,storage,storage-final,lifecycle,vet,gate}.log`.
  Updated README, retention/database/operator docs, and release checklist. Metadata
  expiry and broader release gates remain open; R03 and v0.1 are incomplete.

### Verification repair: Journal fixture process-gate deadlock

- The R03u quality gate exposed an existing nested reader acquisition in the
  input-staging journal test. A live process stack sample showed its second
  `Fixture::new` blocked behind the process-death test's queued writer while the
  first fixture still held a reader. This was a test-fixture deadlock, not slow
  storage or a worker runtime change. Preserved the sample before stopping only
  the confirmed deadlocked test process.
- The first fixture's reader now covers both fixtures for their entire lifetime, retaining
  subprocess exclusion without recursive read acquisition. Five bounded journal
  suite runs with 34 threads each passed: 33 tests plus one subprocess-only ignored
  fixture per run; the final fixture-sharing version passed in
  1.74/1.42/1.53/1.45/1.33 seconds. The full repository test target, final lint
  (without suppressions), smoke, and read-only review passed. Evidence:
  `.local/verification/journal-process-gate-stress-final.log` and
  `.local/verification/retention-job-terminal-clock-journal-sample.log`.

### R03u: Database-owned terminal job retention clocks

- Migration `0032` adds finite, immutable `jobs.terminal_at` and a partial
  project/time/ID index. PostgreSQL stamps the first terminal transition after row
  locking, including queued cancellation and direct terminal inserts. Caller clocks
  cannot backdate eligibility. Live jobs and automatic retry wait remain NULL;
  replay and unrelated maintenance cannot move a terminal clock.
- Legacy history does not always prove terminalization time. Backfill uses the
  later of upgrade time and finite job/event/attempt evidence, deliberately delaying
  reclamation of ambiguous rows. Live execution authority and accepted evidence
  remain intact. A legacy-terminal upgrade test exposed PostgreSQL's pending
  deferred-trigger DDL restriction; the migration now runs existing job checks
  immediately during backfill and restores deferred behavior before later DDL.
  Updated downgrade chains and migration count to 32.
- Tests failed on the missing clock, then focused clock/migration preservation
  passed in 3.280 seconds. Real row-lock waits, completion/cancellation replay,
  retry wait, fail-fast, lease/phase reaping, takeover, and rollback gates passed
  in 10.324 seconds. Final clock tests, including forged nonfinite terminal
  insertion and an upgraded live job completing successfully, passed in 5.759
  seconds. Full race-enabled store/API suites passed in 98.559/14.538 seconds.
- Integration vet, the full repository test target, final lint/smoke, and read-only
  review passed. The quality gate's existing Rust fixture deadlock was diagnosed
  and repaired in a separate commit above; its initial/final logs retain the
  failed and successful verification stages. Evidence:
  `.local/verification/retention-job-terminal-clock-{red,green,paths,final,regression,vet,gate,gate-final,lint-smoke-final}.log`.
- Added `docs/job-metadata-retention.md` documenting the clock, conservative upgrade,
  and the remaining compact-authority/replay/sweep/input/artifact constraints.
  Updated README, database/retention docs, and release checklist. This foundation
  does not expire, compact, or hide payloads. Expiry contracts, payload reclamation,
  scheduling, and broader release gates remain open; R03 and v0.1 are incomplete.

### R03v: Frozen metadata eligibility and new-retry fencing

- Migration `0033` adds immutable metadata eligibility seals for standalone jobs
  and whole sweeps. PostgreSQL validates project ownership, complete terminal sweep
  membership, terminal age, and acknowledged deletion of every verified artifact.
  The effective policy is `max(jobSeconds,86400)`; the documented retry horizon is
  24 hours after terminalization. The youngest sweep child controls its clock.
  Custom artifact periods and pending storage deletion conservatively defer sealing.
- The trusted `SealJobMetadataExpiry` action serializes with lifecycle/policy
  transitions and returns the same frozen authority across concurrency, policy
  changes, and restart. Direct parent-job/parent-sweep inserts and new membership
  in a sealed sweep are fenced. New sweep retry keys receive authenticated
  `410 METADATA_EXPIRED`; previously admitted retry results remain replayable.
  Populated seals refuse downgrade so older binaries cannot recreate work from
  retained payloads. Updated actual downgrade/upgrade fixtures and migration count.
- Review found two concrete direct-writer failures. A pinned repeatable-read
  snapshot admitted lineage after another connection committed its seal; dependency
  writes now require READ COMMITTED. A deliberately shared job/sweep UUID caused
  incorrect seal replay and eligibility; typed `(scope_kind,scope_id)` identity
  now participates in every lookup/fence. Both regressions failed before their
  fixes and pass afterward. Final read-only review found no material blockers.
- Focused final store/API paths passed in 11.533/1.928 seconds. Coverage includes
  live work and retry-horizon exclusion, youngest sweep child, artifact obligations,
  trusted clocks, immutable policy, concurrent seal replay, SQL lineage/membership
  fencing, stale snapshots, UUID namespaces, project isolation, downgrade refusal,
  actual upgrades, and scoped HTTP errors without new idempotency claims.
  Full final race-enabled store/API suites passed in 106.138/15.210 seconds.
  Integration vet, `make test lint smoke`, and `git diff --check` passed.
- Updated README, metadata/database/retention/API docs, and release checklist.
  Evidence: `.local/verification/retention-metadata-seal-{red,green,paths,snapshot-red,namespace-red,final,regression-final,vet-final,gate-final}.log`.
  Sealing currently has no automatic caller and reclaims no payloads or input
  references. General expired read/replay contracts, physical compaction, scheduling,
  and the broader release gates remain open. R03 and v0.1 are incomplete.

### R03w: Scoped metadata expiry reads and retained-key recovery

- Public job/sweep inspection, attempt/event/log histories, artifacts, and
  cancellation now honor durable metadata seals. Owned expired identities return
  `410 METADATA_EXPIRED`; foreign identities remain `404`. Matching original
  job/sweep keys and expired retry-result replays return expiry without admitting
  work. Changed hashes still conflict first. A live retry result remains replayable
  after source expiry. Typed job/sweep references preserve separate UUID namespaces.
- Multi-query histories check expiry and fetch payloads in one repeatable-read
  snapshot. Download handlers recheck metadata after signing and reauthorization,
  alongside existing artifact expiry. Listings exclude expired rows and resume
  past expired cursor anchors. Existing buffered JSON/CSV exports emit no output
  when inspection returns expiry.
- Tests first failed on missing expiry checks, then focused store/API paths passed
  in 4.142/2.610 seconds. Added deterministic log-read overlap with sealing and
  catalog deletion, namespace isolation, cursor-anchor expiry, retained-key counts,
  unchanged registry/signer counts, and real HTTP/CLI error/output coverage.
  Full final race-enabled PostgreSQL store/API suites passed in 110.167/12.824
  seconds. Integration vet, `make test lint smoke`, and read-only review passed.
- Updated metadata/API/history/listing/database/retention docs, README, and release
  checklist. Evidence:
  `.local/verification/retention-metadata-reads-{red,green,paths,final,regression,vet,gate}.log`.
  Seals still have no automatic caller and reclaim no payloads or input references.
  Next work must fence late worker payload writes/replays before physical compaction,
  then schedule bounded maintenance. R03 and the broader v0.1 release remain open.

### R03x: Worker completion replay after metadata expiry

- Matching completion replay now returns `ALREADY_TERMINAL` and the saved attempt
  state after standalone/whole-sweep expiry, without selecting the manifest bytes.
  Completion UUID/digest conflicts still precede expiry. Original worker credential
  and authority checks remain mandatory. Replay preserves accepted identity,
  event counts, and released/quarantined physical capacity. Assignment replay
  already rejects terminal attempts before parsing specs or loading inputs.
- New tests first reproduced accepted/payload-bearing replay after expiry. Focused
  final store/RPC checks passed in 4.806/2.328 seconds, including success, cancellation,
  failure with pending cleanup, altered evidence, revoked/forged authority, terminal
  acquisition recovery, and a confirmed seal-transaction lock wait. Real mTLS
  recovery returns the existing terminal wire response without storage calls.
- Full race-enabled PostgreSQL store/API/worker RPC suites passed in
  187.706/17.107/23.047 seconds. Integration vet, final `make test lint smoke`,
  `git diff --check`, and read-only review passed. The first repository gate failed
  because the sandbox denied local listener binds; the authorized rerun passed.
  Rust already validates and journals manifest-free terminal responses, and cached
  definitive replies avoid another RPC. No Rust or protocol change was needed.
- Updated completion, worker recovery, metadata retention, and release docs.
  Evidence: `.local/verification/retention-metadata-completion-{red,green,rpc,final,regression,vet,gate,gate-final}.log`.
  This enables later payload reclamation; it does not reclaim data itself. Physical
  compaction with late-write guards, reference release, and automatic scheduling
  remain the next R03 work. Broader v0.1 release gates remain open.

### R03y: Bounded metadata payload compaction

- Added migration `0034` with immutable per-job and typed scope completion
  receipts. Database guards allow only sealed payload clearing, reject late
  writes and stale-snapshot bypasses, preserve accepted/completion manifest
  equality at commit, and refuse downgrade once any metadata seal exists.
- Added trusted `CompactJobMetadata`: at most 100 variable history rows per
  transaction plus fixed spec/accepted-manifest/input work. Calls resume committed
  progress across connections; the final child clears the sweep template and
  records scope completion. Every payload copy is cleared while identities,
  hashes, outcomes, lineage, upload/artifact targets, and cleanup authority remain.
  Input release preserves independently admitted live retry bindings. This is
  logical payload reclamation; PostgreSQL MVCC and vacuum govern space reuse.
- Moved phase/upload spec parsing after saved-hash and terminal checks so worker
  recovery tolerates cleared specs without weakening conflict detection. Public
  HTTP/CLI and mTLS tests now exercise their existing expiry contracts after
  actual compaction. Updated rollback fixtures and populated upgrade coverage.
- Tests first reproduced late writes to sealed payloads and the missing compactor.
  Added bounded resumption, concurrent callers, rollback on receipt failure,
  canonical-copy rejection, live retry dataset protection, namespace isolation,
  deterministic writer/seal overlap, and safe upgrade/downgrade coverage.
- Automatic metadata sealing/compaction scheduling remains the next R03 slice.
  R03 and the broader v0.1 release remain incomplete.
- Full race-enabled PostgreSQL store/API/worker RPC suites passed in
  125.551/20.005/28.491 seconds. Integration vet, `make test lint smoke`,
  `git diff --check`, and read-only review passed. Updated metadata, database,
  completion, phase/upload, retention, README, and release-checklist docs.
  Evidence: `.local/verification/retention-metadata-compaction-{red,guards,api-red,green,paths,guards-final,final,public,regression,vet,gate}.log`.

### R03z: Bounded metadata maintenance discovery

- Added a trusted UUID-paged scan over 1–100 job identities. Eligibility joins
  happen after page materialization, retaining cursor progress through live,
  recent, sealed, and compacted rows. Disabled projects remain visible.
- Discovery proposes sealing only once per sweep and reports pending job/scope
  compaction independently. Policy and retry-floor hints do not bypass the
  existing transaction-time seal/artifact gates. Four-second query cancellation
  bounds discovery independently of subsequent maintenance actions.
- The new tests first failed because discovery was missing, then passed in
  2.248 seconds. They verify one-row cursor continuation, disabled projects,
  live/recent protection, the retry floor, pending/finished compaction, whole-sweep
  representation, policy-extension fencing, and input bounds. Automatic server
  maintenance remains the next slice; R03 and v0.1 remain open.
- Full race-enabled store regression passed in 108.197 seconds; integration vet,
  `make test lint smoke`, and diff checks passed. Reviewed the bounded query and
  advisory eligibility contract. Evidence:
  `.local/verification/retention-metadata-maintenance-discovery-{red,green,regression,vet,gate}.log`.

### R03aa: Automatic metadata maintenance

- Added a server metadata loop under the existing configured-storage and positive
  retention-interval gate. It starts after valid listener/storage setup and joins
  shutdown after cancellation, before the shared pool closes. Disabled projects
  retain eligibility; unconfigured storage and `--retention-interval 0s` do nothing.
- Sealing and compaction scan independently with stable UUID cursors. Each page
  examines at most the configured batch, advancing only through visited rows.
  Ineligible and failed rows cannot pin later work. Sealing has ten seconds per
  pass and persisted compaction its own 30 seconds; existing transaction and
  100-history-row compaction limits remain. Database progress survives process
  restart, while cursors safely restart from the beginning.
- Controlled tests first failed on the missing loop. Final controlled paths passed
  in 10.194 seconds, including partial-batch restart, disabled/unconfigured modes,
  disabled projects, live work, failure/wrap, private logs, cancellation in a
  confirmed advisory wait, youngest sweep child, and admitted retry independence.
- Real storage verifies metadata waits for artifact deletion acknowledgement,
  compacts after restart, retains cleanup authority, and preserves registered
  dataset bytes. All six scheduled retention domains passed together against real
  versioned storage in 43.138 seconds. Read-only review found no blockers.
  Evidence: `.local/verification/retention-metadata-server-{red,green,controlled,storage,storage-all}.log`.
- Full race-enabled server regression passed in 173.787 seconds; integration vet,
  `make test lint smoke`, diff checks, and read-only review passed. Updated metadata,
  retention, completion, running, README, and release-checklist documentation.
  Additional evidence: `.local/verification/retention-metadata-server-{regression,vet,gate}.log`.
- Reconciled R03 against §13.5: policy defaults match code and migration `0024`;
  operator policy configuration, reference/tombstone authority, exact-version
  deletion, multipart abort, registered-dataset preservation, and completed-job
  metadata cleanup have verified implementations. All six scheduled domains pass
  real storage tests. R03 is complete within the release checklist; dedicated-Linux
  fault validation remains R05. R04 platform metrics is the next implementation
  item. The full v0.1 goal remains active and incomplete.

### R04a: Optional Prometheus listener and runtime metrics

- Added disabled-by-default `--metrics-listen` with literal IPv4/IPv6 loopback
  validation. Cluster-wide metrics use a separate trusted-host boundary because
  project tokens cannot authorize access to other projects' aggregate state.
  Binding fails before any listener advertisement; shutdown closes all listeners
  under the existing shared deadline, including forced closure of active requests.
- Each server owns an isolated Prometheus registry with Go/runtime process metrics
  and `dispatch_server_start_time_seconds`. No job, attempt, project, worker,
  request, or storage identifiers are labels. One scrape may collect at a time;
  HTTP responses time out after two seconds. The collector retains its slot until
  gathering finishes, so future database collectors need their own query deadline.
- Added the official `client_golang` v1.25.0 dependency and its required module
  updates, including protobuf runtime v1.36.12 and Go networking/system packages.
  Generated protocol files and generator pins remain unchanged. Cross-language
  assignment, multipart, completion digest, and rejection parity checks passed.
- Tests first failed on missing configuration/registry and then on unavailable
  listener startup and bind-failure behavior. The startup harness uses a bounded
  context so a missing implementation cannot hang the test. Verified real HTTP
  scrapes and shutdown, independent registries, private-label exclusion, loopback
  validation, overlapping scrape rejection, response timeout, and forced shutdown.
- Updated platform metrics, running, README, and release-checklist documentation.
  R04 remains open for durable state gauges, operation latency/lifecycle/transfer/
  log measurements, and limit/audit reconciliation. These runtime metrics do not
  measure worker CPU/memory utilization or user-provided research outputs.
  Evidence: `.local/verification/platform-metrics-endpoint-{red,green,paths}.log`
  and `platform-metrics-listener-{red-final,green}.log` in the same directory.
- Full race-enabled PostgreSQL store, admission, API, worker RPC, and server
  suites passed in 120.925, 2.047, 13.399, 19.522, and 176.398 seconds. Integration
  vet, `make test lint smoke`, diff checks, and read-only review passed.
  Evidence: `.local/verification/platform-metrics-endpoint-{regression,vet,gate}.log`.

### R04b: Durable platform state gauges

- Connected the opt-in listener to a read-only PostgreSQL snapshot for queued and
  retry-wait jobs, four active attempt phases, six recorded worker states, health
  flags, capacity/reservations, expired leases awaiting reaping, and execution
  cleanup pending. Fixed enum series emit explicit zeros as states disappear.
  No job/project/host identifiers or user labels are exported.
- One aggregate statement observes consistent committed state without scheduler
  row locks. Disabled-project backlog stays visible; shared hosts count once.
  Active and quarantined reservations remain occupied until released. Advertised
  inventory includes offline hosts and can fall below older reservations; these
  totals are not schedulable headroom or observed CPU/memory utilization.
- Pool acquisition, transaction setup, query, result decoding, commit, and rollback
  share a 1.5-second context deadline; PostgreSQL also applies a 1.25-second SQL
  timeout. Review caught the general rollback helper's longer cleanup budget;
  this collector uses its remaining deadline instead. Server cancellation also
  cancels collection. Failed snapshots fail the scrape with a generic error,
  preventing partial/stale state and private database errors from being published.
- Tests first failed on the missing snapshot/collector and then missing durable
  values from the real listener. Verified queued cancellation, phase progression,
  lease expiry and retry, quarantine/release, capacity reduction, disabled
  projects, shared memberships, recorded health, empty clusters, uncommitted
  changes, row-lock independence, database-enforced timeout, exhausted pools,
  cancellation, byte units, finite labels, zero refresh, and safe scrape errors.
  The actual listener recovers after a blocked SQL scrape. No migrations or
  scheduler lifecycle writes were added.
- Updated metrics/operator docs, README, and the release checklist. Latency,
  lifecycle counters, transfers, log gaps, storage cleanup backlog, actual host
  CPU/memory monitoring, and rate/audit reconciliation remain open within R04.
  Evidence: `.local/verification/platform-state-{red-final,green-final,paths,paths-final,deadline-final}.log`,
  `platform-collector-{red,green}.log`, and
  `platform-state-listener-{red,green}.log` in the same directory.
- Full race-enabled store/telemetry/server regressions passed in
  118.068/3.583/179.565 seconds. After the rollback deadline correction, all
  snapshot and real listener paths passed in 5.444/3.185 seconds. The repository
  `make test lint smoke` gate passed; final integration vet, `make lint smoke`,
  and diff checks passed after that correction. Reviewed snapshot consistency,
  capacity accounting, cancellation, fixed labels, and error privacy.
  Evidence: `.local/verification/platform-state-{regression,gate,vet,final-gate,final-vet}.log`.

### R04c: Acquisition and renewal RPC latency

- Added `dispatch_worker_rpc_duration_seconds` with fixed millisecond-to-ten-second
  buckets and bounded `operation`/gRPC `code` labels. Only acquisition and batched
  renewal calls are recorded; arbitrary paths and invalid numeric status values
  cannot expand cardinality. Counts include replays, no work, typed rejections,
  validation/authentication failures, and completed deadline failures. A successful
  transport status is not proof of assignment or accepted renewal.
- Added an optional observation callback around the existing worker authentication
  interceptor. It receives only method/status/elapsed time and cannot substitute
  the handler, context, or response. Existing constructors remain valid; ambiguous
  multiple observers are rejected. Certificate checks, capacity lanes, timeouts,
  request identity binding, and service behavior remain in the same order.
- The serve command shares one per-server registry between worker observations
  and the loopback scraper. Disabled metrics skip observation; restart clears
  histograms while durable gauges reconstruct PostgreSQL state. Elapsed time uses
  Go's monotonic clock and covers authentication/service handling, including grant
  signing, but excludes TLS/encoding/network time and subsequent worker staging.
- Tests first failed on the missing observer method, then missing constructor
  support, then missing command-level observations. Histogram tests verify exact
  bucket/count/sum values, concurrent updates, label limits, and isolated registries.
  Real mTLS tests verify assignment/no-work/replay counts, permission denial,
  successful renewal, typed fencing, and live revocation. A renewal blocked on an
  attempt row records `DeadlineExceeded` while retaining neither an extended
  lease nor a failed request row. Command tests verify actual scrape values and
  histogram reset across restart.
- Added operator documentation for labels, buckets, measurement boundaries, and
  an approximate p95 query with sample-volume/precision limits. Updated README and
  the release checklist. Queue-wait latency, lifecycle/outcome counters, transfers,
  log gaps, storage cleanup backlog, actual host CPU/memory monitoring, and
  request-rate/audit reconciliation remain open within R04.
  Evidence: `.local/verification/platform-rpc-{red,green,mtls-red,mtls-green,deadline,listener-red,listener-green,observer-config}.log`.
- Full race-enabled telemetry, worker API, and server suites passed in
  3.443/18.310/176.992 seconds. Integration vet, `make test lint smoke`, the
  observer-configuration test, and diff checks passed. Review verified the existing
  authentication/capacity/identity/handler body is byte-identical after extraction;
  observation preserves responses/errors and cannot introduce unbounded labels.
  Additional evidence: `.local/verification/platform-rpc-{regression,vet,gate}.log`.

### R04d: Queue wait for committed assignments

- Added `dispatch_queue_wait_seconds` with fixed millisecond-to-day buckets and
  only `kind=initial/retry` labels. Wait runs from current attempt eligibility to
  the fresh database assignment clock after ownership/accounting locks. Automatic
  retry backoff and previous execution are excluded; quota, placement, project
  enablement, polling, and capacity delays after eligibility remain included.
  Manual retries create fresh jobs and therefore begin with `initial` again.
- Acquisition returns observation metadata only after a new assignment commit
  succeeds. Concurrent same-request calls, no-work polls, fenced authority,
  inventory recovery, and rollbacks cannot add duplicate samples. SQL epoch
  arithmetic avoids Go duration saturation for old finite eligibility timestamps;
  the clock query replaces the existing fresh-clock read without another round trip.
  Ownership, reservations, request identity, leases, and wire contracts are unchanged.
- An optional service callback records before input-grant signing, preserving the
  sample if signing fails after assignment commit. The serve command shares its
  per-server registry with the scraper; disabled monitoring retains no samples.
  Counts reset at restart and are not rebuilt from replays/history. A crash or
  uncertain commit reply before observation can lose a sample, so these are
  operational histograms rather than durable accounting.
- Tests first failed on missing store metadata, then the missing histogram and
  service constructor. The corrected command test also failed with observation
  wiring deliberately removed, then passed after restoration. Tests verify
  sixteen concurrent same-request acquisitions produce one observation marker,
  assignment-clock agreement, empty queues, rollback, retry backoff exclusion,
  generation-two assignment/replay, year-1000 finite eligibility, invalid samples,
  signing failure, inventory recovery, real mTLS traffic, and listener restart.
- Verification exposed two test assumptions: the soft-scratch fixture used an
  incorrect flag name, and a client deadline can reach the server as either
  `Canceled` or `DeadlineExceeded`. Corrected the flag and accepted either server
  status while still requiring client `DeadlineExceeded`, an unchanged lease,
  and no failed renewal request row. Production status handling is unchanged.
- Updated operator docs, README, and the release checklist with measurement and
  loss/reset boundaries. Removed HTTP latency from the mandatory metrics gap:
  §14.3 requires assignment/renewal latency and queue wait; §18 requires request
  limits and audits, but neither requires a separate HTTP latency histogram.
  Lifecycle/outcome counters, transfers, log gaps, storage cleanup backlog,
  actual host CPU/memory monitoring, and request-limit/audit reconciliation remain
  open in R04. The complete v0.1 release goal remains open.
  Evidence: `.local/verification/platform-queue-wait-{red,green}.log`,
  `platform-queue-histogram-{red,green}.log`,
  `platform-queue-service-{red,green}.log`,
  `platform-queue-listener-red-final.log`, and `platform-queue-paths-final.log`.
  The first listener/path attempts failed on the fixture issues above and are
  not feature red-test evidence. Corrected focused store/API/server checks passed
  in 2.379/2.155/1.861 seconds; telemetry tests passed in 3.435 seconds.
- Full race-enabled store, telemetry, worker API, and server suites passed in
  130.179/3.384/21.369/179.087 seconds. Integration vet, `make test lint smoke`,
  and diff checks passed. Review verified fresh locked eligibility, post-commit
  marking, pre-signing observation, finite labels/values, parameterized SQL,
  unchanged execution authority, and bounded histogram storage. No dependencies,
  migrations, or protocol changes were added.
  Evidence: `.local/verification/platform-queue-{regression,gate,vet}.log`.

### R04e: Stale worker rejection counters

- Added `dispatch_worker_stale_rejections_total` with eleven fixed operations and
  three reasons: `attempt_fenced`, `session_fenced`, and `stale_heartbeat`.
  Counts inspect typed fencing responses as well as stable protocol errors;
  gRPC `OK` alone does not establish acceptance. Fenced renewal members count
  individually, while an error rejecting the whole session/batch counts once.
  Repeated stale calls count repeatedly; these are not unique-job counters.
- Added an explicit server observer bundle while preserving the existing
  constructor and its zero/one latency-observer behavior. The result callback
  runs after authentication and the handler return. Compared the complete
  capacity/authentication/identity/handler body with the preceding commit and
  verified it is unchanged. No store transitions, schemas, or wire contracts
  changed. The serve command shares the metrics registry with both observers.
- Classification accepts only known method, typed response, status code, and
  exact protocol-reason combinations. Request identities and arbitrary paths,
  messages, storage diagnostics, or signed URLs cannot create labels. Accepted
  or already-terminal replays, stop requests, heartbeat stop commands, conflicts,
  malformed input, revocation/authentication failures, storage errors, and
  deadlines do not count as stale. Disabled monitoring skips observation, and
  restart resets counters without reconstructing rejection history.
- Tests first failed on the missing collector, then the missing observer bundle,
  then the missing command-level observations. Verified mixed renewal outcomes,
  typed phase/log/completion/acquisition fencing, upload fencing errors, session
  fencing, stale heartbeat errors, nil/mismatched responses, invalid error-code
  combinations, bounded labels, concurrent updates, and independent registries.
  Real mTLS tests establish expired authority, completion rejection, takeover,
  old-session rejection, and revocation exclusion. The actual listener observes
  a stale heartbeat and clears its counters on restart.
- Corrected a fixture assumption before the final listener red test: a new
  request at the same heartbeat sequence is a conflict; an older sequence is
  stale. The corrected fixture first accepts sequence two and then rejects one.
  Production heartbeat behavior is unchanged. Updated metrics/operator docs,
  README, and the release checklist. Expired-attempt/retry lifecycle counters,
  transfer/log-gap/storage-cleanup measurements, actual CPU/memory monitoring,
  and request-limit/audit reconciliation remain open in R04.
  Evidence: `.local/verification/platform-stale-{red,green,mtls-red,mtls-green,listener-red-final,paths-green}.log`.
  Telemetry unit/race checks passed in 3.345 seconds; combined API/listener checks
  passed in 5.114/3.328 seconds. The earlier listener-red log stopped on the
  fixture conflict and does not prove the missing observation path.
- Full race-enabled telemetry, worker API, and server suites passed in
  3.296/21.159/178.852 seconds. Integration vet, `make test lint smoke`, and
  diff checks passed. Review verified label bounds, status/typed-result
  classification, batch counting, authentication preservation, unchanged wire
  responses, no storage I/O or lifecycle writes, and reset/disabled behavior.
  Evidence: `.local/verification/platform-stale-{regression,gate,vet}.log`.

### R04f: Durable attempt, retry, and lease-expiry totals

- Migration `0035` adds fixed kind/reason keys and nonnegative bigint totals,
  bounded to nineteen rows. Attempt completion and shared session-recovery/reaper
  fencing increment totals inside their existing state transition transaction.
  Counts survive disabled monitoring, restart, uncertain commit replies, and
  metadata compaction without scanning historical attempts/events per scrape.
  Existing live/terminal ownership and immutable result evidence are unchanged.
- Added finished-attempt totals by reason (`NONE` means success), automatic retry
  scheduling totals for the three supported retry classes, and reaped lease-expiry
  totals classified by final outcome reason. A retry can be scheduled without
  later execution; cancellation does not subtract that decision. Manual retries
  create fresh jobs. Phase-only expiry and approved takeover of a live lease can
  finish attempts without being lease expiry; both-expired authority records lease
  expiry even when an earlier phase deadline determines its timeout reason.
- Counter writes precede completion's final fresh authority clock. Regression
  tests block the new counter write until after lease expiry and prove no result,
  references, or lifecycle counts survive. Concurrent identical completion and
  reaper calls count once, accepted replays add nothing, and injected event
  failures roll back both lifecycle state and totals. No acquisition, renewal,
  phase, cleanup, or protocol behavior changed.
- Extended the existing bounded read-only platform snapshot with fixed-size
  totals and the migration installation clock. Prometheus emits nineteen bounded
  counter series plus the epoch gauge, including explicit zeros. Scrape failure
  still fails the whole snapshot, and uncommitted counter rows stay invisible
  without blocking readers. Histograms/stale-rejection counters remain ephemeral;
  these lifecycle totals are PostgreSQL state.
- Upgrade starts totals at zero without inventing prior counts from incomplete
  history. Downgrade discards operational totals only; re-upgrade starts a fresh
  epoch while preserving active/terminal authority. Updated rollback fixture
  chaining, the schema-eight upgrade fixture, and the expected migration count.
  The first broader path run caught the stale 34-migration assertion; correcting
  it to 35 leaves concurrent migration/drift checks intact.
- Tests cover success, retryable/permanent failure, sixteen-way completion replay,
  eight-way reaping, cancellation, retry exhaustion, phase/lease ordering, live
  takeover/replay, event rollback, expiry behind reference/counter locks, metadata
  reclamation, finite keys/labels, negative-count rejection, snapshot isolation,
  populated downgrade/upgrade, and active/terminal replay preservation. The real
  server reaps before listening with monitoring disabled, then two monitored
  starts expose the same durable totals without double counting.
- Updated metrics/operator docs, database docs, README, and the release checklist.
  Transfer/log-gap/storage-cleanup measurements, actual CPU/memory monitoring,
  and request-limit/audit reconciliation remain open within R04. The full v0.1
  release goal remains open.
  Evidence: `.local/verification/platform-lifecycle-{red,green,collector-red,collector-green,paths,paths-final}.log`.
  Initial store checks passed in 5.526 seconds, telemetry in 3.454 seconds, and
  corrected store/server paths in 15.648/2.027 seconds.
- Full race-enabled store, telemetry, worker API, and server suites passed in
  151.160/4.348/24.572/187.881 seconds. Integration vet, `make test lint smoke`,
  and diff checks passed. Review verified both terminal transition writers,
  post-lock classification, pre-publication counter writes, transactional replay
  semantics, schema/collector label bounds, bounded reads, rollback/upgrade
  fixtures, and preserved authority/cleanup behavior.
  Evidence: `.local/verification/platform-lifecycle-{regression,gate,vet}.log`.

### R04g: Cleanup backlog metrics

- Added nine fixed gauge series: five classes of durable pending exact-version
  deletion/backend abort targets, three classes of due sealed-key inventories,
  and unfinished metadata compaction scopes. Whole sweeps count once. Counts
  share the existing read-only platform snapshot and scrape deadlines, without
  storage I/O, lifecycle writes, new migrations, or changed cleanup authority.
- Pending targets include admitted artifact/dataset grant grace and failed or
  uncertain acknowledgements. Inventory keys are separate from discovered
  versions/uploads and exclude dataset post-seal grace. Protected versions,
  registered datasets, live metadata, and unadmitted retention candidates do not
  become targets. Counts retain disabled-project work and reconstruct committed
  progress after restart. Unknown identities cannot become metric labels.
- Focused race-enabled store checks passed in 7.762 seconds and telemetry checks
  in 3.458 seconds, covering grace, failure/retry, confirmed acknowledgement,
  discovery/rescan, protected versions, uncommitted acknowledgements, durable
  progress, partial/final compaction, and fixed/zero series. Red checks exposed
  the missing fields and snapshot counts before implementation.
  Evidence: `.local/verification/platform-cleanup-{red,store-red,store-green,collector-green}.log`.
- Added actual listener checks for all cleanup series and whole-scrape failure
  and recovery behind a blocked cleanup table. These and the full affected
  regressions remain unverified: the listener-path build ran out of local disk,
  and the subsequent disposable database readiness command stalled with Docker
  unresponsive. Cleared only regenerable project build caches to restore space;
  stopped the hung test clients. The disposable `dispatch-store-test-75246`
  container may need removal when Docker responds again. At that stage, no final
  verification or commit was claimed for this slice.
  Evidence: `.local/verification/platform-cleanup-{paths,regression,gate}.log`.
- After space recovery, `make test lint smoke`, integration-tagged vet for the
  affected packages, and diff checks passed. Docker-backed listener execution
  and full affected regressions still require a responsive daemon; this slice
  remains uncommitted until those gates pass.
  Evidence: `.local/verification/platform-cleanup-{gate,vet}.log`.
- Follow-up verification linked the race-enabled integration test binaries for
  store, telemetry, and server successfully with `-run '^$'`; no integration
  tests ran in that check. This confirms the linker-space failure is resolved.
  A bounded read-only Docker request still timed out after ten seconds. The
  active context is the local Docker Desktop socket, so final runtime gates
  remain blocked by the unresponsive daemon, pending restart approval.
  Evidence: `.local/verification/platform-cleanup-integration-build.log`.
- Completed the cleanup-metrics database/server gate using the already installed
  PostgreSQL 17.9 on Darwin arm64. Each run used a fresh temporary cluster and
  private Unix socket, with TCP disabled and fsync enabled; existing database
  services and Docker were untouched. Test fixture environment was cleared so
  no configured external storage or VM could be selected. Both temporary clusters
  stopped cleanly and were removed.
- Focused race-enabled store/telemetry/server paths passed in 6.066/1.416/4.642
  seconds, including the actual listener's cleanup-table timeout, whole-scrape
  failure, and recovery. Full store and telemetry regressions passed in
  88.348/3.367 seconds. The server regression passed in 55.068 seconds with 32
  Docker/Linux runtime tests explicitly excluded; unconfigured real-storage/VM
  fixtures also self-skip. The initial selection missed a Docker-backed
  publication helper and failed on the known daemon outage, preserved in the
  earlier server log. The final scope log enumerates every exclusion.
  Evidence: `.local/verification/platform-cleanup-native-{paths,regression,server-regression,server-final,server-final-scope}.log`.
- Review checked count units, grace and protected-data boundaries, committed
  snapshot semantics, fixed/private labels, shared query deadlines, empty counts,
  and unchanged cleanup/execution authority. Existing unit/lint/smoke/vet gates
  remain valid because only verification documentation changed after those runs.
  The default Docker database fixture remains pinned to PostgreSQL 17.11; this
  native 17.9 gate does not claim a full Docker-runtime/storage regression or
  close R05. Transfer/log-gap and actual CPU/memory metrics remain open in R04,
  along with request-limit/audit reconciliation. The full v0.1 goal remains open.

### R04h — Retained log-gap and completeness gauges (2026-10-12)

- Added `dispatch_log_gap_records{stream=stdout/stderr}` and
  `dispatch_log_finished_attempts{status=complete/incomplete/unreported}` to the
  optional loopback Prometheus listener. All five series emit explicit zeros;
  arbitrary stream/status keys cannot become labels. No migration, storage I/O,
  or execution-authority write was added.
- Registered live segments supply known missing sequence positions. An accepted
  completion's summary replaces those counts, covering registered loss plus
  final-only/all-dropped gaps without double counting. Completion validation
  already enforces coverage of registered gaps. Rejected reports and exact
  replay do not inflate evidence. PostgreSQL numeric arithmetic prevents bigint
  overflow across attempts before floating-point export.
- Finished attempts without an accepted completeness claim remain `unreported`;
  worker loss cannot imply complete logs or establish the unknown tail's size.
  These are retained-evidence gauges, not lifetime loss counters. Committed
  metadata expiry excludes a standalone job or entire sweep before compaction;
  object deletion and disabled projects do not erase log evidence by themselves.
  The [metric contract](../guides/platform-metrics.md#retained-log-evidence) documents units,
  missing evidence, legacy fallback, expiry, and floating-point precision limits.
- The initial collector test failed because the gauge family was absent. After
  implementation, collector checks passed in 3.357 seconds. Focused race-enabled
  native PostgreSQL store tests passed in 2.304 seconds. They exercise production
  segment/completion/reaper/retention operations with catalog-only artifact
  verifiers; they do not claim physical storage transfer verification.
  Evidence: `.local/verification/platform-log-{red,collector-green,focused}.log`.
- Focused database/collector/actual-listener paths passed in 2.261/1.297/5.557
  seconds. The listener emits all five series, fails the whole scrape within the
  existing budget behind an exclusive log-table lock, emits no partial/stale
  platform state, and recovers after release. Full store/telemetry regressions
  passed in 99.993/3.380 seconds, including committed/uncommitted whole-sweep
  expiry and partial-compaction coverage. Server regression passed in 58.829
  seconds; 32 Docker/Linux tests were explicitly excluded from 78 listed tests.
  Unconfigured real-storage/VM fixtures also self-skip.
  Evidence: `.local/verification/platform-log-{paths,regression,server,server-scope}.log`.
- Each native gate used a fresh PostgreSQL 17.9 cluster on Darwin arm64 with a
  private Unix socket, TCP disabled, fsync enabled, and inherited test-fixture
  configuration cleared. Clusters stopped cleanly and were removed. The normal
  Docker fixture remains pinned to PostgreSQL 17.11. A bounded read-only Docker
  inventory still timed out after ten seconds; no restart or cleanup was made.
  Evidence: `.local/verification/platform-log-*-pg17.log` and
  `.local/verification/platform-log-docker-status.log`.
- `make test lint smoke`, integration-tagged vet for store/telemetry/server, and
  diff checks passed. Review checked units, inclusive boundaries, summary
  replacement, replay, unknown tails, metadata visibility, fixed/private labels,
  shared deadlines, and read-only authority. Host CPU/memory and transfer metrics,
  limit/audit reconciliation, dedicated-Linux faults, benchmarks, and the other
  [release deliverables](release-checklist.md) remain open; v0.1 is not complete.
  Evidence: `.local/verification/platform-log-{gate,vet}.log`.

### R04i — Worker transfer payload monitoring (2026-10-12)

- Added optional `metrics_listen` to worker configuration, disabled when omitted
  or null. It accepts literal loopback addresses only. The process-owned HTTP/1
  listener exposes fixed/private Prometheus series, with one active connection,
  32 headers, an 8 KiB parser buffer, and a two-second whole-connection deadline.
  Unknown paths, unsupported methods, and declared GET bodies are rejected;
  responses disable caching/sniffing. No per-request tasks are spawned.
- Added `dispatch_worker_transfer_payload_bytes_total{operation}` for single-part
  artifact uploads, multipart parts, and dataset downloads, plus a worker metric
  epoch timestamp. Counters observe bytes yielded to HTTP or read from HTTP,
  including repeated/failed attempts, and share atomic state across transfer
  clones. They exclude local pre-hashing/cache reuse and never establish peer
  receipt, exact wire traffic, storage verification, or accepted job results.
  No protocol, database schema, lease, journal, or storage-authority contract changed.
- Worker binding occurs before journal/runtime initialization. Binding errors
  are generic; startup failure/cancellation closes the endpoint. The production
  agent startup test uses a private disposable Unix socket that stalls Docker's
  version request, proving that metrics stay available without runtime readiness.
  An agent test exposed stack overflow from composing its large execution future;
  heap-pinning it fixed the failure under normal stack defaults. The same tests
  verify monitoring shutdown on cancellation, startup failure, and bind conflicts.
- Reused already locked Hyper 1.11.1, hyper-util 0.1.20, and http-body-util 0.1.5
  as direct pinned dependencies; no package versions changed. Offline compilation
  passed. Exact local crate sources verified the header/buffer APIs and MIT
  licenses; the [worker metric contract](../guides/worker-metrics.md) links the official
  Hyper/reqwest patterns and documents payload boundaries, reset/precision limits,
  backlog behavior, and deployment privacy.
- Red checks established missing configuration, listener API, and dataset byte
  observations. The first stream check hit sandbox listener denial; its escalated
  loopback run then exposed the missing counter values. Endpoint checks also
  caught a test-client crypto-provider initialization omission and a private test
  helper reference; both fixtures were corrected without changing production TLS
  or widening journal APIs. Intermediate failures remain in the verification logs.
  Evidence: `.local/verification/worker-transfer-metrics-{config-red,stream-red,stream-red-localhost,listener-red,paths,paths-final,paths-green}.log`.
- Focused production-path checks passed after the heap fix: agent startup/binding,
  single/multipart uploads, corrupted and reused dataset downloads, and the actual
  HTTP metric endpoint. A shared upload counter remains correct across client
  clones and missing/invalid version replies, and is scraped over HTTP without
  capability/identity disclosure. Multipart pre-hashing adds no payload bytes.
  Evidence: `.local/verification/worker-transfer-metrics-{config-green,counter-green,stream-green,paths-heap}.log`.
- `make test lint smoke` passed, including Go race checks, protocol checks, all
  201 enabled Rust tests, strict Clippy/format checks, and all three binary smoke
  checks. Four explicitly ignored Rust runtime tests remain excluded; no real
  Docker/S3/dedicated-Linux gate or benchmark performance target is claimed.
  The final gate also covers oversized/excessive headers and agent startup failure.
  Review checked payload units, observer placement, replay/cache exclusions,
  bounded/private series, listener ownership, default-off behavior, dependency
  scope, and unchanged execution authority. Host CPU/memory monitoring and
  request-limit/audit reconciliation remain in R04; the full v0.1 goal stays open.
  Evidence: `.local/verification/worker-transfer-metrics-{build,gate}.log`.

### R04j — Actual Linux host CPU and memory (2026-10-17)

- Revalidated the preceding worker-transfer slice after Docker Desktop recovery:
  all 202 enabled Linux worker tests passed. Then extended the optional worker
  endpoint with aggregate host CPU execution seconds, online logical CPU count,
  total/available memory bytes, a successful-read timestamp, and an explicit OS
  support gauge. Native macOS exposes support zero without invented host values.
  No dependencies, protocol, schema, scheduler, or execution-authority changes.
- CPU ticks use runtime `_SC_CLK_TCK`; busy time excludes idle, iowait and steal
  and avoids adding guest time twice. This kernel-boot counter is independent of
  process-local transfer counters. Memory uses kernel `MemAvailable` rather than
  treating cache as irreclaimable. Fixed series have no workload/host identity
  labels; measured usage is separate from reservations and includes other host
  processes. The [worker guide](../guides/worker-metrics.md) documents units, queries,
  hotplug/VM/procfs boundaries, and unsupported native development behavior.
- Procfs reads have fixed paths/byte caps, nonblocking/no-follow opens, and strict
  required-field/overflow validation. They run outside async lease tasks with a
  500 ms deadline and one permit held until blocking work actually exits. Timeout
  or scrape cancellation cannot enqueue additional work behind a stuck read.
  Any read failure invalidates the complete scrape with a generic HTTP 500;
  successful reads recover without cached samples or authority changes.
- Red tests established missing parser/collector APIs and missing HTTP host
  series. Parser/source tests verify units, sparse/duplicate CPUs, guest handling,
  malformed/missing/overflowing memory, byte bounds, invalid UTF-8, and symlinks.
  Async tests cover source failure/panic, timeout, cancellation, registry isolation,
  retained permits and recovery. Linux HTTP tests verify generic failure without
  partial metrics, exact kernel memory totals, and CPU counter movement during
  a bounded real load; macOS verifies explicit unsupported output.
- `make test lint smoke` passed: Go race checks, 207 enabled native Rust tests,
  Go/Rust protocol checks, formatting/vet/strict Clippy, and three binary smoke
  checks. The pinned Linux worker suite passed all 209 enabled tests, including
  the Linux-only collector/HTTP checks. Four native and ten Linux fixture-dependent
  tests remain ignored by these gates; actual runtime/strict-VM fault validation
  and benchmarks remain separate requirements. Review covered correctness,
  readability, authority separation, source/endpoint privacy, and bounded work.
  README, worker/platform guides and release checklist now reflect this boundary.
- R04 still requires request-limit and audit reconciliation. R05–R10 and the full
  v0.1 release goal remain open. Evidence:
  `.local/verification/worker-host-metrics-{linux-baseline,red,parser,endpoint-red,native,linux,gate}.log`.

### R04k — HTTP request-limit verification (2026-10-17)

- Added characterization tests for the existing 200-request fixed window and
  256-request in-flight cap, without changing production behavior. A race-enabled
  512-request burst proves shared admission before database authentication,
  retry guidance, generic private errors, and per-instance isolation. Explicit
  elapsed-window recovery and full permit saturation/release checks avoid sleeps
  and expensive database calls. The [security guide](../guides/security.md) records scope,
  fixed-window boundary bursts, and separation from deployment/job benchmarks.
- Focused tests, all Go race-enabled tests, package vet, formatting and diff
  checks passed. The preceding native/Rust/protocol/lint/smoke and Linux gates
  remain applicable because no production or Rust code changed. Review checked
  deterministic timing, concurrent assertions, error envelopes, privacy and
  unchanged handler behavior. Evidence:
  `.local/verification/api-request-limits{,-go-gate}.log`.
- Docker recovery also allowed all three real Docker runtime tests and fresh
  PostgreSQL migration/constraint/rollback/reapply checks to pass. Storage checks
  reproduced an independent fixture failure: the three isolated test buckets
  exceed SeaweedFS's two-volume cap. Private backend logs identify no writable
  volumes; correcting this bounded fixture is the next slice. Audit coverage
  remains open, including the unaudited local `project create` command.
  Evidence: `.local/verification/docker-restored-{runtime,schema,objectstore,objectstore-repro,objectstore-backend}.log`.

### R07 — Evaluation workload selection (2026-10-17)

- The user selected a small CPU machine-learning parameter sweep for the real
  workload demo. Data/image pinning, execution through Dispatch, exported metrics,
  live logs and exact-output retrieval remain to be implemented and verified.
  This choice is scope agreement, not completed practical-evaluation evidence.

### R04l — Restore the complete Docker integration gate (2026-10-17)

- Reproduced the real S3 version-inventory failure twice. Backend evidence showed
  three test-owned buckets need separate SeaweedFS collections, but the fixture
  allowed only two volumes. Allocated four slots with a 128 MiB rollover threshold
  while preserving the existing 512 MiB data tmpfs, one CPU, 1 GiB memory and
  256-PID bounds. No application storage policy or user data was changed.
  The complete adapter suite then passed on the pinned SeaweedFS image.
- The combined PostgreSQL/HTTP/mTLS/server/storage run passed its first four
  packages, then hit Go's default ten-minute package alarm during a retention
  test that had run only eight seconds. No earlier assertion failures were
  reported. Added an explicit twenty-minute package budget to `make store-test`;
  individual fault and operation deadlines remain unchanged. The verbose rerun
  passed every enabled test in all five packages, including the full server
  package in 678.940 seconds. This is test-suite duration, not job performance.
- Together with the preceding pinned Linux worker suite, three real Docker
  runtime tests, PostgreSQL migration/constraint/rollback/reapply gate and real
  object-storage adapter gate, every component of `make integration` now has
  passing current evidence. Test-owned containers were removed by their cleanup
  traps. Dedicated-VM tests self-skip without the explicit VM configuration and
  remain part of R05; these Docker Desktop results do not replace them.
- Updated the storage guide and reviewed fixture isolation, bounded capacity,
  per-test deadlines and unchanged execution/storage authority. Syntax and diff
  checks passed. Evidence:
  `.local/verification/docker-restored-{runtime,schema,objectstore,objectstore-repro,objectstore-backend,objectstore-green,store,store-20m}.log`.

### R04m — Transactional audit reconciliation (2026-10-17)

- Audited supported mutations against §18. Job/sweep/retry admission already
  commits controlled submission evidence with each job; cancellations, token
  changes, worker provisioning/revocation/takeover/drain, dataset removal and
  retention-policy updates already have transactional domain/audit records.
  Local `project create` was the remaining missing operator mutation record.
- Added `PROJECT_CREATED` through one data-modifying CTE that passes the inserted
  project ID into its audit insert. Any audit failure now rolls back provisioning
  before tokens or jobs can use the project. No schema, resource bounds, CLI
  response/error shape, role, protocol, or execution authority changed. Duplicate
  creation still fails; an output error after commit preserves both durable rows.
- Real CLI/PostgreSQL red tests reproduced both the absent audit and successful
  provisioning despite an injected audit failure. The fix passed success/custom
  quotas, duplicate/no-extra-audit, output failure after commit, audit failure
  rollback/redaction and recovery checks. Added a token audit fault test proving
  failed issuance returns no raw token/ID and writes no row, failed revocation
  preserves authentication, and recovered committed revocation is enforced.
- Focused race-enabled store/server integration passed with existing project
  retention, worker operator provisioning/takeover/revocation and HTTP submit/
  restart commands. All Go race tests, Go vet/formatting, diff checks and three
  binary smoke checks passed. The preceding full 469-test Docker integration
  run (four explicitly configured VM tests skipped) and Rust/protocol gates
  remain applicable to unchanged paths. Review covered SQL atomicity/FK ordering,
  duplicate/error/output semantics, actor/target IDs, privacy and scope.
- Updated README, platform metrics, security boundaries and release checklist.
  The security guide now maps each supported mutation to its durable evidence,
  distinguishes API actor IDs from target token IDs and local DB operations,
  describes metadata-retained job history, and removes obsolete foundation-only
  claims. R04 is complete; R05–R10 and the full v0.1 release remain open.
  Evidence: `.local/verification/project-audit-{red,green,integration,go-gate,smoke}.log`.

### R07a — Pinned offline CPU ML workload (2026-10-17)

- Added a random-forest/digits fixture following the user's workload selection
  and [evaluation plan](practical-evaluation.md). The image pins Python 3.12.15
  by digest and seven binary dependencies by exact version and SHA-256. Downloaded
  wheels were verified against version-specific PyPI metadata; the lock includes
  CPython 3.12 Linux amd64/arm64 hashes. Current execution evidence is arm64 only.
  Dependency imports and `pip check` passed without runtime networking.
- Added deterministic, attributed data export with CSV SHA-256 and a refusal to
  overwrite existing data. The model validates a one-MiB-bounded 1,797-row input,
  fixed columns/value ranges, and the 27-point parameter domain. One fixed
  stratified split preserves a comparable 450-row validation population while
  model seeds vary. Single-threaded training/native pools avoid oversubscription.
  Numeric metrics, ordered prediction CSV and bounded training logs are emitted.
- Red tests established the missing runner; the first three semantic tests then
  passed. The final packaged-image gate also tests actual exporter/evaluator CLIs
  and environment defaults, including rejection of oversized implicit parameters.
  All four tests pass with UID 65532, no networking, read-only root, dropped
  capabilities/no-new-privileges, one CPU, 512 MiB memory/no extra swap, 128 PIDs
  and 64 MiB tmpfs. The real 20-tree/depth-8/seed-11 model classified 427/450
  validation rows correctly, and repeated prediction files were identical.
  Measured durations are excluded from determinism claims.
- Added `scripts/test-cpu-ml.sh`, minimal Docker build context, and runtime-only
  source packaging. The test cleans only its unpredictable container identity.
  Review covered data attribution/provenance, dependency hashes, split/seed
  semantics, byte/resource bounds, overwrite behavior, and unchanged core APIs.
  Shell syntax and diff checks passed; core Go/Rust/protocol/integration evidence
  remains applicable because these are isolated example files and a new helper.
- Restarted the existing dedicated Linux quota VM after verifying no QEMU was
  running. Its saved SSH identity verifies Linux 6.12.111 and Docker 26.1.5;
  no deployment fault or Dispatch ML job has yet been run in this slice. R07's
  single strict-worker job and full CLI sweep/export/log/output evidence remain
  open, along with R05/R06/R08/R09/R10. Evidence:
  `.local/verification/cpu-ml-{base-image,wheels,dependencies,imports,workload-red,workload-green,image,packaged,packaged-final,image-identity}.log`
  and `.local/verification/v01-linux-fixture.log`.

### R07b — Strict Linux CPU ML job (2026-10-17)

- Added a real CLI/data/worker test and bounded loopback-registry wrapper. The
  host exports the pinned example image and publishes it through the existing
  registry library; production admission resolves its actual digest. Existing
  fixtures retain their prior resolver unless explicitly overridden. SSH forwards
  preserve approved loopback registry/storage origins without opening Docker TCP.
- Actual dataset upload, queued submission, production mTLS worker service and
  CLI wait completed on the strict ext4-quota Linux ARM64 worker. The accepted
  manifest retained its pinned image and complete logs. CLI downloads verified
  both output versions, accepted attempt, lengths and hashes; downloaded metrics
  matched the accepted manifest. All 450 ordered prediction rows were checked;
  the 20-tree/depth-8/seed-11 model again classified 427 correctly. Strict quota
  capability, immutable registered-input binding and reservation release passed.
- Final race-enabled run passed in 8.18 seconds; image/data/output identities,
  model metrics, Linux/Docker versions and resource limits are recorded in the
  [evaluation evidence](practical-evaluation.md). Tagged Go vet, formatting,
  shell syntax and diff checks passed. The existing strict independent-VM
  multipart/lost-reply test passed separately in 9.64 seconds with the default
  fixture paths. No production code, protocol or Go/Rust dependencies changed.
- Initial Docker Desktop push could not reach the host loopback registry;
  host-side publication resolved the observed topology issue. The fixture owns
  its ephemeral registry and cleans only that container. Review covered real
  admission, private origins, resource/deadline bounds, cleanup and old helper
  behavior. R07 still requires the full 27-child ML sweep and exports; other
  release gaps remain open. Logs: `.local/verification/cpu-ml-linux-job-final.log`,
  `cpu-ml-linux-vet.log` and `cpu-ml-fixture-legacy-vm.log` in the same directory.

### R07b.1 — Reuse verified ML fixture checks (2026-10-17)

- Extracted image/data/job preparation and accepted-result checks without changing
  the single-job behavior. Download destinations now include job identity so later
  sweep children cannot collide. The single-job caller still selects one VM.
- Actual strict Linux race test passed in 6.98 seconds after extraction; formatting
  and diff checks passed. Evidence: `.local/verification/cpu-ml-shared-fixture.log`.
  This is a preparatory refactor; the 27-child ML sweep remains unrun.

### R07c.1 — Full Linux ML sweep and exports (2026-10-17)

- Submitted the 3 × 3 × 3 CPU ML matrix through the CLI with concurrency two.
  Normal admission pinned the real image; 27 children shared one registered
  dataset. Both independent strict Linux VMs executed work, exactly 27 attempts
  succeeded, observed peak active attempts was two, and all reservations released.
  Same-key replay preserved all child IDs.
- CLI JSON/CSV exports agree on every child/index, accepted attempt, matrix
  parameter and all ten numeric metrics. The wrapper saves only public exports
  to a new private local evidence directory, using exclusive writes. No core API
  or production code changed. Tagged vet, formatting, shell syntax and diff checks
  passed; review covered matrix ordering, immutable membership, numeric fidelity,
  independent worker identity, bounded execution and credential exclusion.
- Actual race tests passed: full matrix 87.04 seconds (82.200 seconds from worker
  startup to observed completion), single-job regression 5.04 seconds. Log:
  `.local/verification/cpu-ml-sweep-exports.log`; vet: `cpu-ml-sweep-vet.log`.
  Remaining R07 evidence is per-child complete logs, verified output downloads,
  metric/artifact agreement and prediction checks. This run is not an R08 benchmark.

### R07c.2 — Verified ML artifacts and completed evaluation (2026-10-17)

- All 27 strict Linux ML children passed CLI inspection, complete training logs,
  and both exact-version artifact downloads. All 54 receipts match accepted
  attempt IDs, lengths and SHA-256; local destination paths are removed from saved
  receipts. Accepted, downloaded and JSON/CSV-exported metrics agree exactly.
- Checked every prediction row and class, identical validation populations across
  children, requested model parameters, and recomputed accuracy/macro F1 within
  `1e-12` decimal floating-point roundoff. The pinned baseline retains its 427/450
  prediction check. Every accepted worker reports strict quota support and all
  reservations released. No production behavior or dependency changed.
- Final actual race test passed in 89.11 seconds; observed completion was 82.192
  seconds from worker startup. Best accuracy was 440/450 (97.78%) for unlimited
  depth, seed 11 and either 50 or 100 trees. Published the raw accepted CSV and
  download receipts under `examples/cpu-ml/results/`, with image/data identities,
  reproducible commands, hardware limits and scope in the evaluation guide.
- The initial artifact run exposed an incorrect test command (`get` rather than
  documented `jobs get`); after correction all checks passed. The enhanced
  single-job regression also passed in 5.15 seconds. Tagged vet, formatting and
  diff checks passed. Review covered metric arithmetic, byte/version provenance,
  public-only retained evidence, immutable inputs and bounded fixture cleanup.
  R07 is complete; R05/R06/R08/R09/R10 and the full release remain open.
  Logs: `.local/verification/cpu-ml-sweep-artifacts{,-green}.log` and
  `.local/verification/cpu-ml-sweep-final-vet.log`.

### R05a — Dedicated Linux OOM classification and cleanup (2026-10-17)

- Added CLI-submitted dedicated strict Linux memory-failure cases. A finite AWK
  allocation exceeds the actual 128 MiB cgroup limit; a separate shell exits 137.
  Before normal production completion acceptance, a read-only fixture probe
  observes Docker exit/OOM flags and memory/swap limits. Real OOM reports `OOM`;
  explicit exit 137 reports `APPLICATION_EXIT`. Both remain one permanent failure
  despite enabled infrastructure retries and publish no accepted canonical result.
- Both cases verify strict quota capability, released reservation, empty owned
  container inventory and removed attempt quota workspace. The script adds only
  scoped read-only inspection operations; existing running-state inspection and
  native worker behavior remain unchanged. A closed startup channel safely
  publishes the owned fixture path even when a tiny workload exits immediately.
- Actual race tests passed in 3.47 seconds (2.05/1.41 seconds per case). Tagged vet,
  formatting, shell syntax and diff checks passed. Review covered independent
  kernel evidence, exit-code counterexample, retry policy, bounded allocation,
  secret-free inspection, authority-scoped inventory and cleanup ordering.
  Logs: `.local/verification/linux-vm-oom-{classification,vet}.log`. R05's other
  runtime/dependency/restart/enforcement-loss gates remain open.

### R10a — Owner-selected Apache 2.0 license (2026-10-18)

- The owner explicitly selected Apache 2.0. Added the unmodified license text
  from [Apache's official source](https://www.apache.org/licenses/LICENSE-2.0.txt)
  as `LICENSE`, with project copyright/license identification in README. Dependency
  and example-dataset notices remain separate; digits export retains its CC BY
  4.0 attribution. No repository visibility change, push or publication occurred.
- Compared the saved file byte for byte against the downloaded official text;
  diff checks passed. This documentation-only slice changes no executable files,
  so prior runtime/test evidence remains applicable. R10's demo, tutorial, actual
  second user and final specification audit remain open.

### R05b — Dedicated Linux invalid-output failures (2026-10-18)

- Reused the verified strict Linux failure fixture for required output paths that
  are missing, oversized by one byte, symlinks, or directories. Each actual CLI
  job exits zero without OOM; all fail once as `OUTPUT_INVALID` despite enabled
  infrastructure retries. No OUTPUT upload declaration or canonical result is
  created. Enforced quota capability, reservation release and physical container/
  quota-workspace cleanup pass in every case.
- All four race cases passed in 5.86 seconds; existing OOM and exit-137 cases also
  passed after extracting the shared helper. Tagged vet, formatting and diff
  checks passed. Review covered exact size boundaries, symlink rejection before
  upload, correct process-exit versus output-failure classification and unchanged
  OOM behavior. No production code or protocol changed. Evidence:
  `.local/verification/linux-vm-output-{failures,vet}.log`. R05 remains open for
  the other named runtime, dependency, restart and enforcement-loss cases.

### R05b.1 — Reusable owned VM process launch (2026-10-18)

- Extracted the existing VM process launcher from filesystem/configuration setup.
  Its restart handle stops the prior process and reuses the same private config,
  journal, certificates and quota filesystem. Logs remain bounded by the fixture's
  existing workload limits; native daemon launch behavior is unchanged.
- All six established strict Linux failure cases passed after extraction; tagged
  vet, formatting and diff checks passed. Evidence:
  `.local/verification/linux-vm-relaunch-{baseline,vet}.log`. Restart/takeover
  behavior itself remains to be exercised by the next dedicated runtime gate.

### R05c — Strict Linux restart cleans before readiness (2026-10-18)

- Submitted a real sleeping job, killed only its agent, and independently proved
  its Docker container survived. Relaunched with the same configuration, journal,
  credentials and ext4 quota filesystem. Its different pending session received
  explicit operator takeover approval while the old lease was still live.
- Before forwarding the replacement's reconciliation-complete heartbeat, a
  read-only probe verifies the old worker container inventory and quota workspace
  are empty. Production handling then restores READY with the next generation,
  fences the old session, marks its attempt LOST/WORKER_LOST and releases the
  reservation. The single-attempt job ends FAILED without canonical output or
  completion; no new attempt is invented by restart.
- Actual race test passed in 3.13 seconds. Tagged vet, formatting and diff checks
  passed; review covered target session synchronization, original journal reuse,
  pre-readiness physical evidence, live-lease takeover and terminal identities.
  No production code or protocol changed. Evidence:
  `.local/verification/linux-vm-restart{,-vet}.log`. This closes the dedicated
  same-worker restart case; old-worker return after reassignment elsewhere,
  control partition, execution timeout and other R05 faults remain open.

### R05d — Strict Linux execution deadline and reconciliation (2026-10-18)

- Added a dedicated strict Linux five-second execution deadline for an actual
  120-second sleeping container, with infrastructure retries enabled. The worker
  stops Docker work; the production reaper classifies permanent EXECUTION_TIMEOUT
  and quarantines capacity with cleanup pending. No test edits lease deadlines.
- Explicitly approved replacement startup reuses the original journal and quota
  filesystem. The pre-readiness probe verifies physical container/workspace
  removal before production handling; the final database snapshot verifies strict
  quota support, restored READY capacity, released reservation, one failed attempt
  and no completion/canonical output. Probe targeting is installed before restart
  so even a fast replacement cannot bypass observation.
- Actual race tests passed: execution timeout 8.14 seconds, restart regression
  2.95 seconds. Tagged vet, formatting and diff checks passed; review covered
  phase versus lease classification, quarantine-before-cleanup and synchronized
  replacement observation. Evidence:
  `.local/verification/linux-vm-execution-timeout{,-vet}.log`. Dedicated startup/
  finalization stalls, control partition and other R05 cases remain open.

### R05e — Strict Linux control-only partition (2026-10-18)

- Routed the VM's opaque mTLS bytes through the existing private control proxy;
  the default VM/native fixture paths retain their existing direct endpoint.
  After durable RUNNING, closed active control connections and rejected reconnects
  while SSH and the actual Docker runtime remained reachable.
- Docker inspection proved the strict worker stopped its container with 4.805
  seconds of server lease remaining and durable attempt state still RUNNING.
  The production reaper then recorded LOST/WORKER_LOST and quarantined capacity
  after natural expiry. No database lease or session clock was shortened.
- Restored transport and relaunched against the same journal/quota filesystem.
  Natural registration fenced the inactive old session. The synchronized probe
  verified physical container/workspace cleanup before the new readiness claim;
  final state has one LOST attempt, released capacity and no completion/canonical
  result. Single-attempt policy keeps this case separate from retry execution.
- Actual race tests passed: partition 33.35 seconds, restart 2.91 seconds and
  execution timeout 7.27 seconds. Tagged vet, formatting and diff checks passed;
  review covered TLS transparency, reconnect rejection, local deadline versus
  durable lease timing, natural takeover and readiness observation. Evidence:
  `.local/verification/linux-vm-control-partition{,-vet}.log`. Other R05 faults
  (dependency/server outages, disk pressure, live quota loss and remaining runtime
  cases) remain open.

### R05f — Strict Linux cancellation repeats and capacity reuse (2026-10-18)

- Submitted an actual sleeping job and proved its strict Linux container was
  running before two CLI cancellation requests. The worker acknowledged exactly
  one CANCELLED/USER_CANCELLED attempt, released reservations and removed the
  physical container and quota workspace. No canonical result or retry appeared.
- Three terminal CLI repeats preserve CANCELLED plus exactly one attempt,
  completion acknowledgement, CANCEL_REQUESTED event and cancellation audit.
  A follow-up job then succeeds on the same worker without process restart,
  proving the cleaned capacity is usable through the regular scheduler/CLI.
- Final actual race test passed in 11.34 seconds; tagged vet, formatting and diff
  checks passed. Review covered real running-state precondition, repeated durable
  mutations, strict enforcement, physical cleanup and worker identity on reuse.
  No production behavior or protocol changed. Evidence:
  `.local/verification/linux-vm-cancellation-final{,-vet}.log`. This closes the
  dedicated running-cancellation case; the remaining R05 faults and other release
  requirements remain open.

### R05e.1 — Established-running partition precondition (2026-10-18)

- A reconciliation regression run exposed a test race: RUNNING committed before
  the agent received its phase acknowledgment, so an immediate cut caused an
  earlier safe stop without exercising continued renewal/reconnect behavior.
  The gate now observes an accepted execution-phase lease renewal after the
  five-second RPC window and confirms Docker is still running before the cut.
- The strengthened partition gate passed in 37.26 seconds; physical stop occurred
  with 4.957 seconds of server lease remaining, followed by natural quarantine and
  replacement cleanup. The readiness probe also scopes observation to the exact
  returning worker, so an unrelated healthy worker cannot satisfy or fail it.
  Restart/timeout regressions pass with that scope. Tagged vet and diff checks
  passed; no production code changed. Evidence:
  `.local/verification/linux-vm-partition-established-running.log` and
  `.local/verification/linux-vm-return-and-partition-vet.log`.

### R05g — Old strict worker returns after reassignment (2026-10-18)

- Submitted one immutable generation-aware workload across two independent strict
  Linux workers. Generation one sleeps 120 seconds and emits its attempt ID;
  generation two emits its own ID and exits quickly. Killing the original agent
  leaves its actual container running. The production reaper waits for the
  unchanged issued lease, then the other VM successfully executes generation two.
- Proved the old reservation remains quarantined and its orphan is still running
  after replacement acceptance. The returning old agent reuses its original
  journal/configuration/quota filesystem. An exact-worker probe checks physical
  container/workspace absence before forwarding its new readiness claim.
- After restored READY capacity, verified the accepted manifest is byte-identical,
  both CLI downloads retain the replacement source bytes, and artifact ID/version/
  length/hash remain unchanged. History has exactly two attempts and one completion;
  old quarantined capacity releases only after cleanup. This complements the
  separately recorded delayed sealed-completion rejection case.
- The named race case passed in 36.52 seconds; restart and execution-timeout
  regressions also pass with worker-scoped observation. The surrounding combined
  run contained the partition-test SQL/precondition issue, fixed and separately
  passed as recorded in R05e.1. Tagged vet, formatting and diff checks passed.
  Review covered actual orphan survival, unchanged natural lease, independent
  replacement, exact-worker targeting and accepted-result checks after readiness.
  Evidence: `.local/verification/linux-vm-old-worker-return-green.log` and
  `.local/verification/linux-vm-return-and-partition-vet.log`. R05's remaining
  dependency/server outages, disk pressure, live quota loss and runtime cases
  remain open; no production code or protocol changed.

### R05h — Strict Linux disk-pressure admission and recovery (2026-10-18)

- Added a bounded injection on only the fixture's new 256 MiB loop filesystem.
  A fixed 180 MiB file lowers available space below the worker's admission margin;
  the script verifies both mounted loop identity and backing file first. Removal
  targets only that root-owned regular file. VM-root/Docker storage are untouched.
- Actual healthy strict-quota worker reports disk pressure and QUARANTINED. A CLI
  job remains QUEUED with no attempts/reservations; two new authenticated mTLS
  acquisition requests explicitly return WORKER_NOT_READY. Removing the pressure
  file restores successful execution on the same worker/session without restart.
- Red run established the missing injection operation; green actual race test
  passed in 11.33 seconds. Tagged vet, formatting, shell syntax and diff checks
  passed. Review covered bounded writes, filesystem ownership, unchanged strict
  health, genuine acquisition refusal and same-session recovery. No production
  code/protocol changed. Logs: `.local/verification/linux-vm-disk-pressure-{red,green,vet}.log`.
  Full ENOSPC during log spooling/transfers and their explicit failure status remain
  open; this slice closes only low-space admission/recovery.

### R05i.1 — Idle strict worker rejects actual quota enforcement loss (2026-10-18)

- Generalized the verified idle-worker admission fixture for actual kernel quota
  enforcement loss. Disables only project enforcement on the owned loop mount;
  readback requires accounting enabled and enforcement disabled. The worker
  reports unhealthy/QUARANTINED, retains strict mode without soft fallback and
  rejects new authenticated assignments with no attempt/reservation created.
  Restoring enforcement lets the queued job succeed in the same session.
- Added a bounded ARM64 Linux syscall helper with loop/backing-file checks,
  descriptor pinning, canonical/private mount scope, operation/ABI/privilege
  restrictions, and separate accounting/enforcement readback. Kernel commands
  were checked against official Linux source and the existing Rust libc constant.
  The VM has no glibc quotactl_fd wrapper; using syscall 443 resolved that observed
  tooling failure. No production worker or protocol code changed.
- Actual idle race gate passed in 11.45 seconds. Disk-pressure regression passed
  after fixture extraction; tagged vet, formatting, shell syntax and diff checks
  passed. Four guard tests also pass, proving invalid targets never reach quota
  mutation. Review covered ABI/structure layout, filesystem scope, flag semantics,
  unchanged quota limits/accounting, and same-session recovery. Logs:
  `.local/verification/linux-vm-quota-idle-{red,green,syscall,vet}.log` and
  `.local/verification/quota-enforcement-guards.log`. Active-job stop and cleanup
  after enforcement loss remain open in R05.

### R05i.2 — Active quota enforcement loss and recovery (2026-10-18)

- Disabled actual project enforcement while a strict Linux container was RUNNING;
  kernel readback retains accounting and rejects the enforcement flag. The agent
  stopped the physical container. An accounting-only restart exited with the
  expected local-state error before session creation/registration; the fixture
  observes its real process exit. A newly queued job remained unassigned.
- After restoring kernel enforcement, explicitly approved a replacement while
  the old lease was live. The original journal and quota filesystem are reused.
  The exact-worker probe verifies physical container/workspace removal before
  readiness. Original job remains FAILED with exactly one LOST/WORKER_LOST attempt,
  released reservation, no completion and no canonical result. The queued job then
  succeeds on that same worker/new session with strict quota and no soft fallback.
- Final actual race gate passed in 8.07 seconds; stop was observed within 4.750
  seconds of injection. Idle quota loss (11.42 seconds), disk pressure (11.43)
  and restart (2.71) passed in the same run. Tagged vet, formatting and diff checks
  passed. Review covered real enforcement flags, local stop, authoritative process
  exit, startup refusal, preserved allocator/journal, live takeover and cleanup
  before reuse. No production Rust code or protocol changed. Evidence:
  `.local/verification/linux-vm-quota-loss-final{,-vet}.log`. R05 still requires
  remaining dependency/server outages, full-disk log/transfer failures and other
  named runtime cases; this closes the active enforcement-loss requirement.

### R05j.1 — Real ENOSPC admission/recovery fixture (2026-10-18)

- Extended only the verified owned-loop pressure injection with a fixed maximum
  256 MiB write. It requires the kernel ENOSPC error and records available blocks,
  block size and file length; it cannot continue filling a larger or unrelated
  filesystem. Existing mount/backing-file, exclusive path and scoped removal
  checks apply unchanged. VM root/Docker filesystems are not targeted.
- The strict worker reports disk pressure/QUARANTINED; actual fresh authenticated
  acquisitions leave the CLI job queued with no attempt or reservation. Removing
  only the owned fill file restores same-session successful execution. Observed
  ENOSPC at 236,793,856 bytes with zero available 1,024-byte blocks.
- Red run established the missing full-disk operation. Actual race gates passed:
  full ENOSPC 11.40 seconds, low-space regression 11.46 seconds. Tagged vet, shell
  syntax, formatting and diff checks passed; review covered finite writes, actual
  kernel evidence and scoped recovery. No production code or protocol changed.
  Logs: `.local/verification/linux-vm-full-disk-{red,green,vet}.log`. ENOSPC during
  active log spooling and input/output transfer failure handling remains open.

### R05j.2 — Verified storage-front fixture for transfer faults (2026-10-18)

- Added a private loopback streaming proxy to the actual disposable versioned
  storage service. It preserves signed Host/headers and object bytes, disables
  ambient proxies/compression, and redacts proxy/hook errors. The strict VM keeps
  using its normal SSH-forwarded signed origin, never a fabricated input version.
  An atomic request hook will position the next disk fault after transfer starts.
- Actual CLI registration, strict VM input staging/container execution, accepted
  output publication and verified CLI download passed through the front in 1.79
  seconds with race detection. Downloaded bytes equal the registered source and
  refer to the accepted attempt/exact version. Tagged vet, formatting and diff
  checks passed. Review covered loopback-only origin, SigV4 Host preservation,
  streaming bounds, explicit credentials and error redaction. No production code
  or public API changed. Logs:
  `.local/verification/linux-vm-storage-proxy-{baseline,vet}.log`. This qualifies
  the injection fixture; actual full-disk transfer failure remains the next gate.

### R05j.3 — Actual ENOSPC during registered input transfer (2026-10-18)

- Injected real exhaustion of the owned 256 MiB loop filesystem only after the
  worker opens its temporary archive and starts the registered version's actual
  HTTP GET. The storage front holds that response while independent heartbeats
  report disk pressure/QUARANTINED; another CLI-submitted job remains unassigned.
  The front then delivers unchanged real object bytes into the full filesystem.
- The worker seals one unlaunched TRANSFER_FAILED acknowledgement with no exit
  code/output/complete-log claim. The fill file is removed only after that sealed
  failure arrives, preventing premature recovery from turning the fault into a
  successful download. Normal production completion records one FAILED attempt,
  one acknowledgement, released capacity and no canonical result/output upload.
- The queued job then stages the same immutable dataset on the same strict worker
  and produces exact verified output bytes. Explicit VM checks prove failed
  workspace removal, empty owned-container inventory and no partial archive or
  download files in the private cache. Verified cache trees remain intact.
- Final actual race cases passed: ENOSPC transfer 12.09 seconds, healthy proxy
  baseline 1.45 seconds. Tagged vet, formatting, shell syntax and diff checks
  passed. Review covered causal injection timing, bounded real writes, preserved
  SigV4/object bytes, synchronized fixture publication, public failure semantics,
  partial cleanup and recovery. No production code/protocol changed. Evidence:
  `.local/verification/linux-vm-disk-input-transfer-final{,-vet}.log`. R05 still
  requires bounded noisy logs/spooling and the other named dependency/server faults.

### R05j.4 — Shared bounded ENOSPC evidence check (2026-10-18)

- Extracted the identical full-disk evidence checks used by admission and input
  transfer gates. Both still require actual ENOSPC, zero available blocks and a
  fill larger than the low-space injection but no larger than the 256 MiB mount.
- Targeted race tests accept real exhaustion records and reject unrelated errors,
  nonzero space, invalid block sizes and out-of-budget writes. Tagged server vet
  and diff checks passed. This changes only test evidence validation; existing VM
  execution behavior and production code are unchanged. Logs:
  `.local/verification/linux-vm-full-disk-evidence{,-vet}.log`.

### R05j.5 — Bounded noisy producer on the strict VM (2026-10-18)

- Added a finite 4 MiB stdout workload that writes valid output before waiting
  for its ready marker's actual storage registration. Only the enrolled container
  receives a fixed release signal; no arbitrary Docker command or host signal is
  exposed. Completion is briefly held to read private spool usage before cleanup.
- The actual race gate passed in 6.55 seconds: 4,197,178 registered log bytes,
  complete logs, exit zero, exact CLI-downloaded output and removed quota workspace
  and container. Spool usage at completion was 1,024 bytes within the strict
  64 MiB scratch quota; this snapshot is not a peak-memory measurement.
- Tagged server vet, shell syntax, formatting and diff checks passed. Review
  covered finite production, enrolled-container checks, unchanged real publication,
  bounded observation and physical cleanup. No production code changed. Logs:
  `.local/verification/linux-vm-noisy-baseline{,-vet}.log`. Actual ENOSPC during
  the same producer remains the next gate.

### R05j.6 — Real ENOSPC during noisy log capture (2026-10-18)

- Reused the verified finite producer and exhausted only its owned loop mount
  after valid output and a real registered ready segment existed. Kernel ENOSPC
  occurred at 236,785,664 bytes; heartbeats reported healthy runtime with pressure
  quarantine before the producer's 32 MiB maximum burst was released.
- Held exhaustion until sealed completion: real spool failure yields incomplete
  logs but preserves exit-zero success and exact output. Both acknowledgement
  and accepted manifest explicitly report incomplete logs; CLI retrieval retains
  the ready message and prints the incomplete-log line. No invented gap counts.
- Both strict VM race cases passed: healthy 6.52 seconds/4,197,238 registered log
  bytes, full disk 7.14 seconds/74 registered bytes. Completion spool snapshots
  were 1,024 bytes, below the 64 MiB scratch quota. These are snapshots, not peak
  memory measurements; the producer's finite budget also bounds pipe failure.
  One attempt/completion, released capacity, exact downloaded output and removed
  physical workspace/container are checked in both cases.
- Tagged vet, formatting, shell syntax and diff checks passed. Review covered
  causal fault timing, real ext4 evidence, preserved output, explicit public log
  loss, finite production and scoped cleanup. Updated runtime, CLI, quota and
  release docs; removed the obsolete claim that live logs lacked runner support.
  No production code/protocol changed. Evidence:
  `.local/verification/linux-vm-noisy-full-disk{,-vet}.log`. R05 startup/dependency/
  server faults and the broader release audits remain open.

### R05k.1 — Scoped real PostgreSQL outage fixture (2026-10-18)

- The disposable database wrapper now labels and exposes its full container ID.
  The availability helper refuses anything without that exact identity, fixture
  label, expected generated name and pinned PostgreSQL image. It reads neither
  environment secrets nor unrelated containers and restores availability on cleanup.
- Actual pause prevents SQL through the existing pool; unpause restores that pool
  without data/schema reset. The race-enabled fixture gate passed in 1.23 seconds;
  tagged vet, shell syntax and diff checks passed. Review covered explicit fault
  authority, exact resource identity, bounded SQL probes and scoped restoration.
  This qualifies injection only; running-worker deadline behavior remains open.
  Evidence: `.local/verification/linux-vm-database-pause-fixture{,-vet}.log`.

### R05k.2 — RPC cancellation must preserve local lease supervision (2026-10-18)

- Added real PostgreSQL pause during an established strict-VM execution, retaining
  the normal issued lease and reachable Docker. The red gate exposed a production
  bug: Tonic's own timeout can return `Cancelled`, which was classified fatal;
  the health loop then exited and abandoned the still-running container. Preserved
  actual failure evidence in `.local/verification/linux-vm-database-outage.log`.
- Confirmed that mapping in pinned Tonic 0.14.6 source. A new classifier regression
  failed before the fix. `Cancelled` now joins retryable transport failures, using
  the caller's existing operation identity. No failed RPC extends authority; job
  cancellation still uses typed stop decisions and fenced/revoked/stale-session
  responses remain terminal. The existing independent supervisor remains polled.
- Rebuilt the Linux worker offline with pinned dependencies. Actual race gates
  passed: database outage 37.79 seconds, physical stop with 4.945 seconds remaining;
  restart 3.07 seconds, execution timeout 8.08 seconds and control partition 37.21
  seconds. Database restoration follows natural expiry and observed local stop.
  The reaper retains the issued expiry, records loss/quarantine, and replacement
  incarnation proves physical cleanup before readiness. One allowed attempt yields
  no completion, canonical result or duplicate reservation.
- All five control unit cases, tagged vet and `make test lint smoke` passed.
  Review covered the real transport mapping, preserved retry identity, unchanged
  authority/fencing decisions, finite deadlines, exact container mutation scope
  and physical stop independent of unavailable SQL. A final early-exit diagnostic
  also rechecks Docker to tolerate a stop racing the first observation.
  Evidence: `.local/verification/database-cancelled-rpc-{red,green,linux-build,repository}.log`
  and `.local/verification/linux-vm-database-outage-green{,-vet}.log`.
  Idle assignment refusal during actual DB outage remains open alongside the
  other R05 dependency/server/runtime faults.
- Final current-source DB outage gate passed in 37.85 seconds with 4.821 seconds
  left at physical stop; tagged vet, formatting and diff checks passed. Evidence:
  `.local/verification/linux-vm-database-outage-final{,-vet}.log`.

### R05k.3 — Actual DB outage refuses idle acquisition (2026-10-18)

- Qualified a direct authenticated scheduling probe against a healthy strict
  worker with an empty queue. Cut only the idle agent's control transport before
  CLI submission to prevent its ordinary poller from taking the job early. The
  independent probe bypasses that cut and reaches the actual control server.
- Paused the owned PostgreSQL container and replayed one fresh acquisition ID
  twice. Both bounded RPCs return availability/deadline errors without assignment
  or a fabricated no-work decision. Before reopening agent control, restored SQL
  proves zero job attempts/reservations and no durable record for that request ID.
- Restored agent transport and verified same-worker/session execution, exactly
  one attempt and accepted completion, released capacity and physical container/
  workspace removal. The real race gate passed in 4.65 seconds; tagged server vet,
  formatting and diff checks passed. Review covered the probe's independent TLS
  path, causal outage scope, uncommitted identity, preserved queue and recovery.
  No production code or protocol changed. Evidence:
  `.local/verification/linux-vm-database-admission{,-vet}.log`. Combined with the
  active execution gate, the named PostgreSQL fault row is now verified. Other
  R05 storage/server/runtime faults and broader release audits remain open.

### R05l.1 — Scoped actual object-store availability fault (2026-10-18)

- The disposable storage wrapper now labels and exposes its full container ID.
  Shared pause controls allow only the two explicit database/storage kinds and
  require each wrapper's exact ID, matching label/name and pinned image. Unknown
  kinds and unrelated resources cannot authorize availability mutations.
- The actual S3 pause prevents authenticated bucket-versioning checks; unpause
  restores the same versioned bucket through the existing client. Race gates
  passed: storage fixture 1.09 seconds, database fixture 1.08 seconds and database
  admission/recovery 4.61 seconds. Tagged vet, shell syntax and diff checks passed.
  Review covered unchanged DB ownership guards, exact storage identity, bounded
  probes, no credential inspection and scoped restoration. Production code and
  protocols are unchanged. Evidence:
  `.local/verification/linux-vm-storage-pause-fixture{,-vet}.log`. This qualifies
  S3 outage injection; running-worker storage-failure behavior remains open.

### R05l.2 — Actual S3 outage with bounded spool/retry and recovery (2026-10-18)

- Paused the real owned S3 service only after a strict VM's live ready segment
  was registered. Authenticated storage checks fail while real control/DB/runtime
  remain available. A finite 32 MiB producer fills a real private spool within
  its 64 MiB scratch quota; it exits zero with a valid output file.
- Kept the outage through sealed completion. Real failed versioning checks block
  capability issuance: actual observed LOG/OUTPUT grant calls are 5/3. The first
  attempt seals TRANSFER_FAILED with stopped/exit-zero evidence, incomplete logs
  and no acknowledged output. The initial race gate passed in 47.31 seconds;
  failure sealed after 39.41 seconds and retained spool snapshot was 33,592,320
  bytes. This is a snapshot and finite-producer check, not a sampled memory peak.
- After scoped restoration, the configured transfer retry executes generation 2
  on the same worker/session. CLI retrieval verifies its exact bytes and accepted
  immutable version. First failure remains in public history; acknowledgements
  are not duplicated and failed output never becomes canonical. Physical cleanup
  is checked for both attempts. No production code or protocol changed.
- The fixture's atomic grant counters observe normal production calls without
  fabricating storage replies. Review covers actual outage causality, immutable
  failure before recovery, finite retry counts, retained quota-bounded bytes,
  preserved generation identity, physical cleanup and public log status. Updated
  finalization docs remove obsolete claims that logs/metrics were unimplemented.
  Initial evidence: `.local/verification/linux-vm-storage-outage{,-vet}.log`.
- Final race gate passed in 46.96 seconds, with failure sealed after 39.40 seconds,
  the same 33,592,320-byte spool snapshot and 5/3 grant counts. It additionally
  verifies incomplete failed-attempt logs through the public catalog, complete
  accepted replacement logs, both reservation releases and strict capabilities.
  Shared healthy/no-space log regressions passed in 6.54/7.07 seconds. Tagged vet,
  formatting and diff checks passed. Final evidence:
  `.local/verification/linux-vm-storage-outage-final{,-vet}.log`. This closes the
  named S3 outage row; other R05 process/runtime faults and release audits remain.

### R05m — Actual worker death after durable STARTING, before Docker creation (2026-10-18)

- Held every first-generation STARTING acknowledgement only after the real phase
  transaction committed. The actual worker's launch gate requires that response
  before creation. Independent VM inspection requires a prepared quota workspace,
  no enrolled Docker container and no output before SIGKILL. SQL records one phase
  report and no container/exit evidence; no response replay can release the gate.
- Preserved the real lease and used a 120-second startup budget so natural lease
  expiry produces retryable WORKER_LOST instead of permanent STARTUP_TIMEOUT.
  The production reaper retains the issued expiry and quarantines capacity. A
  different VM kernel/daemon runs generation 2 and publishes exact identifying
  output. The old attempt remains LOST with no further phase, upload or completion.
- Reused the existing return/reassignment assertions: the old journal/filesystem
  is reconciled physically before readiness, capacity is released, and accepted
  manifest bytes/artifact ID/version/hash/size are unchanged by the returning node.
  Actual race gates passed: prestart crash 35.26 seconds, running-orphan return
  36.50 seconds. Tagged vet, formatting, shell syntax and diff checks passed.
- Review covered committed-versus-delivered phase state, blocked acknowledgement
  replays, actual process death, independent physical evidence, natural deadlines,
  retry classification, unchanged accepted output and scoped cleanup. No production
  code/protocol changed. Evidence:
  `.local/verification/linux-vm-prestart-crash{,-vet}.log`. The named prestart-crash
  row is verified; Docker-create/start ambiguity, server-process crashes/restarts
  and the broader release audits remain separate open work.

### R05n.1 — Qualified private Unix proxy to the real VM Docker daemon (2026-10-18)

- Added an internal standard-library-only Linux helper, cross-built by the VM
  wrapper and staged over existing strict SSH identities. It binds only a new
  mode-0600 Unix socket inside a canonical root-owned mode-0700 fixture root;
  upstream dialing is fixed to the VM's Unix Docker socket. No TCP Docker access,
  replacement of existing sockets, or raw error/body/configuration logging.
- Opt-in fixture configuration starts the helper before the real worker. Default
  workers keep their direct socket. Cleanup checks the helper PID, executable and
  exact root before stopping it; the worker's separate journal/quota mount and
  mTLS/storage paths retain their existing ownership boundaries.
- Actual red baseline failed with the missing-proxy transport error. The green
  strict-VM race gate passed in 4.99 seconds: real execution, upgraded Docker attach
  with complete stdout/stderr, exact CLI output download and physical cleanup.
  Tagged vet, formatting, shell syntax, diff checks and `make test lint smoke`
  passed. Review covered root/socket permissions, fixed Unix-only origin, streaming
  attachment, error redaction, startup exclusivity and scoped process cleanup.
- Evidence: `.local/verification/linux-vm-runtime-proxy-{red,green,vet,repository}.log`.
  This qualifies the real-daemon injection fixture, not the still-open lost-create
  or rejected-start deployment faults. No production execution/protocol behavior
  changed; the helper lives under internal test tooling.

### R05n.2 — Actual created container, rejected start and pre-acceptance absence (2026-10-18)

- Added explicit pass/reject-start modes to the private runtime fixture. Before
  forwarding a bounded create body, it requires this worker's labels and exact
  deterministic container name. It records an actual daemon HTTP 201 and Docker
  ID, then rejects only a matching start. Atomic snapshots record counters/ID
  without workload configuration, secrets or logs. Unknown modes fail startup.
- Actual VM observation before completion acceptance requires no enrolled Docker
  container, a still-prepared quota workspace and no output. The real worker seals
  RUNTIME_UNAVAILABLE, stopped=true, no exit/outputs and incomplete logs. CLI wait
  correctly renders FAILED and exits 1; its success-only test wrapper was replaced
  with an explicit expected-exit assertion. Production CLI behavior is unchanged.
- SQL verifies one STARTING report, one attempt/completion, no uploads/canonical
  result, strict capability and released reservation; physical workspace cleanup
  finishes. The red transparent-proxy run missed the required failure. Final race
  gates passed: rejected start 1.44 seconds, transparent execution/attachment 5.06
  seconds. Guard tests reject foreign worker/name, malformed attempt, oversized
  create and unknown mode before daemon mutation. Tagged vet, shell syntax,
  formatting, diff checks and `make test lint smoke` passed.
- Review covered actual creation versus rejected start, bounded ownership checks,
  unchanged real daemon replies, atomic evidence, no fabricated execution, failed
  CLI semantics and physical absence before capacity release. Evidence:
  `.local/verification/linux-vm-runtime-start-{red,final,guards,vet,repository}.log`.
  No production execution/protocol code changed. This closes dedicated startup
  rejection; lost create/start responses and remaining R05/release audits are open.

### R05n.3 — Actual committed Docker create reply lost (2026-10-18)

- Added an explicit drop-create-reply mode. The real daemon first returns HTTP
  201 with an actual ID; the proxy records that commit before its response can be
  copied. Its error hook hijacks/closes the client connection without sending a
  header or synthetic Docker response. The drop counter requires successful
  hijacking; otherwise the external fault assertions fail.
- Actual worker recovery observes the deterministic container name, validates
  that object and starts it. Counters prove one create request/commit, one lost
  reply and one forwarded start. SQL binds the accepted attempt to the same actual
  Docker ID with exit zero, one attempt/completion/OUTPUT artifact, strict scratch
  and released reservation. CLI verifies complete stdout/stderr and exact accepted
  artifact bytes/version. Physical container/workspace removal is awaited.
- Red unsupported-mode gate failed before execution. Actual race cases passed:
  lost create 4.64 seconds, transparent regression 5.13 seconds and rejected start
  1.54 seconds. Ownership/size/mode guard tests passed. Reviewed the pinned Go
  ReverseProxy source to confirm ModifyResponse precedes response header copying.
  Review also covered actual commit versus transport uncertainty, no duplicate
  mutation, matching accepted identity, redaction and bounded cleanup.
- Evidence: `.local/verification/linux-vm-create-reply-{red,green,guards}.log`.
  This closes the named real-create reply-loss row. Production worker/protocol
  behavior is unchanged; delayed visibility is separately covered by components,
  while remaining server-process faults and final release audits stay open.
- Tagged server/helper vet, formatting/diff checks and `make test lint smoke`
  passed. Evidence: `.local/verification/linux-vm-create-reply-{vet,repository}.log`.

### R05n.4 — Lost successful start reply after actual fast exit (2026-10-18)

- Added drop-start-reply mode. The proxy observes a real HTTP 204, then performs
  bounded read-only Docker inspections of that same ID before losing the reply.
  It requires exited status plus explicitly present stopped/exit-zero evidence;
  the inspect body is bounded and never logged. Only successful hijacking records
  a dropped reply. This exercises §11.1's same-container start under uncertainty.
- The workload appends one output marker and exits immediately. Actual counters
  require one create, one forwarded/committed start, one dropped start response
  and observed exit before the drop. Exact downloaded bytes independently reveal
  any repeated execution. SQL binds acceptance to Docker's original ID, one
  attempt/completion/output, strict capability and released capacity; complete
  stdout/stderr and physical container/workspace removal are also verified.
- Red unsupported-mode run failed before execution. Actual race cases passed:
  fast-exit lost start 1.64 seconds, pass 5.10, lost create 4.81 and rejected start
  1.53 seconds. `make test lint smoke` passed. Final current observer with explicit
  field-presence checks passed in 2.06 seconds; helper race guards, tagged vet,
  formatting and diff checks passed. Review covered real start versus observation,
  pre-drop exit timing, bounded immutable metadata reads, single marker, no restart,
  preserved accepted identity, redaction and scoped cleanup.
- Evidence: `.local/verification/linux-vm-start-reply-{red,green,repository,final,final-guards,final-vet}.log`.
  Production worker/protocol behavior is unchanged. These named runtime gates
  do not establish exactly-once side effects across attempts; remaining server
  process faults and final release audits stay open.

### R05o.1 — Qualified actual race-enabled server process (2026-10-18)

- Added a fixture that builds the current production server executable with race
  instrumentation and runs it as a separate owned process against the existing
  disposable schema and versioned bucket. It kills only its `exec.Cmd`, confirms
  actual exit, then reuses the same HTTP/mTLS endpoints, certificates and data.
  Failure to confirm exit aborts replacement; PID change proves a new process.
- Queued CLI identity/spec hash and zero-attempt state survive actual SIGKILL.
  A strict Linux worker also completes real mTLS registration, input staging,
  execution and accepted exact-version output through that child executable.
  The gate verifies one attempt/completion, worker identity, strict capabilities,
  released capacity and physical container/quota-workspace cleanup.
- Actual race cases passed: queued restart 6.41 seconds and registered-input
  execution 5.45 seconds, including executable build overhead. Tagged vet,
  formatting and diff checks passed. Controller execution is native to the test
  host; Linux controller packaging/TLS deployment remains R09. Jobs/datasets are
  prepared through the existing API fixture; all subsequent worker state changes
  and HTTP reads use the actual child server. No production code/protocol changed.
- Review covered real process ownership/terminal observation, endpoint reuse,
  scoped environment credentials, durable schema identity, real strict execution
  and cleanup. Evidence: `.local/verification/server-process-baseline{,-vet}.log`.
  This qualifies the new fixture; active unexpired work and post-assignment-commit
  process failure remain the next named R05 checks.
- Repository `make test lint smoke` also passed. Evidence:
  `.local/verification/server-process-baseline-repository.log`.

### R05o.2 — Actual server restart preserves live work and resumes periodic reaping (2026-10-18)

- Established fresh RUNNING renewal for a held strict-VM job with two others queued.
  Actual SIGKILL/restart retains native controller HTTP/mTLS ports, certificates,
  schema and bucket. Renewal after confirmed old-process exit must preserve the
  exact attempt/container/session and running Docker state; committed job-event
  history remains byte-identical and both queued jobs retain zero attempts.
- Released the first job and verified it and the queued job complete through the
  replacement executable, with exact own-job-ID output and accepted versions. The
  first retains its original attempt. A third held job then receives a fresh lease;
  actual worker death leaves its container alive. The replacement server, with no
  further restart or SQL deadline edits, reaps natural expiry as WORKER_LOST and
  quarantines capacity. Finished time must follow the unchanged issued expiry.
- Worker return reconciles physical state and releases quarantine; earlier accepted
  manifests/attempt identities remain unchanged. All three quota workspaces and
  enrolled-container inventory are checked. This proves resumed periodic reaping,
  not just startup cleanup of already-expired rows. Child race reports now halt
  and explicitly fail the parent, including when SIGKILL is intentional; unexpected
  early child exit also fails ownership validation.
- Final race cases passed: active restart/reaper 65.87 seconds (including build and
  natural expiry), queued restart 8.33 and registered-input execution 5.32 seconds.
  Tagged vet, formatting/diff checks and `make test lint smoke` passed. Review
  covered actual process replacement, direct worker reconnection, post-crash renewal,
  immutable history, no invented attempts, natural reaping and scoped cleanup.
  Evidence: `.local/verification/server-process-restart-{final,final-vet,repository}.log`.
- Controller execution is native to the host, with dedicated strict Linux workers;
  Linux controller packaging/TLS deployment remains R09. No production code/protocol
  changed. The server-restart fault row is verified for this topology; assignment-
  commit reply loss and remaining contract/benchmark/deployment/tutorial audits stay
  open. Input URL signing performs no storage I/O, so that next crash checkpoint
  requires a response-delivery barrier rather than a storage-only pause.

### R05o.3 — Qualified mTLS response barrier to the actual executable (2026-10-18)

- Added a private loopback bridge for generated unary worker RPCs. Generated
  response descriptors avoid duplicating production handlers; backend validation
  and all worker-state mutations remain in the actual child executable. A hook
  can observe a committed response before forwarding it to the worker.
- The frontend requires a verified TLS 1.3 chain and exact enrolled client-leaf
  fingerprint before using its test-owned copy of that same backend credential.
  Missing/unverified peers, missing/null leaves, older TLS and foreign leaves are
  rejected. Message/header limits match the worker listener; no payload/grant/key
  logging or authority rewriting is introduced. This is not a public product API.
- Actual strict-worker race baseline passes complete registration, registered-input
  staging, execution and exact-version accepted output in 9.43 seconds, including
  instrumented server build. Final identity guards, tagged vet, format/diff checks
  and `make test lint smoke` passed. Review covered fixed-credential delegation,
  descriptor/wire preservation, propagated deadlines, child-owned state and cleanup.
  Evidence: `.local/verification/server-process-bridge-{baseline,identity-final,vet,repository}.log`.
  No production code/protocol changed; post-commit assignment delivery failure
  remains the next gate now that its forwarding fixture is verified.

### R05o.4 — Actual server crash after committed assignment, before receipt (2026-10-18)

- Held all committed acquisition responses at the qualified mTLS bridge. SQL and
  physical VM checks require one durable unstarted assignment/request/reservation,
  no phase report/container/workspace/exit and no accepted result before SIGKILL.
- Replaced the owned actual server after confirmed exit on its original ports.
  Held replies are discarded, so recovery requires a fresh RPC to the replacement.
  The strict worker reuses the exact nonce/session and original attempt/generation;
  frozen spec and registered input identity survive, without restarting authority.
- Actual race gate passed in 12.06 seconds, including executable build. Lease
  remaining fell from 30,000 to 28,788 ms. The same attempt completed with one
  accepted output/completion, exact source/version download, released strict
  capacity and observed physical cleanup. Tagged vet, format/diff checks and
  `make test lint smoke` passed. Evidence:
  `.local/verification/server-assignment-crash-{final,vet,repository}.log`.
- Corrected a test-only artifact assertion to query `completion_artifacts` after
  the initial run reached successful replay/completion but failed its SQL check.
  No production behavior/protocol changed. Review covered barrier delivery order,
  concurrent retries, immutable evidence, exact request identity, real process
  replacement and the absence of lease/state rewrites. The named §17 assignment
  crash row is closed for the documented host-controller/strict-Linux topology;
  remaining completion-response, contract, benchmark and deployment gates stay open.

### R05o.5 — Actual server crash after accepted completion, before receipt (2026-10-18)

- Withheld every real completion response at the qualified mTLS bridge. SQL proves
  accepted original success and exact sealed ID/hash/manifest before SIGKILL; a
  CLI download already returns the accepted immutable version and source bytes.
- Replaced the owned executable on its original endpoints after confirmed exit,
  discarding held replies. The strict Rust worker replays its complete sealed
  request and receives the identical acknowledgement from the replacement before
  physical container/quota-workspace cleanup completes.
- The job, attempt, completion, reservation, all events and accepted artifact
  bindings remain byte-identical as a canonical JSON snapshot. A second download
  keeps the same attempt/artifact/version/hash/length and exact registered bytes.
  No duplicate attempt/completion/output or extra lifecycle event appears.
- Actual race gate passed in 9.74 seconds, including executable build. Tagged vet,
  format/diff checks and `make test lint smoke` passed. Evidence:
  `.local/verification/server-completion-crash{,-vet,-repository}.log`.
  Review covered post-commit positioning, withholding concurrent retries, exact
  payload/acknowledgement replay, immutable canonical state and observed physical
  cleanup. No production behavior/protocol changed. The named §17 completion-
  response fault is closed on the documented host-controller/strict-Linux topology.

### R05p — Consolidated submission and cancellation fault audit (2026-10-18)

- Reconciled §21.4's exact 100-request requirement with both existing HTTP and
  store gates. Strengthened HTTP assertions to require exactly one creation,
  identical job identity on lost-reply retry without registry availability, and
  one total durable job/key/event with the key bound to the original job.
- Replaced SQL-seeded cancellation in the deterministic ordering gate with the
  actual `RequestCancellation` transition. Both forced commit orders now replay
  three cancellation/completion pairs, preserving the first accepted outcome and
  manifest, event sequence, one attempt/completion/completion event, released
  capacity and exactly the expected cancellation intent/audit. Database terminal
  rewrite rejection remains covered. The separate six-fixture concurrent race,
  identical-completion contention and HTTP cancellation regressions also pass.
- Targeted real-PostgreSQL race suite passed: API 1.911 seconds, store 4.521 seconds.
  Tagged vet, format/diff checks and `make test lint smoke` passed. Evidence:
  `.local/verification/fault-matrix-submit-cancel-{final,vet,repository}.log`.
  Review checked exact request counts, actual transition ordering, replay identity,
  canonical success/cancellation separation, complete event/audit accounting and
  the distinction between handler/database tests and dedicated physical VM gates.
- Every §17 fault row and §21.3 runtime scenario now has recorded passing evidence
  on the documented native host controller/strict Linux-worker topology. R05 is
  complete within that boundary; packaged Linux controller/TLS deployment remains
  R09. README now points to this audit and the already completed real CPU evaluation.
  No production behavior/protocol changed; R06/R08/R09/R10 remain open.
  R02 also retains its distinct submitted-multipart interruption/stale-completion
  cases; closing generic process/dependency faults does not close those specialized
  transfer demonstrations. Configurable threshold/part sizing is already implemented.

### R02k — Submitted multipart transfer interrupted by actual agent death (2026-10-18)

- Added a two-independent-VM gate for the submitted 65 MiB output. Its storage
  front reads 64 KiB of the second actual PUT body while real S3 independently
  reports exactly the acknowledged 8 MiB first part. The original workload exited
  before its enrolled Rust agent is killed; no fabricated assignment or timestamp
  edits position the fault.
- Natural lease expiry yields LOST/WORKER_LOST and quarantined old capacity. The
  other strict worker executes generation 2 and publishes all nine parts. No old
  multipart completion, verified output or attempt completion appears. A full
  exact-version CLI download checks the replacement's distinct attempt-derived
  source size/hash, rather than just trusting a publication response.
- Returning the old agent preserves its real journal/quota filesystem and must
  remove its old container/workspace before observed READY/released capacity.
  Two database snapshots preserve the accepted manifest byte for byte; a second
  complete download preserves attempt/artifact/version/hash/length. History stays
  at two attempts and one completion. Abandoned parts retain the existing R03
  grace/abort policy; this is retry execution, not resumed predecessor authority.
- Final actual race gate passed in 37.17 seconds including natural loss, with
  68,157,477 accepted bytes. Tagged vet, format/diff checks and `make test lint smoke`
  passed. Evidence:
  `.local/verification/multipart-interruption-{verified,verified-vet,repository}.log`.
  Initial test-only readiness column names and mixed CLI/database JSON formatting
  assertions were corrected before the final complete run. No production behavior
  changed. Review covered real part/body evidence, scoped SIGKILL, unchanged lease,
  independent replacement, strict claims, bounded waits and physical cleanup.
  R02 retains its separate fully uploaded stale-completion gate.

### R02l — Fully uploaded stale multipart completion after replacement (2026-10-18)

- Submitted the same attempt-distinct 65 MiB workload to two strict independent
  Linux VMs. Delayed the actual original sealed completion before acceptance,
  requiring all nine parts, a completed exact backend version and verified artifact
  first. Full-byte verification checks the original source size/hash; real stopped
  exit-zero execution remains FINALIZING without an accepted completion/result.
- Killed the original agent and preserved its natural lease. The other VM publishes
  a generation-2 nine-part result with distinct attempt-derived bytes. Three exact
  old completion replays use the real mTLS listener, enrolled leaf and original
  session/generation; each is ALREADY_TERMINAL/LOST with no accepted manifest.
  Accepted job/event/version snapshots remain identical across those RPCs, retaining
  exactly two attempts and one accepted completion.
- Restarted the old worker on its existing journal/quota filesystem and verified
  physical container/workspace cleanup plus released capacity/new READY session.
  The accepted manifest and two complete CLI downloads keep the replacement's
  attempt/artifact/version/hash/length; the old exact version remains diagnostic
  data. Cleanup history can advance legitimately after stale replay, so history
  snapshots bracket the RPCs and canonical-result checks also bracket return.
- Actual race gate passed in 37.65 seconds including natural expiry, with
  68,157,477 accepted bytes. Tagged vet, format/diff checks and `make test lint smoke`
  passed. Evidence: `.local/verification/multipart-stale{,-final-vet,-repository}.log`.
  Review covered genuine completed multipart bytes, sealed identity, authentication,
  natural fencing, independent execution, repeated stale rejection, immutable
  acceptance and physical cleanup. No production behavior/protocol changed.
- R02 is complete with this gate, R02k's actual mid-part interruption/retry,
  submitted lost-reply recovery, configurable bounded plans and R03's scheduled
  abandoned-upload cleanup. README, multipart guide and release checklist are
  reconciled. Broader contracts/model/schema, measurements, Linux-controller
  deployment and tutorial remain R06/R08/R09/R10; v0.1 remains active.

### R06a — Published Job JSON Schema with offline contract checks (2026-10-18)

- Added self-contained `schema/job.schema.json` using draft 2020-12, covering exact
  closed fields, required values, ranges, bounded arrays/maps, retry enums and
  reserved environment names. It preserves existing optional/default behavior,
  including omitted placement/grace and omitted/empty networking. The example's
  editor association is a comment, avoiding an unsupported `$schema` job field.
- Tests first failed on the missing published artifact, then passed standards
  compilation and positive/negative fixtures paired with the actual parser.
  Recursive typed-field parity detects future fields omitted from the schema.
  Semantic cases explicitly retain parser-only byte limits, combined argv count,
  path cleanup/overlap, duplicate output names and ordered backoff. Runtime parsing,
  authorization, dependency resolution and resource admission are unchanged.
- Added pinned Apache-2.0 `jsonschema/v6` 6.0.2 for tests; its compiler accepts only
  registered local resources and cannot fetch mutable remote schemas or arbitrary
  files. Production dependency listings confirm neither validator nor its upstream
  regexp example-test module enters either binary. `go mod tidy -diff` is clean;
  only the validator requirement and its/upstream-test checksums were added.
- Full spec race tests, repository `make test lint smoke`, formatting/diff and
  module checks passed. Evidence:
  `.local/verification/job-json-schema-{red,green,final,repository,tidy,production-deps}.log`.
  Review covered supported draft keywords, required-versus-default fields, local
  references, byte/code-point semantics, exact field parity and dependency scope.
  README/contracts/release checklist are aligned. Sweep/local-template schemas and
  the wider R06 API/invariant/interleaving audit remain open.

### R06b — Published server and CLI-local Sweep schemas (2026-10-18)

- Added adjacent draft-2020-12 schemas for server embedded-template submissions
  and CLI local-template authoring. Shared Job/matrix/failure-policy references
  preserve one set of field/range definitions. Server objects reject every local
  filename field; only the CLI can resolve a file before producing the server form.
- Kept existing effective-source compatibility: an empty filename can accompany
  an embedded Job, while two effective sources or an empty filename alone fail.
  Both schemas preserve optional false flags and repeated parameter values as
  distinct children. Cancellation of running siblings requires explicit failFast.
  Matrix dimensions/value counts, reserved environment keys, concurrency, embedded
  Job bounds and exact closed server field sets have paired decoder/schema checks.
- Tests first failed on missing published artifacts, then compiled both schemas
  with an offline resource allowlist. Positive local/embedded examples and negative
  policy cases pass. Semantic-boundary fixtures retain runtime matching-project,
  cross-dimension product, expanded-byte and UTF-8 checks. Typed server field parity
  catches drift; the CLI example points editors to the local schema via a comment.
- Full spec race suite passed in 3.965 seconds; actual CLI validation reports 27
  children. Repository `make test lint smoke`, formatting/diff checks also passed.
  Evidence: `.local/verification/sweep-json-schema-{red,green,final,cli,repository}.log`.
  Review covered relative reference resolution, no network fallback, local/server
  trust boundaries, effective template sources, default-false conditional semantics
  and preserving matrix order/repetition. No production parser/admission/protocol
  behavior changed and no further dependency was added. README, contracts, D02 and
  release checklist are aligned. R06 still requires generated invariant interleavings
  and consolidated CLI/HTTP/gRPC/database evidence; v0.1 remains active.

### R06c — Generated PostgreSQL lifecycle interleavings (2026-10-18)

- Added an independent one-attempt lifecycle oracle and a PostgreSQL adapter:
  32 reproducible seeds, 24 commands each. Fixed prefixes guarantee cancellation
  and expiry cuts between STARTING, RUNNING, FINALIZING, upload declaration and
  verification; deterministic random tails broaden command ordering. Failures
  print seed, trace, step, preceding state and expected decision.
- After each command, compare exact target state/intent, current and accepted
  ownership, attempt/declaration/artifact/completion counts, generation 1,
  resource charges including quarantine, active ownership and capacity. The target
  requests the whole worker and competing work must not acquire capacity while
  that assignment is live. Spec/hash/resource expectations are captured before
  admission, independently of the returned or persisted projection.
- Fresh accepted renewals must advance persisted authority and return the same
  bounds. Saved renewal replays cannot extend the DB lease or borrow a later
  request's grant; initial rejections stay rejected. Non-renewing operations
  preserve issued lease time, and unchanged phases preserve their deadline.
- Success manifests are checked against submitted spec/hash, bound authority and
  the fixture's exact output version/hash/size. Accepted completion request,
  digest, response and durable evidence stay frozen. Cancellation responses carry
  no canonical manifest; their stored history is checked separately. Seed 1 waits
  for natural expiry of the original terminal lease and then replays the exact
  accepted completion without rewriting frozen history.
- Review identified preparation macro cuts, missing original replay bounds,
  unreachable expired-terminal replay, self-referential manifest/resource checks
  and incomplete quarantine assertions. These were addressed before commit.
  The initial DB run also caught a test request exceeding the reaper's batch bound;
  the stronger response check caught the cancellation-response assumption. No
  production lifecycle, admission, API or protocol behavior changed.
- The generated race gate and `make test lint smoke` pass. Evidence is under
  `.local/verification/lifecycle-model-{oracle,db-red,db-green,db-final,db-verified,db-release,repository}.log`.
  The final generated DB gate took 41.589 seconds, including the real terminal
  lease wait. See [scope and reproduction](../design/lifecycle-model.md).
- This is bounded single-attempt sequential exploration. Accelerated live expiry,
  a cancelled DB context and metadata-verification fixtures do not substitute for
  natural live expiry, actual network/runtime loss or object-byte validation.
  Existing race/rollback and real-worker gates remain necessary. The consolidated
  CLI/HTTP/gRPC requirement coverage and wider invariant audit keep R06 open;
  benchmarks, Linux deployment/packaging and the tutorial remain R08/R09/R10.

### R06d — Protocol evolution gate and consolidated contract audit (2026-10-18)

- Audited spec §§4–16/21.1–2 against the CLI, HTTP routes, all 11 worker RPCs,
  ownership invariants, transaction tests and linked runtime/storage records.
  [The contract audit](contract-audit.md) distinguishes current executions from
  reused evidence and identifies the remaining gaps instead of closing R06 from
  test names alone.
- Added an explicit Go → generated Rust → Go unknown-field fixture. It injects
  varint/bytes/fixed32/fixed64 data at Assignment and nested authority levels,
  requires unknown data before Rust runs, and compares all known fields against
  the ordinary golden afterward. Unknown data may be retained or discarded;
  no transparent-proxy guarantee or production wire change is introduced.
- The protocol script first failed on the missing fixture commands, then passed
  normal, future-field, recovery-page, multipart and completion-digest/rejection
  parity gates. Negative checks confirmed that the source gate rejects missing
  unknown data and the result gate rejects changed known authority, while allowing
  a peer to retain unknown fields. A fresh-context review found no substantive
  fixture issues. Cross-model review was skipped for autonomous execution.
- A focused PostgreSQL race run passed 36 top-level store/HTTP/mTLS lifecycle
  tests with zero skips/failures. Output inspection caught an incorrectly named
  authentication selector; the actual `TestMTLSWorkerIdentityAndLiveRevocation`
  ran separately and passed, including real oversized-message rejection. The
  two runs establish 37 executed cases, not an assumed selector count.
- `make generate-check` passed with no generated changes. Standard repository
  gates and final log inventory are recorded alongside this slice's evidence:
  `.local/verification/protocol-evolution-{red,green,negative}.log` and
  `r06-contracts-{database,auth}.jsonl`, `r06-contracts-{generation,repository}.log`.
  Updated protocol documentation removes stale claims that Rust transfers and
  completion are pending.
- R06 remains open for the durable-write-boundary inventory, including original
  sweep admission/log catalog rollback, and a descriptor-complete RPC identity
  test (the existing hand-maintained table omits multipart part grants). The
  audit maps previously verified endpoints without claiming they all ran here.
  R08/R09/R10 and the whole v0.1 goal remain active.

### R06e — Descriptor-complete worker host-binding test (2026-10-18)

- Replaced the hand-maintained request list with fixtures keyed by every RPC in
  the generated WorkerService descriptor. The test asserts each fixture's exact
  input type, matching host acceptance, spoofed host rejection, missing identity
  rejection and rejection of unsupported request types.
- The strengthened test first failed because multipart `GrantUploadPart` had no
  fixture (10 fixtures versus 11 RPCs). Adding that request closes the omission;
  future RPC additions now fail until their host-binding case exists. Targeted
  race tests pass all 11 methods and the existing nested inventory/renewal checks.
- A fresh-context review found no substantive issues. This tests the shared
  interceptor's host extraction/binding, not full authority/session validation or
  a real TLS handshake; the independently executed R06d mTLS gate covers those
  transport identities and live revocation. No production behavior changed.
- Evidence: `.local/verification/r06-rpc-identity-{red,green,repository}.log`.
  Updated the contract audit and release checklist. Source inspection also clarified
  that log catalog registration performs one INSERT and commits, without a separate
  job-event write; its remaining fault gate must target insertion/commit boundaries.
  R06 still requires the durable-write inventory and final evidence reconciliation;
  the wider v0.1 goal remains active.

### R06f — Original sweep admission write/commit rollback (2026-10-18)

- Added a real PostgreSQL fault matrix for `SubmitSweepResolved`: AFTER insertion
  of the request key, sweep, both children, each of their two input bindings and
  each submitted event, plus a deferred constraint-trigger failure from Commit.
  All 11 cases independently assert the pending row-count prefix in the injected
  exception, so an earlier validation failure cannot stand in for the named fault.
- Complete row snapshots discover every table in the isolated fixture schema and
  read them at repeatable-read isolation. Failed admission preserves worker
  permissions/credentials/history, scheduler state, unrelated queued work,
  registered dataset metadata and all other stored rows. Fault installation
  explicitly refuses schemas outside the pool's disposable `test_` search path.
- Removing the fault must allow the exact same key/request to create the complete
  sweep. Persisted specs/hash, nondefault CPU/memory/scratch/priority, enabled
  fail-fast/cancel-running policies, concurrency, immediate queue eligibility,
  binding positions/mounts and event sequences match the submitted fixture.
  Exact replay preserves identity/time/ordered children and every stored row.
- Review identified incomplete hard-coded snapshots, insufficient recovery-field
  checks, missing queue-eligibility assertions and default-valued policy fixtures.
  The final review also tightened the fixed admission time window and bound policy
  expectations directly to the submitted fixture; these findings were addressed
  before commit. Dataset verification is a fixed metadata
  callback; this gate does not replace real storage-byte or worker execution tests.
- The final 11-case race gate passed in 4.429 seconds. A test-only Go overlay with
  the request-key fault disabled fails with the intended missing-boundary message;
  tracked sources remain unchanged. Repository test/lint/smoke passed, with final
  lint after strengthening the integration fixture. Evidence:
  `.local/verification/r06-sweep-rollback-{initial,verified,final,control,repository,lint}.log`.
- Added [transaction rollback scope/reproduction](../design/transaction-rollback.md) and
  updated the contract audit. Production admission and wire behavior did not
  change. Log catalog insertion/commit coverage and the broader durable-write
  inventory/evidence reconciliation keep R06 and the full v0.1 release active.

### R06g — Log catalog insertion/commit rollback and sequence recovery (2026-10-18)

- Added real `RegisterLogSegment` failures after its single INSERT and from
  deferred Commit, with an existing range 1–3 before the attempted range 4–6.
  Each injected exception must observe two pending ranges ending at sequence 6;
  the operation must not return an accepted mutation alongside the error.
- Both failures preserve complete rows from every fixture-schema application
  table, including the earlier segment, verified object metadata, authority,
  reservation and job state. Removing the fault permits the same request UUID
  and content to register the exact range/artifact. Only catalog rows change,
  the existing segment remains byte-identical, replay changes no rows, and the
  next contiguous range 7–9 registers successfully.
- Schema guards restrict intentional fault triggers to the disposable fixture.
  A fresh-context review found no substantive issues. The verifier remains a
  metadata fixture; no storage-byte, physical execution or network proof is claimed.
- Both fault cases and existing idempotency/contiguity/foreign-kind/cancellation
  regressions passed with the race detector (2.686 seconds). A test-only overlay
  disabling the insert fault fails for the expected missing-boundary reason.
  Final lint passed. The earlier repository test/lint/smoke gate in this turn
  also passed; this second slice changes only integration tests/documentation.
  Evidence: `.local/verification/r06-log-rollback-{initial,final,control,lint}.log`.
- Updated [rollback scope and inventory](../design/transaction-rollback.md) and the contract
  audit. The inventory now names the remaining single-job admission, cancellation
  and phase write/commit boundaries, then the other core operations. These two
  completed rollback gates do not close all of R06 or the full v0.1 release.

### R06h — Single-job admission write/commit rollback (2026-10-18)

- Added six real PostgreSQL cases: AFTER request-key/job/both input-binding/event
  writes and deferred Commit. Each fault must expose the independently expected
  pending-row prefix; every fixture-schema application row remains unchanged.
- Same-key recovery validates exact resolved spec/hash, a distinct original
  request hash, nondefault resource/priority columns, immediate eligibility within
  fixed DB timestamps, input mounts/events and absent attempt/result/sweep/parent
  links. Exact replay must be marked replay and preserve response and rows;
  conflicting payloads cannot reuse the key or mutate state.
- Reused the schema-isolated admission fault helper, renaming its test-only
  function/trigger to describe both job and sweep admission. Combined job/sweep,
  admission-limit and concurrent submission regressions passed in 7.463 seconds.
  Review found the missing retry-parent null assertion; the final six-case race
  gate with that check passed in 3.521 seconds.
- A test-only overlay disabling the key fault fails for the intended missing-
  boundary reason. Standard repository test/lint/smoke passed. Evidence:
  `.local/verification/r06-job-rollback-{initial,final,reviewed,control,repository}.log`.
  Dataset verification remains a metadata callback, not real object-byte evidence.
- Updated rollback scope/inventory and the contract audit. Production behavior
  did not change. Cancellation/phase write coverage and the remaining operation
  inventory/evidence reconciliation keep R06 and the whole v0.1 goal active.

### R06i — Cancellation write/commit rollback from all mutable states (2026-10-18)

- Added 12 real PostgreSQL cases: intent UPDATE, event INSERT, audit INSERT and
  deferred Commit from QUEUED, RETRY_WAIT and ACTIVE. Exception details must
  independently show the correct pending state/intent/sequence/event/audit prefix;
  complete rows from all fixture-schema application tables survive failure.
- Retry permits only intended target state/intent/event sequence/terminal-clock
  changes plus one event and audit. Attempts, reservations, authority, workers,
  immutable job fields and unrelated jobs remain unchanged. Existing API audit
  history is produced through IssueToken (raw token discarded), so preservation
  is not tested against an empty table. Prior histories remain byte-identical.
- The initial test incorrectly required identical QueueDiagnostics.AsOf samples.
  GetJob deliberately reads fresh DB time. The revised test bounds each sample
  to its request's fixed database window and compares all remaining diagnostic
  content strictly, alongside unchanged stored rows. Terminal/event/audit clocks
  also use the request window. Review prompted seeded audit history and those
  clock checks; the reconciled review found no substantive issues.
- The reviewed race run, including existing state/replay/event-failure and
  cancellation/completion contention tests, passed in 7.296 seconds. A test-only
  overlay with the intent fault disabled fails for the expected missing-boundary
  reason. Final lint passed; the earlier repository test/lint/smoke gate in this
  turn passed. This slice changes only integration tests and documentation.
  Evidence: `.local/verification/r06-cancel-rollback-{initial,green,final,reviewed,control,lint}.log`.
- RETRY_WAIT fixture setup accelerates a private lease and invokes real reaping;
  no natural expiry or physical worker-stop proof is claimed. Updated rollback
  scope/inventory and the contract audit. Phase reports and the remaining core
  write inventories/evidence reconciliation keep R06 and the full release active.

### R06j — Phase-report write/commit rollback and evidence recovery (2026-10-18)

- Added 26 PostgreSQL cases: claim/attempt/job-sequence/event/deferred-commit
  faults on four forward paths, plus claim/commit faults on three fresh same-phase
  paths. Exceptions expose the exact pending mutation prefix and unchanged lease.
  Execution/finalization deadlines use submitted timeout budgets within fixed DB
  request windows; startup/same-phase acknowledgements preserve the old deadline.
- Complete fixture-schema rows survive each failure. Same-event recovery checks
  exact phase/container/exit evidence, claim/event identity, append-only history,
  timestamps and unchanged ownership/capacity/spec/unrelated rows. Another active
  attempt seeds preservation checks. Exact replay is inert; changed valid evidence
  conflicts. Review caught the missing container-only conflict probe; that probe
  was added and the reconciled review found no remaining substantive issues.
- The 26 cases plus existing phase lifecycle/deadline, fast-exit/conflict,
  cross-attempt contention, event-failure and cancellation rollback regressions
  passed with the race detector in 15.615 seconds. The initial phase-only run
  passed in 11.124 seconds. A test-only overlay disabling the claim fault fails
  for the intended missing-boundary reason. Standard test/lint/smoke passed.
  Evidence: `.local/verification/r06-phase-rollback-{initial,final,control,repository}.log`.
- Renamed the shared test-only history append assertion to describe its use by
  both cancellation and phases. Production behavior did not change. Updated the
  rollback inventory and contract audit. These metadata gates do not prove physical
  execution or close the remaining core-operation inventories and R06 reconciliation.

### R06k — Lease-renewal batch write/commit rollback (2026-10-18)

- Added five PostgreSQL faults: request claim, both eligible lease updates,
  response-history update and deferred Commit. Exception details show the expected
  lease/response prefix; errors expose no grants and preserve every fixture-schema
  application row. An earlier three-assignment renewal seeds real replay history;
  the third active assignment remains outside the new two-lease batch.
- Same-request recovery checks caller order, authority, exactly 30-second grants,
  DB-bounded server time, unchanged phase deadlines, committed expiries and exact
  response-history body/identity/time. Full-schema comparison permits only the
  target lease expiries and one appended history row. Prior history, unrelated
  authority, phase, capacity and immutable rows remain strict.
- Reordered replay preserves original grant bounds with request-bounded fresh
  ServerTime and no stored mutation; changed generation conflicts without grants
  or mutation. Fresh-context review found no substantive issues. These are DB
  metadata assertions, not worker/network deadline proof.
- The initial five cases passed in 3.390 seconds. The complete lease-renewal race
  suite passed in 5.926 seconds, covering overlapping/concurrent batches, takeover,
  lock independence, expiry/rejections, mixed decisions and fresh-time behavior.
  A test-only overlay disabling the claim fault fails for the intended missing-
  boundary reason. Final lint passed; repository test/lint/smoke passed earlier in
  this turn. This slice adds only integration tests and documentation. Evidence:
  `.local/verification/r06-lease-rollback-{initial,final,control,lint}.log`.
- Updated rollback scope/inventory and contract audit. Production behavior is
  unchanged. The remaining operation inventories and final evidence reconciliation
  keep R06 and the complete v0.1 release active.

### R06l — Assignment write/commit rollback and project rotation (2026-10-18)

- Added seven PostgreSQL faults for assignment without blockers: attempt,
  reservation, job state/counter/sequence, event, scheduler cursor, response and
  deferred Commit. Exceptions expose the expected mutation prefix and bounded
  lease/startup deadlines. Failure exposes no result and preserves all application
  rows, including an existing live assignment and replay/event history in a
  different project.
- Same-request recovery verifies one generation-1 assignment, the submitted
  canonical spec and nondefault resources, exact 30-second lease/137-second
  startup, DB-bounded time and queue wait, persisted ownership/defaults/reservation,
  event, request/hash and cursor. Appended rows retain all prior rows; only the
  target lifecycle fields and cursor may otherwise change. Replay preserves the
  assignment/deadlines and stored rows without another rotation or queue sample.
- The initial test compared the original YAML retry list against the canonical
  stored job. Canonicalization sorts that unordered set; the corrected test
  decodes its independently computed submitted canonical representation. The
  seven-case gate then passed in 3.791 seconds. Review prompted independently
  checking the stored request hash against the literal operation tag; the final
  reviewed gate passed in 4.365 seconds with no remaining review findings.
- Acquisition, blocker, rotation and queue-timing regressions passed with the
  race detector in 13.905 seconds. A test-only overlay disabling the attempt
  fault fails for the expected missing-boundary reason. Final lint passed;
  repository test/lint/smoke passed earlier in this turn. Evidence:
  `.local/verification/r06-assignment-rollback-{initial,green,final,reviewed,control,lint,lint-final}.log`.
- Production behavior did not change. Updated the inventory with explicit open
  no-work response/commit and diagnostic INSERT/ring-replacement boundaries.
  These metadata checks do not prove physical execution. R06 and the complete
  release remain active while those and the wider operation audit remain open.

### R06m — No-work response/commit rollback and stable replay (2026-10-18)

- Added four real PostgreSQL cases: response INSERT and deferred Commit for
  QUEUE_EMPTY and draining WORKER_NOT_READY. Each fault observes a new pending
  request and unchanged prior assignment/lease/phase/cursor. Failure exposes no
  result and preserves complete application rows in the isolated fixture.
- Recovery with the same request changes only one appended history row. The test
  independently checks host/session/request, reason, null attempt, operation hash
  and DB-bounded creation time, retaining every prior row. After new work arrives
  and readiness returns, replay stays no-work and changes no rows or rotation;
  a fresh request can acquire work.
- The initial four cases passed in 2.910 seconds. The final race regression run,
  including assignment rollback, no-work replay, nonrevival and scheduler response
  failure, passed in 5.849 seconds. Fresh-context review found no substantive
  issues; cross-model review was skipped in this autonomous run. An overlay
  disabling the response fault fails for the intended missing-boundary reason.
  Standard repository test/lint/smoke passed. Evidence:
  `.local/verification/r06-no-work-rollback-{initial,final,control,repository}.log`.
- Production behavior did not change. Updated rollback/contract audit scope.
  Diagnostic INSERT/ring replacement and the remaining operation inventories
  still require reconciliation; these metadata checks do not complete R06 or v0.1.

### R06n — Diagnostic insertion/ring replacement and acquisition rollback (2026-10-18)

- Added 13 real PostgreSQL cases: diagnostic INSERT and full-ring oldest-slot
  UPDATE, every later assignment write/Commit, or both diagnostics plus no-work
  response/Commit. The shared fault helper now exposes complete pending diagnostic
  rows and can target either write branch. Failure requires the exact injected
  error, an empty result, the expected observation/request prefix and unchanged
  complete application rows, including restoration of an evicted history entry.
- Two stale histories exercise a vacant slot and the full 16-entry ring. New
  rows have exact provenance/reason/counter/slot, IDs above prior history despite
  rollback gaps, and a shared database-bounded selection timestamp. A third job's
  fresh history, another project's active assignment and all prior data remain
  strict. Fixture timestamps are aged explicitly, not evidence of natural cooldown.
- Same-request recovery verifies only the two expected diagnostic slots change,
  exact response/hash/time and assignment capacity/ownership/event/cursor or
  no-work result. Prior append-only rows survive. Replay preserves all stored rows
  and the complete assignment except request-bounded fresh ServerTime, or returns
  the exact no-work response. No runtime/storage proof is claimed by these fixtures.
- The initial 13 cases passed in 6.363 seconds. Acquisition, blocker history/schema,
  scheduler and timing race regressions passed in 21.598 seconds. Fresh-context
  review found no substantive issues; cross-model review was skipped in this
  autonomous run. Disabling the ring-update fault with an overlay fails for the
  intended missing-boundary reason. Final lint passed; repository test/lint/smoke
  passed earlier in this turn. Evidence:
  `.local/verification/r06-diagnostics-rollback-{initial,final,control,lint}.log`.
- Updated the rollback/contract audit and named the next bounded session/alias
  and heartbeat-cleanup write inventories. Production behavior did not change.
  Those and the wider operation/evidence audit keep R06 and the full release active.

### R06o — First-session and registration-alias rollback (2026-10-18)

- Added nine real PostgreSQL cases: five first-session write/commit boundaries
  (session, worker claims/readiness, registration alias, audit, deferred Commit),
  plus alias INSERT/commit for existing REGISTERING and READY sessions. The exact
  injected exception must expose the pending write prefix; errors expose no session
  and leave complete fixture-schema application rows unchanged.
- Recovery uses smaller nondefault claims and strict quota capability. Assertions
  check session generation/hash/defaults, worker readiness/capacity/capabilities,
  alias/audit identity and DB-bounded creation/liveness time. Hash encoding is
  independent of Registration.hash and its tags, excludes the request UUID and
  sorts capability order. Prior history, provisioned limits/permissions and an
  unrelated active assignment remain strict.
- Alias fixtures explicitly establish readiness before faulting. Only one alias
  row changes on recovery; reversed capability order preserves replay identity,
  while session/capacity/cleanup/readiness/clock remain unchanged. Exact replay is
  inert and a changed valid CPU claim conflicts without mutation.
- The initial nine cases passed in 4.173 seconds. Registration, heartbeat and
  recovery race regressions passed in 6.588 seconds. Fresh-context review found
  no substantive gaps; cross-model review was skipped in this autonomous run.
  Disabling the ready-session alias fault with a test-only overlay fails for the
  intended missing-boundary reason. Repository test/lint/smoke passed. Evidence:
  `.local/verification/r06-registration-rollback-{initial,final,control,repository}.log`.
- Updated rollback/contract scope. Production behavior did not change. Takeover
  fencing, heartbeat cleanup and the remaining operation/evidence inventories keep
  R06 and the full v0.1 release active; no physical readiness proof is claimed here.

### R06p — Heartbeat cleanup and ordinary-refresh rollback (2026-10-18)

- Added 11 real PostgreSQL cases: each reservation release/cleanup flag for two
  predecessors, session sequence, worker readiness/liveness, audit and deferred
  Commit (eight), plus sequence/worker/Commit for an already READY worker refresh
  with no new audit (three). Ordinal faults count pending writes rather than
  assuming Go map iteration order; pair-validity and all expected sequence/hash/
  readiness/clock/audit prefixes are asserted before full-schema rollback checks.
- Same-report recovery independently checks normalized empty-inventory hash,
  current sequence/request, exact predecessor release/cleanup, healthy READY
  state, DB-bounded clock and the expected audit count/identity/time. Snapshot
  comparison permits only those fields and the new audit, preserving fences,
  deadlines, resources, old history and another worker's active assignment.
  Ordinary refresh preserves every audit row. Nil-to-empty inventory replay is
  inert; a changed valid disk-pressure report conflicts without mutation.
- The initial 11 cases passed in 5.565 seconds. Heartbeat, registration, recovery
  and takeover-renewal race regressions passed in 10.536 seconds. Fresh-context
  review found no substantive gaps; cross-model review was skipped in this
  autonomous run. An overlay disabling the first reservation fault fails for the
  expected missing-boundary reason. Final lint passed; repository test/lint/smoke
  passed earlier in this turn. Evidence:
  `.local/verification/r06-heartbeat-rollback-{initial,final,control,lint}.log`.
- Setup uses real approved database takeover, with no running containers or
  natural lease-expiry claim. Production behavior did not change. Updated rollback
  and contract scope; operator-approval/fencing and remaining operation/evidence
  inventories keep R06 and the full release active.

### R06q — Operator takeover-approval write/commit rollback (2026-10-18)

- Added three real PostgreSQL cases: approval INSERT, audit INSERT and deferred
  Commit. The fixture contains two live assignments, queued work and another
  worker's preexisting approval/audit. Exceptions expose the expected unused
  approval/audit prefix, current unfenced session and absent replacement session.
- Review identified that the audit predicate did not select the exact approval
  and pending active/reservation counts could conceal changed row values. The
  revised predicate requires worker/from/to; exception details now compare complete
  attempts/reservations/sessions/workers/jobs against baseline snapshots. Every
  application row also survives rollback. Reconciled review found no remaining gaps.
- Same-request recovery appends exactly one unused approval and null-credential
  operator audit with exact identity and DB-bounded times. Prior rows and all other
  tables remain strict. Exact replay is inert; a conflicting replacement UUID
  cannot reuse the approval or mutate state. Approval grants no execution authority.
- Initial cases passed in 2.668 seconds; takeover/recovery/registration race
  regressions passed in 7.299 seconds. The strengthened three-case gate passed in
  2.470 seconds. An overlay disabling the approval fault fails for the intended
  missing-boundary reason. Repository test/lint/smoke and final lint passed.
  Cross-model review was skipped in this autonomous run. Evidence:
  `.local/verification/r06-takeover-approval-rollback-{initial,final,reviewed,control,control-final,repository,lint}.log`.
- Updated rollback/contract scope. Production behavior did not change. Actual
  replacement/fencing writes and remaining operation/evidence inventories keep
  R06 and the entire release active; this fixture claims no runtime cleanup proof.

### R06r — Approved takeover rollback and UTC retry events (2026-10-18)

- Added 20 real PostgreSQL fault cases spanning both live jobs' lifecycle-counter
  INSERT/UPSERT, attempt/reservation/job/event writes and every later fencing,
  approval/session/worker/alias/audit write through deferred Commit. Exception
  details capture complete schema rows; an independent prefix model preserves
  unrelated authority/history, immutable fields and existing lifecycle counters.
  Errors expose no replacement session and restore the complete original snapshot.
- Recovery checks generation-2 REGISTERING claims, quarantined predecessor
  capacity, exact counters/hash/events/audits and a shared DB-bounded clock.
  Retry delays use independent interval/event/database agreement and replay
  stability at database microsecond precision, without copying the implementation's
  hash algorithm. Old registration/renewal cannot revive authority; current and
  used-approval replay are inert. The first fixture run exposed a mismatch between
  submitted and expected slots; setting the intended smaller input corrected it.
- The new UTC assertion reproduced local-offset retry-event JSON from both
  takeover and reaper. Normalizing `fenceLostAttempt` to UTC fixes spec §6 while
  preserving the instant. A separate-pool fixed-offset decoder regression proves
  the reaper path on UTC hosts too, without global timezone mutation. A production
  overlay removing only normalization fails this regression under TZ=UTC.
- Initial 20-case green passed in 9.782 seconds; broader race regressions passed
  in 19.373 seconds. After the production fix, takeover/recovery/reaper/heartbeat/
  lifecycle/registration regressions passed under America/New_York in 25.545
  seconds. The final 20-case plus deterministic reaper gate passed under UTC in
  10.509 seconds. Disabling a counter fault fails for the intended missing-boundary
  reason. Repository test/lint/smoke and final lint passed.
- Fresh-context reviews found no remaining substantive issues in the bounded
  rollback/UTC change. The retry oracle deliberately claims database precision,
  not the original implementation-specific nanosecond/hash promise. Cross-model
  review was skipped in this autonomous run. Evidence:
  `.local/verification/r06-takeover-fencing-rollback-{green,final,utc-green,utc-host,control-final,repository,lint-final}.log`,
  `r06-{takeover-fencing,reaper}-utc-red.log` and
  `r06-fencing-utc-regression-control.log` (under the same verification directory).
- Updated rollback/contract scope. Natural expiry, terminal/cancelled/phase-timeout
  and sweep fail-fast write inventories, wider UTC serialization and final evidence
  reconciliation remain open. Physical cleanup/storage have separate gates;
  R06 and the full v0.1 release remain active.

### R06s — UTC event, manifest and metadata serialization (2026-10-18)

- Added five deterministic PostgreSQL regressions covering phase events,
  completion retry events/current and historical manifest attempts, lease grants/
  persisted history/replay, log catalog time and both queue-history reads. A shared
  isolated-pool helper forces non-UTC Go decoding and database JSON formatting,
  preserving the original connection hook and avoiding global timezone changes.
- All five failed on local-offset representations under TZ=UTC before the fix.
  Normalized only output/read boundaries, preserving instants, decisions, nullable
  values and existing immutable JSON. New successful manifests include UTC history
  from a real prior failed attempt; replay leaves saved evidence unchanged.
- The initial six-test gate, including the earlier reaper regression using the
  shared helper, passed in 3.170 seconds. Affected phase/completion/lease/log/queue/
  takeover race suites passed under America/New_York in 46.437 seconds. Repository
  test/lint/smoke passed. Review found a self-referential lease clock assertion;
  independent DB request bounds and exact persisted clock/grant duration replaced
  it. The strengthened UTC-host gate passed in 3.056 seconds, and reconciled review
  found no remaining substantive issues. Cross-model review was skipped in this
  autonomous run. Evidence:
  `.local/verification/r06-utc-serialization-{red,green,regressions,reviewed,repository}.log`.
- Added the timestamp contract/evidence map and updated the contract audit. Existing
  saved manifests/events are not migrated. Nullable dataset-deletion response time
  still needs its regression; remaining transaction/evidence work keeps R06 and
  the full release active.

### R06t — Nullable dataset cleanup response time (2026-10-18)

- Reproduced a local-offset `deletedAt` on operator replay after dataset cleanup
  under the deterministic non-UTC fixture. Normalized only the non-null response
  pointer, matching the existing removed/attempt timestamp pattern. Pending cleanup
  still returns null; persisted instants, rows and repeated response remain stable.
- The test invokes real removal/cleanup metadata operations with an exact-version
  deletion callback and accelerates only isolated fixture grace time. It claims
  no storage-byte deletion. The regression first failed twice on completed replay,
  then removal/cleanup races and all seven UTC regressions passed in 5.718 seconds.
  Repository test/lint/smoke passed. Evidence:
  `.local/verification/r06-dataset-removal-utc-{red,green,repository}.log`.
- Updated timestamp/contract scope. Existing immutable JSON is not migrated.
  Remaining transaction/evidence inventories keep R06 and the full release active.

### R06u — Multipart checksum grant rollback (2026-10-18)

- Added real INSERT and deferred-Commit faults for `PrepareMultipartPart`.
  Complete pending schema rows must equal the baseline plus exactly the target
  checksum row with DB-bounded creation time; errors return no grant and restore
  every row. Prior target-upload part 1 and other-upload part 2 seed retained
  history; recovery preserves both plus upload/backend identity and authority.
- Same-part recovery, unchanged lease/phase bounds, fresh server clock, inert replay
  and conflicting checksum rejection pass. Initial two-case gate passed in 2.603
  seconds. Affected multipart/upload race regressions and repository test/lint/
  smoke passed; disabling the insert fault via test-only overlay fails for the
  intended missing-boundary reason. Fresh-context review found no substantive
  issues; cross-model review was skipped in this autonomous run. Evidence:
  `.local/verification/r06-part-rollback-{initial,final,control,repository}.log`.
- Updated rollback/contract inventory. Production behavior did not change; this
  metadata gate signs no capability or transfers storage bytes. Declaration,
  backend binding, multipart completion/verification, result completion and loss
  branches still require reconciliation; R06 and the entire release remain active.

### R06v — Upload declaration, initialization and binding rollback (2026-10-18)

- Added 21 real PostgreSQL fault cases: four single-part creation boundaries,
  five multipart creation, eight new-declaration binding and four existing-
  declaration binding. Complete pending snapshots are compared to an independent
  prefix model; errors expose no declaration and restore every fixture-schema row.
- Recovery independently checks request hash, exact owner/generation/size/digest/
  part plan, server-generated attempt-scoped object path, initialization/backend,
  sequence/event payload and DB-bounded clocks. Existing initialization and all
  unrelated/immutable history remain strict, including a verified log artifact,
  finalization record and queued job. Response/replay identity, unchanged authority
  bounds, fresh replay time and inert content/backend conflicts are checked.
- Review found the expected hash still shared production authority serialization,
  and single-part prior history could not expose an overbroad backend UPDATE.
  The nested hash fields/tags/order are now explicit and independent; a second
  unbound multipart declaration is seeded in every fixture. A production overlay
  binding all unbound rows fails specifically on changed unrelated multipart
  metadata in the pending snapshot. Reconciled review found no remaining
  substantive issues; cross-model review was skipped in this autonomous run.
- Compilation caught unused test imports. The first runtime fixture compared
  equivalent zero-offset `time.Time` locations by struct equality; normalizing the
  expected response location corrected that test without changing stored-instant
  checks or production code. All 21 cases then passed in 9.411 seconds. Broader
  upload/multipart race regressions passed in 17.456 seconds; the strengthened
  post-review suite passed in 19.730 seconds. The negative control
  disabling backend UPDATE failure is rejected for the intended missed-boundary
  reason. Tagged vet and lint pass; the preceding slice's full repository gate is
  reused because production/native sources are unchanged. Evidence:
  `.local/verification/r06-upload-declaration-rollback-{compile,initial,green,verified,final,reviewed,control,control-reviewed,vet-final,lint-final}.log`
  and `.local/verification/r06-upload-binding-isolation-control.log`.
- Updated the rollback/contract inventory and named multipart-completion,
  artifact-verification and result-completion write gaps explicitly. This slice
  performs no actual object-store initialization, signing or byte transfer. R06
  and the entire v0.1 goal remain active.

### R06w — Multipart completion's two-transaction rollback (2026-10-18)

- Added six faults through public `CompleteMultipartUpload`: prepared intent
  INSERT/Commit, then stored-version UPDATE, job sequence, event and second Commit.
  Complete pending schemas match independent exact prefixes; first-stage errors
  restore all rows and invoke no storage callback, while second-stage errors
  preserve only the committed prepared intent and roll back every later write.
- Hash expectations independently encode request/authority/part/object contracts.
  Controlled callbacks check unchanged upload/backend/ordered parts and already
  durable intent; recovery stores one exact version/time/event without changing
  authority or creating an artifact/job result. Callback-free accepted replay and
  conflicting part replay preserve all rows. No storage-byte transfer is claimed.
- Review identified that same-job upload/artifact history could not expose an
  overbroad sequence UPDATE. Added another live assignment and a queued job before
  baseline. A production overlay broadening the job UPDATE now fails specifically
  on changed unrelated pending jobs. Reconciled review found no remaining issues;
  cross-model review was skipped in this autonomous run.
- Initial six cases passed in 4.281 seconds. Broader multipart/artifact/upload race
  suites passed in 18.968 seconds; strengthened post-review suite passed in 19.662
  seconds. Disabling the version fault fails for the intended missed-boundary
  reason. Tagged vet and lint pass; the prior native repository gate is reused
  because only integration tests changed. Evidence:
  `.local/verification/r06-multipart-completion-rollback-{initial,final,reviewed,control,vet-final,lint-final}.log`
  and `.local/verification/r06-multipart-sequence-isolation-control.log`.
- Updated transaction/contract inventory. Artifact verification, result completion
  and conditional loss/fail-fast paths plus final evidence reconciliation keep
  R06 and the full v0.1 release active.

### R06x — Artifact verification and verified-alias rollback (2026-10-18)

- Added eight public `FinalizeUpload` fault cases: preflight intent INSERT/Commit,
  verified artifact INSERT/job sequence/event/Commit and already-verified alias
  INSERT/Commit. Complete pending schema prefixes are independently modeled;
  first-stage errors restore baseline, later errors retain only committed intent,
  and all failures expose no partial artifact.
- Recovery checks independent authority/object request hash, exact committed
  finalization UUID/version binding, artifact identity/time and matching event.
  Other verified history, a live assignment, queued job, immutable fields and
  authority remain strict. Alias creation adds only its request, preserves the
  original artifact/binding/history and skips verification. Accepted/conflicting
  replay also skips the verifier and changes no rows. This is a controlled
  metadata/verifier-callback gate, not actual byte verification.
- Review found conflicting replay discarded its result. It now requires an empty
  result alongside ErrConflict and unchanged snapshot; an overlay deliberately
  returning artifact metadata with that error is rejected. Reconciled review
  found no remaining issues; cross-model review was skipped in this autonomous run.
- Initial eight cases passed in 5.448 seconds. Verification/version contention/
  request-budget/takeover/multipart/upload race regressions passed in 21.683
  seconds. The strengthened eight-case gate passed in 4.894 seconds. Disabling
  the artifact fault is rejected for the intended missed-boundary reason. Tagged
  vet/lint pass; prior native repository evidence is reused because only tagged
  integration tests changed. Evidence:
  `.local/verification/r06-artifact-verification-rollback-{initial,final,reviewed,control,vet-final,lint-final}.log`
  and `.local/verification/r06-artifact-conflict-result-control.log`.
- Updated rollback/contract scope. Result completion, conditional loss/fail-fast
  and final evidence reconciliation keep R06 and the full release active.

### R06y — Successful result acceptance rollback (2026-10-18)

- Added eleven public `CompleteAttempt` fault cases: completion, two output/two
  log references, outcome-counter UPSERT, attempt, reservation, job, completion
  event and deferred Commit. Exceptions expose exact complete pending prefixes;
  errors return no result and restore every row. Prior canonical success/history,
  unrelated live/queued work and a separate retry counter remain strict.
- Digest and full manifest expectations are independent of production request/
  manifest tags and normalization. They bind exact authority/spec/hash/versions,
  output/log identity, current attempt metadata and DB-bounded clocks. Only reached
  publication fields can change. Recovery releases target capacity once, increments
  its outcome counter once and commits the exact canonical manifest/four references.
  Output-order replay preserves saved bytes and all rows; conflicting completion
  UUIDs return empty conflicts without stored mutation.
- The first oracle omitted the manifest's required empty `metricsArtifactId` field;
  correcting that expectation left production unchanged. All eleven cases then
  passed in 6.947 seconds. Broader completion/cancellation/retry/expiry/lifecycle/
  retained-replay race regressions passed in 21.412 seconds. Disabling a reference
  fault fails for the expected missed-boundary reason. Tagged vet/lint pass;
  native repository evidence is reused because only integration tests changed.
  Evidence: `.local/verification/r06-success-completion-rollback-{initial,green,final,control,vet,lint}.log`.
- A production overlay substituting wrong output versions is rejected specifically
  on the two manifest output-version fields, demonstrating that the oracle checks
  frozen verified identity independently of pending completion JSON. Evidence:
  `.local/verification/r06-completion-version-identity-control.log`. Fresh-context
  review found no substantive issues within the stated successful publication
  contract; cross-model review was skipped in this autonomous run.
- Updated rollback/contract scope. This database metadata gate covers stopped
  standalone success with four references and a preexisting outcome counter.
  Failed/retry/cancel/quarantine, loss/fail-fast write paths and final evidence
  reconciliation keep R06 and the full v0.1 release active.

### R06z — Failed and cancelled result acceptance rollback (2026-10-18)

- Added 68 public completion fault cases across retryable/permanent failure with
  confirmed or uncertain stop, cancellation acknowledgement and exhausted retries.
  Every reached completion/reference/counter/attempt/reservation/job/event/commit
  boundary compares the complete pending schema; errors return no result and restore
  every original row. The cancellation fixture uses real cancellation intent, while
  admitted retry policies distinguish retryable and exhausted outcomes.
- Generalized independent manifest/digest helpers for explicit reason/state/stop
  outcomes; all eleven success cases passed first in 7.222 seconds. The new 68 cases
  passed in 36.312 seconds; broader completion/cancellation/retry/expiry/lifecycle/
  retained-replay race regressions passed in 62.465 seconds. Recovery checks exact
  diagnostic references, released versus quarantined capacity, empty canonical
  results and correct retry/terminal outcomes. Retry clocks use the DB request
  window after possible counter waits, not the earlier manifest sample. Reordered
  replay is inert; conflicting UUIDs return empty conflicts without stored mutation.
- Disabling a retry-counter fault fails for the intended missed-boundary reason.
  A production overlay incorrectly releasing uncertain-stop capacity is rejected
  specifically on the pending reservation row. Fresh-context review found no
  substantive issues; cross-model review was skipped in this autonomous run.
  Tagged vet/lint pass. Prior native repository evidence is reused because only
  integration tests changed; production behavior is unchanged. Evidence:
  `.local/verification/r06-failed-completion-{rollback-initial,rollback-final,fault-control,vet,lint}.log`,
  `r06-completion-quarantine-control.log` and `r06-completion-outcomes-success-regression.log`.
- Updated rollback/contract scope for standalone FINALIZING outcomes with verified
  diagnostic references, complete logs and observed exit code zero. This metadata
  gate does not prove physical cleanup or storage bytes. Reaper/conditional loss,
  sweep fail-fast and final inventory/evidence reconciliation keep R06 and the
  complete v0.1 release active.

### R06aa — Standalone expiry/loss rollback (2026-10-18)

- Added 46 public reaper fault cases covering retryable/exhausted lease loss,
  cancellation of running work and startup/execution/finalization timeout. Each
  enabled counter UPSERT, attempt/reservation/job/event, worker update and deferred
  Commit is explicitly faulted. Complete pending prefixes and full rolled-back
  schema rows protect a prior canonical success, unrelated live/queued work,
  nonzero outcome counters and authority/history. Exact injected errors report
  zero processed attempts.
- Recovery processes exactly one target with explicit classification, quarantine,
  cleanup pending and REGISTERING/unreconciled host. It preserves recorded container/
  exit evidence and publishes no completion/canonical result. UTC DB-window clocks,
  configured jitter bounds, event/DB microsecond agreement and stable jitter across
  rollback/recovery are checked. Repeated reaping and late completion are inert.
  Phase/cancellation setup uses real APIs; only a selected deadline is backdated.
  Existing earliest/equal/ASSIGNED-timeout and non-opted-in tests retain classification
  coverage without multiplying the identical write inventory.
- The 46 cases passed in 21.667 seconds; related expiry/deadline/recovery/takeover/
  lifecycle/sweep-failure race regressions passed in 34.240 seconds. A disabled
  expired-lease fault fails for the expected missed-boundary reason. An overlay
  keeping an uncertain host READY/reconciled is rejected on its exact pending row.
  Fresh-context review found no substantive issues; cross-model review was skipped
  in this autonomous run. Tagged vet/lint pass; prior native evidence is reused
  because only integration tests changed. Evidence:
  `.local/verification/r06-reaper-rollback-{initial,final,fault-control,vet,lint}.log`
  and `r06-reaper-readiness-control.log`.
- Updated rollback/contract inventory. No production behavior changed and no
  physical execution/cleanup or byte proof is claimed. Conditional sweep fail-fast
  and final core-operation inventory/evidence reconciliation keep R06 and the
  complete v0.1 release active.

### R06ab — Conditional sweep fail-fast rollback (2026-10-18)

- Added 24 public-call fault cases across permanent completion and finalization-
  timeout reaping with cancel-running disabled/enabled. Every selected sibling
  job UPDATE, fail-fast event INSERT and enclosing deferred Commit is faulted.
  The four-child fixture reaches source failure, prior failed/retry-wait work,
  an active sibling and queued sibling through real acquisition/phase/completion
  APIs; prior canonical success and unrelated standalone/sweep work remain strict.
- Complete pending-schema expectations combine the source outcome with only exact
  eligible sibling state/intent/sequence/terminal-clock/event changes. CTE AFTER
  faults observe the complete sibling statement. Reaper worker ineligibility appears
  only after the CTE, including at deferred Commit. Failures return empty results/
  zero processed count and restore every original row. Recovery commits scoped
  sibling intent with source failure; running sibling capacity/authority remain
  held. Repeated calls change no metadata. Existing prefix helpers gained optional
  expected-row extensions; their standalone callers retain all assertions.
- All 24 cases passed in 12.297 seconds. Broader sweep/completion/reaper/takeover/
  deadline/lifecycle race regressions, including all standalone helper cases,
  passed in 82.861 seconds. An earlier run was interrupted before completion;
  after confirming its process was gone, only its abandoned disposable PostgreSQL
  fixture was removed and the unfinished gate rerun. No interrupted run is counted
  as passing evidence. A disabled active-event fault fails for the missed boundary;
  an overlay removing sweep scope is rejected on unrelated pending jobs/events.
  Tagged vet/lint pass; prior native evidence is reused because only integration
  tests changed. Evidence:
  `.local/verification/r06-sweep-failure-rollback-{initial,final,fault-control,vet,lint}.log`
  and `r06-sweep-failure-scope-control.log`.
- Fresh-context review found no substantive issues; cross-model review was skipped
  in this autonomous run. Existing functional policy/retry/takeover gates remain
  separate from this write inventory. Documented the next exact inventory groups:
  sweep retry, project tokens, worker administration, dataset lifecycle and retention/
  cleanup. Those plus final evidence reconciliation keep R06 and the full release
  active; this metadata gate claims no physical cleanup or storage-byte proof.

### R06ac — Dataset declaration/registration/removal rollback (2026-10-18)

- Added four declaration/verified-registration INSERT/Commit faults, then three
  removal tombstone/audit/Commit faults after verifying the first four. Complete
  pending/rollback schemas preserve prior same-project registered data bound to
  a retained job, its frozen input binding, operator authorization/history and
  another project's registered version. Errors expose empty DTOs. Independent
  expectations bind claim hash, server UUID/project path, exact verified version,
  full manifest and DB-bounded UTC response times.
- Registration verification runs once before failure and again on recovery, never
  on accepted/conflicting replay. Removal records only tombstone/audit, keeps
  deleted time nil, and returns exact recovery/replay identity and clock. Audit IDs
  are fresh without assuming contiguous sequences. Removed resolution/declaration/
  registration expose no usable payload and cannot mutate state or verify again.
  Callbacks establish metadata sequencing; actual byte verification/deletion has
  separate storage evidence and cleanup transactions.
- First four cases passed in 2.708 seconds; all seven in 3.615 seconds; related
  dataset race regressions in 6.178 seconds. Review identified two test gaps:
  ignored resolver bindings alongside an error and a manifest oracle sharing
  mutable request slice storage. Both were fixed; the affected regression gate
  passed in 5.995 seconds. Reconciled fresh-context review found no remaining
  substantive issues; cross-model review was skipped in this autonomous run.
- A disabled deferred-registration fault fails for the intended missed boundary.
  Overlays storing an unverified version, mutating caller manifest fields, or
  returning removed bindings with an error fail on their specific assertions.
  Final tagged vet/lint pass; prior native evidence is reused because only
  integration tests changed. Evidence:
  `.local/verification/r06-dataset-rollback-{initial,green,final,reviewed,fault-control,vet-final,lint-final}.log`
  and `r06-dataset-{version,manifest-alias,resolver-payload}-control.log`.
- Updated rollback/contract inventory. Sweep retry, token/worker administration,
  retention/cleanup and final evidence reconciliation keep R06 and the full v0.1
  release active. Production behavior is unchanged.

### R06ad — Project token creation/revocation rollback (2026-10-18)

- Added six token-row/audit/deferred-Commit fault cases through public token issue
  and revoke operations. Every exact injected failure has an independent complete
  pending-row prefix and restores every fixture-schema row. Prior operator/submit
  and foreign credentials/audits plus live/queued work/authority remain strict.
  Failed issue returns no secret or ID; existing authentication is unchanged.
- Creation recovery independently hashes the returned secret and binds it to one
  durable project-scoped submit token and linked audit, exact identity/time and
  authenticated principal. Pending random bits are unavailable after failure, so
  that prefix instead validates canonical unique digest shape and every other field.
  Revocation recovery changes only the target clock/audit, rejects authentication
  with an empty principal and replays without changing rows or timestamps. Audit
  IDs must be fresh without assuming transactional sequence rollback. Test errors
  never print raw bearer secrets.
- Removed an unused test import after the initial compile failure. All six cases
  passed in 3.482 seconds; related permissions/revocation/disabled-project/drain
  race regressions passed in 5.483 seconds. A disabled revoke fault fails for the
  missed boundary. An overlay exposing a bearer secret alongside failed Commit is
  rejected specifically by the empty-credential assertion without printing it.
  Tagged vet/lint pass; prior native evidence is reused because only integration
  tests changed. Evidence:
  `.local/verification/r06-token-rollback-{initial,green,final,fault-control,vet,lint}.log`
  and `r06-token-error-secret-control.log`.
- Fresh-context review found no substantive issues; cross-model review was skipped
  in this autonomous run. Updated rollback/contract inventory. Sweep retry, worker
  administration, retention/cleanup and final reconciliation keep R06 and the full
  v0.1 release active. Production behavior is unchanged.

### Disposable PostgreSQL storage cleanup (2026-10-18)

- Investigated the owner's disk-space report. Docker had no containers, 197 unused
  anonymous volumes created that day (19.99 GB), and unused build cache. A read-only
  sample confirmed PostgreSQL 17 data. Removed those volumes and unused build cache;
  Docker then reported zero volumes/cache. macOS free space rose from 2.1 GiB to
  about 22 GiB as the sparse VM file reclaimed blocks. No VM disk file was manually
  removed; reusable images remain.
- Reproduced the leak with one successful `scripts/test-store.sh` invocation:
  forced container cleanup left one anonymous volume. Added `-v` to its existing
  exit trap. Real success and failure probes then left zero additional volumes;
  the failing command preserved exit code 1. Removed the reproduction volume too.
  Shell syntax and diff checks pass. Evidence:
  `.local/verification/docker-storage-cleanup-{reproduction,fixed,failure}.json`.
- Documented fixture storage ownership in the development guide. The in-progress
  worker administration audit remains separate and uncommitted; this maintenance
  fix does not close the v0.1 release goal.

### R06ae — Worker provisioning/credential revocation rollback (2026-10-18)

- Added seven provision write/Commit faults (host, authorization, credential, both
  project bindings, worker audit, deferred Commit) and three credential revoke/
  audit/Commit faults. Complete expected pending/rollback schemas preserve prior
  ready-host authority/live/queued work, an unrelated provisioned host/credential/
  permission/audit, and operator token/history. Failed or conflicting provisioning
  exposes no partial identity. Labels/project expectations have independent storage.
- Recovery binds exact nondefault configuration/fingerprint and canonical host/
  credential IDs; the new host remains REGISTERING/unhealthy/unreconciled without
  a session/capabilities. Certificate lookup is checked without claiming a TLS
  handshake or runtime readiness. Credential revocation changes only its target
  clock/audit; failure retains lookup, recovery rejects with empty identity, repeat
  is inert and existing execution authority remains unchanged. Audit IDs are fresh
  without assuming transactional sequence rollback.
- Initial ten cases passed in 4.847 seconds; strengthened unrelated-credential
  fixture and related provisioning/auth/revoke/concurrent-duplicate regressions
  passed in 5.793 seconds. The final rerun after the storage cleanup fix passed in
  5.092 seconds and left zero Docker volumes/cache. Tagged vet/lint pass; prior
  native evidence is reused because integration tests are the only source changes.
  Disabling the second binding fault is rejected; an overlay revoking all worker
  credentials is rejected specifically on the unrelated pending credential row.
  Evidence: `.local/verification/r06-worker-admin-rollback-{initial,final,cleanup-verified,fault-control,vet,lint}.log`
  and `r06-worker-revocation-scope-control.log`.
- Review wording was reconciled to canonical server-allocated UUID/linkage checks,
  without claiming UUID version or entropy. Fresh-context review found no remaining
  substantive issues under that contract; cross-model review was skipped in this
  autonomous run. Updated rollback/contract inventory. Sweep retry, worker drain,
  retention/cleanup and final evidence reconciliation keep R06 and v0.1 open.

### R06af — Worker drain rollback (2026-10-18)

- Added eight public drain write/Commit faults across READY and preexisting
  QUARANTINED states: worker flag/state, worker audit, operator audit and deferred
  Commit. Full independent pending/rollback schemas protect exact health/heartbeat,
  credentials, permissions, sessions, leases/deadlines, reservations, active/queued
  jobs, unrelated host and prior operator/worker history. Errors return empty DTOs.
- Recovery changes only drain intent, READY-to-DRAINING or preserved quarantine,
  and correctly linked paired audits with fresh IDs and UTC DB-window clocks.
  Repeat intent returns the exact DTO and changes no rows. Quarantine is injected
  before the baseline to exercise state preservation, not to claim a physical
  fault/cleanup transition. Existing functional tests retain admission, renewal,
  concurrency and broader health/auth policy evidence.
- Initial eight cases passed in 3.965 seconds; broader drain/provision/revocation
  race regressions passed in 8.041 seconds. An overlay erasing quarantine is
  rejected on its exact pending worker row. Disabling the operator-audit fault
  fails for exposing accepted intent. Tagged vet/lint pass; prior native evidence
  is reused because only integration tests changed. Evidence:
  `.local/verification/r06-worker-drain-rollback-{initial,final,fault-control,vet,lint}.log`
  and `r06-worker-drain-health-control.log`.
- Fresh-context review found no substantive issues; cross-model review was skipped
  in this autonomous run. Updated rollback/contract inventory. Sweep retry,
  retention/cleanup and final evidence reconciliation keep R06 and v0.1 open.

### R06ag — Exact failed/cancelled sweep retry rollback (2026-10-18)

- Extended the existing source fixture with optional job configuration and real
  ordered dataset resolution. Removed a now-unused fixture variable after its
  initial compile error; existing retry cases passed in 8.820 seconds before new
  cases were added. Two mounts per child and nondefault priority/resources make
  frozen copy errors observable without changing existing default callers.
- Added eleven public retry faults: key, sweep, both selected jobs, all four input
  bindings, both lineage events and deferred Commit. Complete expected pending/
  rollback schemas preserve original success/failed/cancelled/success outcomes,
  canonical results and large numeric metrics plus unrelated live/queued authority.
  Batch AFTER faults see the complete statement. Exact errors expose no identities.
- Independent expectations bind frozen source JSON and ordered selection/hash,
  copied immutable specs/resources/priority/bindings and fresh queued lifecycle
  state. Same-key recovery returns exact declaration/policy/lineage/children and
  UTC creation time; replay changes no stored rows or clocks. This metadata gate
  claims no storage-byte verification.
- All eleven cases passed in 7.023 seconds; the complete retry regression gate,
  including the 1,000-child/concurrent/limits/lineage/policy cases, passed in
  14.822 seconds. An overlay omitting second mounts fails on pending input rows;
  a disabled cancelled-child event fault fails for exposing accepted identities.
  Tagged vet/lint pass; prior native evidence is reused because only integration
  tests changed. Evidence:
  `.local/verification/r06-sweep-retry-{fixture-regression,fixture-green,rollback-initial,rollback-final,rollback-fault-control,rollback-vet,rollback-lint,input-control}.log`.
- Fresh-context review found no substantive issues; cross-model review was skipped
  in this autonomous run. Updated rollback/contract inventory. Retention/cleanup
  transaction coverage and final evidence reconciliation keep R06 and v0.1 open.

### R06ah — Retention policy rollback (2026-10-18)

- Added three public policy UPDATE/audit/deferred-Commit faults. Complete independent
  pending/rollback schemas preserve prior canonical success, already-sealed artifact
  expiry, another project's policy, active/queued work/authority and operator history.
  Recovery changes only the four requested retention fields and a correctly scoped
  nil-token audit with fresh identity and UTC DB-window timestamp. Reads are inert;
  setter replay is not claimed to be idempotent without a request identity contract.
- Initial cases passed in 2.578 seconds; related policy/eligibility/concurrency/
  frozen-expiry/dataset/active-work race regressions passed in 5.376 seconds. An
  overlay changing every project fails on exact unrelated pending rows. A disabled
  audit fault fails for the expected missed-boundary reason. Tagged vet/lint pass;
  prior native evidence is reused because only integration tests changed. Evidence:
  `.local/verification/r06-retention-policy-rollback-{initial,final,fault-control,vet,lint}.log`
  and `r06-retention-policy-scope-control.log`.
- Fresh-context review found no substantive issues; cross-model review was skipped
  in this autonomous run. Fixture age is set before sealing and does not establish
  elapsed wall time or physical byte cleanup. Updated rollback/contract inventory;
  remaining tombstone, cleanup progress/deletion, metadata expiry/compaction and
  final evidence reconciliation keep R06 and the full v0.1 release open.

### R06ai — Artifact retention rollback and UTC targets (2026-10-18)

- Added ten public INSERT/deferred-Commit faults for four artifacts under success
  and permanent failure policies. Complete independent pending/rollback schemas
  bind frozen upload/object identities, 17/31-second policy and finish-relative
  expiry while preserving another eligible project, canonical results and unrelated
  active/queued authority. Recovery returns exact targets; repeat sealing is inert.
- Initial cases exposed local-offset returned expiry/creation clocks. Production
  now normalizes both to UTC without changing instants or eligibility. An explicit
  non-UTC decoder/database pool makes the regression independent of host timezone.
  Its first run exposed a fixture snapshot-format mismatch; function-scoped UTC
  serialization fixes that without weakening any row comparison.
- All ten corrected cases passed under `TZ=UTC` in 5.33 seconds; affected retention,
  cleanup and UTC race regressions passed in 15.485 seconds. Omitting production
  normalization fails the recovered response clock check; disabling the deferred
  fault fails for exposing accepted targets. Tagged vet and `make test lint smoke`
  passed, including both language suites and protocol round trips. Evidence:
  `.local/verification/r06-artifact-retention-{rollback-initial,rollback-utc-red,rollback-utc-green,utc-control,fault-control,regressions,vet,repository}.log`.
- Fresh-context review identified the fixture issue and found no further
  substantive issues after reconciliation. Cross-model review was skipped in this
  autonomous run. Fixture age and callback metadata do not establish elapsed time
  or physical object deletion. Docker storage verification found zero containers,
  volumes and builder cache; the eight retained images occupy about 3.1 GB.
  Remaining retention/cleanup/metadata boundaries and final evidence reconciliation
  keep R06 and the complete release open.

### R06aj — Exact-version artifact cleanup receipts (2026-10-18)

- Added eight receipt UPDATE/implicit-deferred-Commit faults through public
  cleanup of four sealed artifact versions. Complete independent pending schemas
  allow only request-clock-bounded receipts. Failure rolls back only the current
  receipt and preserves all earlier per-object commits, exact partial counters/
  cursor, canonical history and unrelated project/work authority.
- Callbacks validate ordered frozen key/version and null receipt before modeling
  confirmed absence. Recovery repeats the failed identity and remaining targets,
  preserves earlier receipts and makes completed replay inert. External absence
  callbacks prove metadata sequencing, not actual byte deletion; no transaction
  across storage I/O or rollback of external side effects is claimed.
- All eight cases passed in 4.66 seconds. A one-day-ahead receipt overlay fails
  the exact DB request-clock bound; suppressing the deferred fault fails partial
  progress. Tagged vet/lint pass. Existing affected cleanup/retention regressions
  and `make test lint smoke` from R06ai are reused for this integration-test-only
  slice. Evidence: `.local/verification/r06-artifact-cleanup-{rollback-initial,clock-control,fault-control,vet,lint}.log`
  and `r06-artifact-retention-{regressions,repository}.log`.
- Fresh-context review found no substantive issues; cross-model review was skipped
  in this autonomous run. Remaining orphan/multipart/dataset cleanup, metadata
  expiry/compaction and final reconciliation keep R06 and the full release open.

### R06ak — Related retention UTC response clocks (2026-10-18)

- Reproduced non-UTC responses in orphan upload/version, abandoned multipart,
  dataset-upload and metadata expiry paths with an explicit non-UTC decoder and
  PostgreSQL timezone while the process runs under `TZ=UTC`. All five subcases
  initially failed on returned offsets, including new and replayed metadata seals.
- Normalized successful scan results without changing SQL, stored instants,
  policy/floors, grace, object/scope identity or transaction behavior. The shared
  metadata scan covers both insertion and replay. The regression independently
  reads every persisted clock, checks bound/unbound multipart paths and registered
  dataset exclusion, and preserves the complete schema on repeat sealing/replay.
- Corrected cases passed under `TZ=UTC` in 1.39 seconds. Fresh-context review found
  no substantive issues; cross-model review was skipped in this autonomous run.
  The affected gate initially failed two older migration assertions that compared
  raw decoder locations with public UTC responses. Both now check every identity/
  policy field exactly and all clocks by instant; review found no lost assertions.
  The full affected race gate then passed in 22.478 seconds. Tagged vet, formatting
  and `make test lint smoke` passed. Evidence:
  `.local/verification/r06-retention-utc-{red,green,regressions,regressions-final,vet,vet-final,repository}.log`.
  These metadata fixtures do not establish actual age, byte deletion or deployment
  operation. Remaining rollback boundaries and release requirements stay open.

### R06al — Orphan upload retention rollback (2026-10-18)

- Extended the shared retention fixture with optional pre-completion setup;
  existing 18 artifact retention/receipt cases passed in 10.941 seconds after an
  unused import was removed. Added six public orphan seal INSERT faults and a
  deferred Commit fault with four verified and two unverified declarations.
- Complete independently expected schemas enforce exact exclusions, 43-second
  policy with 120-second floor and finish-derived expiry. Every error exposes no
  cleanup authority and restores all rows. Recovery returns exact UTC targets;
  repeat sealing is inert. No object bytes or elapsed fixture time are claimed.
- Review identified a vacuous active-upload exclusion and an environment-dependent
  decoder. Added a real live declaration and explicit non-UTC pool with UTC fault
  snapshots. Earlier fixture iterations failed complete-log admission and a live
  output-name mismatch; valid unverified outputs plus a live log fixed setup.
  All seven final cases passed under `TZ=UTC` in 4.25 seconds. Review then found
  no remaining substantive issues; cross-model review was skipped autonomously.
- Removing project scoping fails on an unexpected foreign pending seal; suppressing
  the commit fault fails for exposing accepted authority. Tagged vet/lint pass
  after formatting correction. Existing affected retention
  and full native evidence from R06ak is reused for this test-only slice. Evidence:
  `.local/verification/r06-orphan-retention-{fixture-regression,fixture-green,rollback-initial,rollback-green,rollback-final,rollback-reviewed,scope-control-final,fault-control-final,vet-final,lint-final}.log`.
  Version/multipart/dataset tombstones, other cleanup receipts/progress, metadata
  expiry/compaction and final reconciliation continue to keep R06/release open.

### R06am — Orphan exact-version tombstone rollback (2026-10-18)

- Added six public version INSERT/deferred-Commit faults with verified protected
  and unverified null-exclusion owners. Every sealed upload already has a retained
  version. Duplicate/reordered requests include the existing and protected versions;
  independent full schemas permit only two new exact-version rows for one owner,
  DB-window UTC creation times and null deletion/attempt receipts.
- Exact failures expose no targets and restore every row; recovery preserves all
  prior receipts/seals/live work and returns exact ordered owner/key/version/clock
  identities. Reversed replay is inert. The initial oracle omitted `last_attempt_at`;
  adding its explicit null expectation made all six cases pass in 3.63 seconds.
- A narrowed owner-scope overlay fails on unexpected other-owner pending rows;
  the initial broad control failed during baseline setup. Suppressing the commit
  fault fails for exposing accepted targets. Fresh-context review found no
  remaining substantive issues. Cross-model review
  was skipped autonomously. Tagged vet/lint pass; prior affected retention/cleanup
  and full native evidence from R06ak is reused because only integration tests
  changed. Metadata callbacks/declarations do not establish byte deletion.
  Evidence: `.local/verification/r06-orphan-version-{rollback-initial,rollback-green,owner-control,owner-control-final,fault-control,vet,lint}.log`.
  Multipart/dataset tombstones, other cleanup receipts/progress, metadata expiry/
  compaction and final reconciliation still keep R06 and the full release open.

### R06an — Multipart cleanup retention rollback (2026-10-18)

- Added four public seal INSERT/deferred-Commit faults for bound/unbound multipart
  backends. A prior public one-item seal is preserved through every complete
  pending/rollback/recovery schema. Independent expectations bind the remaining
  upload's key, initializer, nullable backend, default86400 policy, finish-derived
  expiry and UTC DB-window creation. Errors expose no abort authority; exact
  recovery and inert repeat sealing pass.
- All four cases passed in 1.38 seconds. An initializer identity overlay fails
  recovered DTO checks; disabling the deferred fault fails for exposing accepted
  targets. Fresh-context review found no substantive issues; cross-model review
  was skipped autonomously. Tagged vet/lint pass. Broader eligibility/scoping/
  concurrency and full native evidence from R06ak is reused for this test-only
  addition. No actual age, byte upload/deletion or physical abort is claimed.
  Evidence: `.local/verification/r06-multipart-retention-{rollback-initial,identity-control,fault-control,vet,lint}.log`.
  Dataset-upload seals, remaining cleanup receipts/progress, metadata expiry/
  compaction and final reconciliation still keep R06 and the release open.

### R06ao — Dataset orphan upload seal rollback (2026-10-18)

- Added three public registered/unregistered seal INSERT/deferred-Commit faults.
  Fresh same-project and old foreign declarations expose scoping errors. Complete
  independent pending/rollback schemas permit only two intended seals, exact
  registered/null exclusions, 43-second policy with a 120-second expiry floor,
  UTC DB-window creation and separate 120-second post-seal cleanup grace.
- Exact failures expose no authority and restore every row, including dataset
  manifests, declarations and policy/audit history. Recovery returns exact ordered
  key/exclusion/UTC clocks; repeat sealing is inert. Explicit non-UTC decoding and
  UTC fault snapshots work on UTC hosts. Fixture clocks establish metadata
  eligibility, not elapsed wall time, storage-byte verification or deletion.
- All three cases passed in 1.06 seconds. A cross-project overlay fails on an
  unexpected foreign pending row; disabling the commit fault fails for exposing
  accepted targets. Tagged vet/lint pass. Existing affected dataset retention/
  concurrency and full native gates from R06ak are reused for this test-only
  addition. Fresh-context review found no substantive issues; cross-model review
  was skipped autonomously. Evidence:
  `.local/verification/r06-dataset-orphan-{rollback-initial,scope-control,fault-control,vet,lint}.log`.
  Cleanup seeding/pages/receipts, metadata expiry/compaction and final evidence
  reconciliation still keep R06 and the full release open.

### R06ap — Orphan cleanup seed rollback (2026-10-18)

- Added four scan/known-version/deferred-Commit faults through the public
  reconciler. Real failed verification intents and a later verified protected
  version establish known eligibility; an existing version receipt remains strict.
  Complete independent pending schemas permit only the empty-marker/revision-zero
  due scan and exact two known version rows with null deletion/attempt receipts.
- Every injected error exposes no storage progress/callback and restores all rows.
  Recovery validates committed rows inside listing before deliberately cancelling
  that following stage. The public result reports one failed listing/cancellation;
  seed data remains durable, no deletion occurs and reseeding changes no rows.
  This proves transaction sequencing, not a transaction spanning storage I/O or
  physical byte deletion. Only disposable completion-age fixture time is changed.
- Initial four cases passed in 1.47 seconds; the strengthened pre-I/O visibility
  gate passed in 1.74 seconds. A future-clock overlay fails exact request bounds;
  suppressing the commit fault unexpectedly reaches listing and fails. Tagged
  vet/lint pass; prior affected orphan race/functional and native R06ak evidence
  is reused for this integration-test-only slice. Fresh-context review found no
  substantive issues; cross-model review was skipped autonomously. Evidence:
  `.local/verification/r06-orphan-seed-{rollback-initial,rollback-final,clock-control,fault-control,vet,lint}.log`.
  Remaining cleanup seeding/pages/receipts, metadata expiry/compaction and final
  evidence reconciliation still keep R06 and the full release open.

### R06aq — Orphan inventory page rollback (2026-10-18)

- Added eight cursor UPDATE/discovered-version/deferred-Commit faults through
  public reconciliation for continuation and finished pages. Known/retained and
  protected versions plus a prior opaque cursor stay strict. Complete independent
  pending schemas permit the exact revision/marker advance, immediate/60-second
  rescan clock and only two new discovered versions with null receipt fields.
- Exact errors expose no committed scan/deletion progress and restore every row.
  Recovery observes committed page metadata inside the deletion callback before
  deliberately cancelling the following receipt stage. Expected partial counters
  report one scan and one cancelled deletion attempt; no successful deletion is
  claimed. Stale revision-one replay with existing and unseen versions changes no
  rows. Stored metadata and callback
  ordering do not establish byte deletion or a transaction across storage I/O.
- Initial eight cases passed in 3.25 seconds. Review found existing-version-only
  stale replay could be masked by conflict skips; adding an unseen stale version
  made the strengthened gate pass in 3.48 seconds. Removing the stale early return
  then fails on newly authorized stale rows. Fresh review found no remaining
  substantive issues; cross-model review was skipped autonomously. A one-day rescan corruption fails the
  exact DB request window; suppressing the commit fault unexpectedly reaches
  deletion and fails. Tagged vet/lint pass; existing affected orphan race/functional
  and full native R06ak evidence is reused for this test-only addition. Evidence:
  `.local/verification/r06-orphan-page-{rollback-initial,rollback-reviewed,clock-control,fault-control,stale-control,vet-final,lint-final}.log`.
  Remaining multipart/dataset cleanup seeds/pages, deletion receipts, metadata
  expiry/compaction and final reconciliation still keep R06/release open.

### R06ar — Orphan cleanup receipt rollback (2026-10-18)

- Added twelve per-version receipt UPDATE/implicit-Commit faults with confirmed
  absence and uncertain storage outcomes. Existing scan/version discovery is
  committed before the baseline; only the fixture listing clock is postponed to
  isolate receipts. Independent full pending schemas permit bounded last-attempt
  clocks and deletion clocks only after confirmed absence.
- Each exact error rolls back only the current receipt while earlier per-object
  receipts remain byte for byte. Partial counters follow storage outcomes. Exact
  key/version callbacks require no premature acknowledgement; recovery repeats
  the failed and later targets, preserves earlier clocks and checks invocation
  counts. Completed replay performs no I/O or metadata writes. Callbacks model
  outcomes without deleting bytes or claiming storage effects can be rolled back.
- All twelve cases passed in 4.46 seconds. An incorrect acknowledgement of uncertain
  absence fails the full pending schema; disabling the commit fault fails partial
  counters. Tagged vet/lint pass. Existing affected orphan and full native R06ak
  evidence is reused for this integration-test-only slice. Fresh-context review
  found no substantive issues; cross-model review was skipped autonomously.
  Evidence: `.local/verification/r06-orphan-receipt-{rollback-initial,outcome-control,fault-control,vet,lint}.log`.
  Multipart/dataset cleanup seeds/pages/receipts, metadata expiry/compaction and
  final reconciliation still keep R06 and the full release open.

### R06as — Job/sweep metadata expiry seal rollback (2026-10-18)

- Added four public seal INSERT/deferred-Commit faults for standalone and two-child
  sweep scopes. Complete independent pending schemas bind typed scope/project/
  nullable job/sweep identities, minimum86,400-second retention after a 17-second
  policy, latest-terminal-derived expiry and UTC DB-window creation. Exact errors
  expose a zero DTO and restore every row, preserving prior seal/history and
  unrelated active/queued authority. Exact recovery and cross-child replay pass.
- Initial cases passed in 1.51 seconds. Review found prior default-policy authority
  was not independently established and sibling ages relied on incidental clock
  differences. Added exact prior90-day policy/terminal-derived expiry checks and
  frozen row comparison after policy change; aged sweep children three/two days.
  All four strengthened cases passed under `TZ=UTC` in 1.58 seconds. Fresh-context
  review found no remaining substantive issues; cross-model review was skipped
  autonomously. Fixture terminal clocks establish metadata eligibility, not actual
  age, payload reclamation or byte deletion.
- A recovered-scope identity overlay fails exact DTO comparison; suppressing the
  commit fault fails for exposing accepted authority. Tagged vet/lint pass. Prior
  affected metadata and full native R06ak evidence is reused for this test-only
  addition. Evidence:
  `.local/verification/r06-metadata-seal-{rollback-initial,rollback-reviewed,identity-control,fault-control,vet,lint}.log`.
  Remaining multipart/dataset cleanup seeds/pages/receipts, removed-dataset receipts,
  metadata compaction and final reconciliation still keep R06 and release open.

### R06at — Multipart cleanup seed rollback (2026-10-18)

- Added five scan/conditional bound-abort/deferred-Commit faults through public
  reconciliation. Complete independent pending schemas enforce exact bound/null
  backend, revision-zero due scan and conditional revision-one pending abort.
  Exact errors expose no storage callback/progress and restore every row. Recovery
  validates committed seed rows inside listing before cancelling later I/O.
- Initial cases passed in 2.13 seconds. Review found pending-only reseeding could
  miss reopening an acknowledged abort. Added a separate metadata-only confirmation
  fixture and exact full-schema assertions inside listing and after cancellation.
  All five strengthened cases passed in 2.15 seconds. Reopening confirmation via
  unconditional reseed upsert fails that snapshot; retargeting the backend fails
  pending rows and suppressing the commit fault unexpectedly reaches listing.
- Tagged vet/lint pass. Prior affected multipart/native R06ak evidence is reused
  for this integration-test-only slice. Fresh-context review found no remaining
  substantive issues; cross-model review was skipped autonomously. Metadata-only
  acknowledgements establish no physical abort, byte deletion or actual age.
  Evidence: `.local/verification/r06-multipart-seed-{rollback-initial,rollback-reviewed,identity-control,fault-control,reopen-control,vet-final,lint-final}.log`.
  Remaining multipart pages/receipts, dataset cleanup, metadata compaction and final
  reconciliation still keep R06 and the complete release open.

### R06au — Multipart cleanup inventory page rollback (2026-10-18)

- Added twelve public cursor/new-backend/rediscovery/deferred-Commit faults across
  continuing/finished pages. Ordered single-statement prefixes preserve existing
  attempt history while creating revision-one rows or reopening incremented
  revisions. Confirmed and pending fixtures are independently checked; review
  prompted DB-clock bounds for all prior attempt/confirmation timestamps.
- Complete independent pending/rollback schemas bind exact opaque markers,
  revision and immediate/60-second rescan scheduling. Errors expose no committed
  scan/abort progress. Recovery sees the full committed page inside the next
  callback before deliberately cancelling receipt I/O. Partial counters and
  receipt preservation pass. Original/unseen stale pages cannot change state.
  Metadata callbacks establish no actual age, physical abort or byte deletion.
- Reviewed page cases passed in 4.53 seconds; the complete existing multipart
  cleanup functional/race/migration plus new seed/page gate passed in 9.415 seconds.
  Lost rediscovery revisions fail pending rows; lost stale rejection fails replay;
  suppressing the commit fault unexpectedly reaches abort. Tagged vet/lint pass;
  native R06ak evidence is reused for this test-only addition. Fresh-context review
  found no remaining substantive issues; cross-model review was skipped autonomously.
  Evidence: `.local/verification/r06-multipart-page-{rollback-initial,rollback-reviewed-regressions,revision-control,stale-control,fault-control,vet-final,lint-final}.log`.
  Multipart receipts, dataset cleanup, metadata compaction and final reconciliation
  still keep R06 and the full release open.

### R06av — Multipart abort receipt rollback (2026-10-18)

- Added twelve public per-backend UPDATE/implicit-commit faults for confirmed and
  uncertain storage outcomes. Two new pending identities, a previously attempted
  pending identity and an acknowledged bound backend make partial recovery visible.
  Complete independent schemas constrain exact identities, revisions, bounded
  clocks, earlier receipt commits and current-only rollback. Exact counters,
  pending-only retry, prior confirmation preservation and inert repeat pass.
- All twelve cases passed in 4.91 seconds (package 6.329 seconds). An overlay that
  acknowledges an uncertain abort fails pending rows; suppressing the commit fault
  exposes incorrect partial progress. Tagged vet/lint pass. Fresh-context review
  found no substantive issues; cross-model review was skipped in autonomous goal
  execution. Existing complete multipart cleanup gate from R06au and native R06ak
  evidence are reused; this slice changes integration tests only. Callback metadata
  does not establish physical abort or freed bytes.
- Evidence: `.local/verification/r06-multipart-receipt-{rollback-initial,confirm-control,fault-control,vet,lint}.log`.
  Dataset cleanup, metadata compaction and final reconciliation still keep R06
  open; benchmarks, release/deployment/recovery and tutorial validation also remain.

### R06aw — Dataset orphan cleanup seed rollback (2026-10-18)

- Added public scan INSERT/implicit-commit faults with independent complete schemas
  for initial identity, empty cursor, revision zero and bounded due clock. Exact
  errors expose no storage progress and restore registered/protected dataset
  authority. Recovery observes committed rows inside listing before deliberately
  cancelling later I/O; repeated seeding leaves the complete schema unchanged.
- Both cases passed in 0.59 seconds; the dataset orphan cleanup functional/retry/
  rescan/cancellation/bounds/failure-rotation gate plus the new cases passed in
  2.832 seconds. Incorrect revision and suppressed commit-fault overlays fail their
  intended assertions. Tagged vet/lint pass; native R06ak evidence is reused.
  Fresh-context review found no actionable issues; cross-model review was skipped
  in autonomous goal execution. This test-only addition claims metadata eligibility
  and receipt behavior, not elapsed age or physical deletion.
- Evidence: `.local/verification/r06-dataset-orphan-seed-{rollback-initial,cleanup-regressions,revision-control,fault-control,vet,lint}.log`.
  Dataset inventory pages/receipts, removed-dataset receipts, metadata compaction
  and final evidence reconciliation remain open under R06.

### R06ax — Dataset orphan inventory page rollback (2026-10-18)

- Added eight public cursor/new-version/deferred-commit faults across continuing
  and finished pages. Fixture checks independently establish registered exclusion,
  prior pending/confirmed receipts and bounded clocks. Complete schemas enforce
  opaque markers, revision increments, immediate/60-second rescan timing and new
  row fields. Batch INSERT faults observe complete statement writes. Errors restore
  every row and expose no committed progress; recovery observes the committed page
  before cancelled receipt I/O, and original/unseen stale responses change nothing.
- All eight cases passed in 2.59 seconds (package 3.990 seconds). Incorrect rescan,
  missing stale rejection and suppressed commit-fault overlays fail their intended
  assertions. Tagged vet/lint pass. Fresh-context review found no substantive
  contract failures; cross-model review was skipped in autonomous goal execution.
  Affected dataset cleanup R06aw and native R06ak evidence are reused for this
  test-only addition. Metadata callbacks establish no physical deletion/elapsed age.
- Evidence: `.local/verification/r06-dataset-orphan-page-{rollback-initial,rescan-control,stale-control,fault-control,vet,lint}.log`.
  Dataset/removed-dataset receipts, metadata compaction and final reconciliation
  still keep R06 open, with remaining independent release gates unchanged.

### R06ay — Dataset orphan deletion receipt rollback (2026-10-18)

- Added twelve public per-version UPDATE/implicit-commit faults for confirmed and
  uncertain storage outcomes. Two new pending versions, a prior attempted pending
  version and an acknowledged version expose partial progress. Complete independent
  schemas check exact identities, bounded clocks, current-only rollback, earlier
  commits and registered exclusion. Exact counters, pending-only recovery and
  inert completed replay preserve earlier acknowledgements and attempt history.
- All twelve cases passed in 3.95 seconds (package 5.288 seconds). Incorrect uncertain
  acknowledgement and suppressed commit-fault overlays fail their intended checks.
  Tagged vet/lint pass. Fresh-context review found no substantive contract failures;
  cross-model review was skipped in autonomous goal execution. Affected dataset
  cleanup R06aw and native R06ak evidence are reused for this test-only slice.
  Metadata callbacks establish no physical deletion or reclaimed storage.
- Evidence: `.local/verification/r06-dataset-orphan-receipt-{rollback-initial,confirm-control,fault-control,vet,lint}.log`.
  Removed-dataset receipts, metadata compaction and final reconciliation still keep
  R06 open; independent benchmark/release/tutorial requirements also remain.

### R06az — Removed-dataset deletion receipt rollback (2026-10-18)

- Added four ordered receipt UPDATE/implicit-commit faults through public cleanup.
  Exact independent registered key/version callbacks, a prior confirmed removal
  and an unremoved dataset constrain scope. Complete pending schemas, bounded
  deletion clocks, exact partial counters and current-only rollback preserve earlier
  commits; recovery retries only unacknowledged records and completed replay is inert.
- Initial fixture run caught a test-query column typo before receipt verification;
  corrected `artifact_id` to `dataset_id`. All four cases passed in 1.10 seconds;
  both complete dataset cleanup domains, including concurrent/cancellation behavior,
  pages/retries/rescans and new rollback cases, passed in 11.018 seconds. Incorrect
  clock/suppressed commit-fault overlays fail their intended checks. Tagged vet/lint
  pass; native R06ak evidence is reused. Fresh-context review found no substantive
  contract violations; cross-model review was skipped in autonomous goal execution.
  Metadata callbacks claim no physical deletion; backdated clocks claim no real age.
- Evidence: `.local/verification/r06-dataset-cleanup-{rollback-initial,rollback-regressions,clock-control,fault-control,vet,lint}.log`.
  Docker has zero containers/volumes/build cache and the host retains about20 GiB
  free. Metadata compaction and final R06 evidence reconciliation remain; independent
  benchmark/release/tutorial requirements are still open.

### R06ba — Canonical standalone metadata compaction rollback (2026-10-18)

- Added fifteen public accepted-manifest/job-payload/event/log-range/job-receipt/
  scope-receipt/deferred-commit faults, including every one of nine event DELETE
  occurrences. Complete independent statement-prefix schemas and bounded receipt
  clocks enforce full rollback, empty error DTOs and preservation of immutable
  result/cleanup authority, prior compacted scope and unrelated queued work.
  Recovery requires exact12-row accounting and scope completion; compaction and
  worker completion replay preserve the entire committed schema.
- Initial build caught an unused test import; removed it and sorted event identity
  inventories independently. All fifteen cases passed in 7.87 seconds; the complete
  metadata functional/migration/concurrency/read/seal plus rollback gate passed in
  15.989 seconds (canonical cases 6.51 seconds). Incorrect accounting and suppressed
  commit-fault overlays fail intended assertions. Tagged vet/lint pass; native
  R06ak evidence is reused. Fresh-context review found no substantive issues within
  this profile; cross-model review was skipped in autonomous goal execution.
- Evidence: `.local/verification/r06-metadata-canonical-{rollback-initial,rollback-working,regressions,count-control,fault-control,vet,lint}.log`.
  This test-only slice establishes metadata semantics, not physical deletion/real
  age. Historical manifests, queue blockers, input release, partial batch rollback,
  sweep completion and final R06 reconciliation remain; independent release gates
  are unchanged.
