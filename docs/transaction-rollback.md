# Transaction rollback audit

Spec §21.2 requires PostgreSQL races and rollback checks at durable mutation
boundaries. A final event failure tests a transaction's last stage; it does not
by itself show that every earlier error path was exercised. This page records
which boundaries were deliberately faulted. R06 remains open while the wider
write inventory and evidence reconciliation are incomplete.

## Original sweep admission

`TestSweepAdmissionRollsBackEachWriteAndDeferredCommit` runs the real
`SubmitSweepResolved` against an isolated schema. A two-child matrix with nondefault resources, priority and failure policies, and two
input mounts per child reaches all write occurrences in this fixture:

| Fault boundary | Pending inserted rows, in addition to the baseline |
| --- | --- |
| Request key | one project/endpoint/key claim |
| Sweep | claim and sweep |
| Each child | preceding rows plus that child's immutable spec and scheduling columns |
| Each input binding | preceding rows plus that child/position's frozen dataset binding |
| Each submission event | preceding rows plus that child's sequence-1 event |
| Deferred commit | claim, sweep, both children, four bindings and two events |

There are 11 cases. Immediate faults use AFTER INSERT triggers, so the affected
row and its preceding writes are visible inside the transaction. A deferred
constraint trigger exercises failure from `Commit` itself. Each exception reports
pending counts; the test compares them to independently expected prefix counts.
A validation error or an unrelated database failure cannot substitute for the
specific injected error and reached prefix.

After each failed operation, a read-only repeatable-read snapshot compares complete
rows from every application table in the fixture schema. This includes existing
worker permissions, credentials, registration/history, scheduler state, an
unrelated queued job and registered dataset metadata. Equal counts alone cannot
hide replacement or mutation of existing rows.

After removing the fault, the same request/key must create the complete sweep.
Assertions compare persisted sweep policy/spec/hash and child CPU, memory, scratch,
priority, immediate queue eligibility, event sequence, spec/hash, input positions/mounts and submission events
against values captured from the request. An exact replay must preserve identity,
creation time, ordered children and the entire stored-row snapshot.

Fault installation explicitly requires the calling pool's disposable `test_`
schema. Static test cases choose table names and predicates. Registered dataset
metadata uses a verifier callback; these tests do not transfer or validate object
bytes. No production transaction or wire behavior changes.

Run the gate with Docker and the repository toolchain:

```sh
sh scripts/test-store.sh .tools/go/bin/go test -race -tags integration \
  -run '^TestSweepAdmissionRollsBackEachWriteAndDeferredCommit$' \
  -count=1 -v -timeout 2m ./internal/store
```

Evidence is in `.local/verification/r06-sweep-rollback-{initial,verified,final,control,repository,lint}.log`.
A test-only Go overlay disabling the request-key fault is rejected by the harness;
this negative control changes no tracked source. The production function already
satisfies the checked transaction behavior; this slice adds release evidence.

## Log catalog registration

`TestLogCatalogRollsBackInsertAndDeferredCommit` exercises the real
`RegisterLogSegment` transaction, which has one INSERT and no job-event write.
An existing range 1–3 precedes the attempted range 4–6. AFTER INSERT and deferred
commit faults each report two visible ranges with maximum sequence 6, proving
that the new row was reached before the failure.

The complete fixture-schema snapshot must remain unchanged after failure,
including the prior range, verified artifacts, lease/phase time, reservation and
job outcome. With the fault removed, the same request UUID and content must
register the exact artifact/stream/range. Only catalog rows may change; the prior
segment remains byte-identical. Exact replay changes no rows. A subsequent range
7–9 must still register, establishing continued sequence advancement after recovery.

The gate uses the same isolated-schema guard and metadata verification boundary
as sweep admission. Run it with:

```sh
sh scripts/test-store.sh .tools/go/bin/go test -race -tags integration \
  -run '^TestLogCatalogRollsBackInsertAndDeferredCommit$' \
  -count=1 -v -timeout 1m ./internal/store
```

Evidence: `.local/verification/r06-log-rollback-{initial,final,control,lint}.log`.
The final targeted run also includes the existing contiguous/idempotent and
foreign-kind/cancellation catalog tests. A test-only overlay with the insertion
fault disabled fails for the intended missing-boundary reason.

## Single-job admission

`TestJobAdmissionRollsBackEachWriteAndDeferredCommit` explicitly faults the request
key, job row, both input-binding rows, submission event and deferred commit. Each
exception must expose the expected inserted-row prefix. The same full-schema
snapshot and isolated admission-fault helper used by sweep tests protect existing
work, dataset metadata, permissions and history.

Removing each fault must allow the original key/request to admit the exact resolved
execution spec and nondefault resources/priority. The original request hash is
intentionally distinct from the execution hash; both must remain correctly bound.
Assertions check the response, immediate eligibility within fixed database times,
all scheduling fields, absent attempt/result/sweep/retry-parent pointers, both
input positions/mounts and the initial event. Exact replay must be marked as a
replay and change no response fields or stored rows. Changed requests conflict
without mutating rows.

Evidence: `.local/verification/r06-job-rollback-{initial,final,reviewed,control,repository}.log`.
The combined run includes shared-helper sweep, admission-limit and concurrent
submission regressions. A test-only overlay disabling the fault fails for the
expected missing-boundary reason. No production behavior changes.

## Cancellation intent

`TestCancellationRollsBackEachWriteAndDeferredCommit` covers QUEUED, RETRY_WAIT
and ACTIVE jobs. Each state has four faults: AFTER the intent/state update,
cancellation event, audit insertion, and deferred commit. The exception must show
the expected next state, intent, event sequence and event/audit count prefix.
All 12 cases require the complete fixture-row snapshot to survive failure.

Successful retry changes only the target's state, intent, event sequence and
terminal clock, plus one event and one audit. Non-target jobs and every attempt,
reservation, worker and immutable job field remain unchanged. Existing event and
API audit history is populated and must survive byte-for-byte; both new history
rows and any terminal timestamp are bounded by fixed database request timestamps.
Queued/retry-wait jobs become CANCELLED. Active work becomes CANCELLING while
its reservation and authority remain unchanged; physical worker stopping has
separate runtime gates.

Repeated cancellation must preserve all stored rows and stable response/diagnostic
content. Diagnostic `AsOf` is fresh read metadata, so each sample is checked against
its own request's database-clock bounds before comparing the stable content.
Audit identity sequences may have gaps after rejected inserts; per-job event
sequences and stored history must roll back correctly.

RETRY_WAIT setup accelerates only a fixture lease and invokes the real reaper;
this is not natural-expiry evidence. The fault installer requires the isolated
test schema. Evidence:
`.local/verification/r06-cancel-rollback-{initial,green,final,reviewed,control,lint}.log`.
The final regression run also covers repeated cancellation, event failure and
cancellation/completion contention. A test-only overlay with the intent fault
disabled is rejected for the expected missing-boundary reason.

## Phase reports

`TestPhaseReportsRollBackEachWriteAndDeferredCommit` covers four forward paths:
ASSIGNED to STARTING, STARTING to RUNNING, RUNNING to FINALIZING, and fast exit
from STARTING to FINALIZING. Each faults the request claim, attempt update, job
sequence update, event insertion and deferred commit. Fresh same-phase reports
in STARTING, RUNNING and FINALIZING fault their claim and commit, for 26 cases.

Each exception must show the expected pending claim/state/sequence/event prefix,
unchanged lease, and correct deadline. Execution and finalization budgets come
from the submitted spec and are bounded by fixed database request timestamps;
startup acknowledgements and same-phase reports must preserve the original
deadline. Every application row in the fixture schema must survive failure.

Removing the fault permits the same event to record exact phase/runtime evidence,
claim and forward event. Only the asserted target fields and new history rows may
change. An unrelated active attempt and prior claim/event history remain intact.
Exact replay changes no rows; changed phase, exit status or container evidence
with the same event conflicts without mutation. A fresh-context review prompted
the separate same-phase container-conflict probe and found no remaining issues.

Evidence: `.local/verification/r06-phase-rollback-{initial,final,control,repository}.log`.
The final race run includes phase lifecycle/deadline, fast-exit/conflict,
cross-attempt event contention, event-failure and cancellation rollback regressions.
A test-only overlay disabling the claim fault fails for the expected missing-
boundary reason. Fault installation requires the isolated schema. These are
database metadata checks; physical worker execution has separate runtime gates.

## Lease renewal

`TestLeaseRenewalRollsBackEachWriteAndDeferredCommit` explicitly faults the request
claim, each of two lease updates, response-history update and deferred commit.
Each exception must expose one pending claim, the expected updated-lease prefix
in request order, and an empty or complete response as appropriate. No grants may
escape alongside the error. Every application row must survive the failed call.

The fixture first renews three real assignments to seed prior replay history.
The new batch includes only two, in reversed order; the third active attempt,
all phase deadlines, ownership, capacity and unrelated rows remain unchanged.
Recovery with the same request must return ordered authorities, exactly 30 seconds
from a database-bounded server timestamp, the unchanged phase deadlines, and
matching committed expiry/history. History identity and creation time are checked;
the prior history remains byte-identical.

Reordered replay returns the caller's order and original grant bounds while its
fresh `ServerTime` is checked against that replay's request window. Neither replay
nor a conflicting generation may change stored rows. Fault installation requires
the isolated schema. A fresh-context review found no substantive issues.

Evidence: `.local/verification/r06-lease-rollback-{initial,final,control,lint}.log`.
The full lease race suite includes concurrent replay/overlapping batches, scheduler
independence, session takeover, expiry/rejection, mixed decisions and fresh-time
checks. A test-only overlay disabling the claim fault fails for the intended
missing-boundary reason. This gate checks database metadata, not worker/network
deadline enforcement.

## Work assignment

`TestAcquisitionRollsBackEachAssignmentWriteAndDeferredCommit` covers assignment
without queue blockers. Its seven faults follow the attempt, reservation, job
state/counter/sequence, event, scheduler cursor, request response and deferred
commit. Exceptions must show the expected pending ownership/capacity/history/
rotation prefix and database-bounded 30-second lease and 137-second startup time.
The failed operation must return an empty result and preserve every stored row.

The fixture already has an active assignment in another project. Recovery with
the same request must create one generation-1 assignment with the submitted
canonical spec and resource amounts, unchanged queue eligibility, correct queue
wait, exact reservation/event/request and the new project cursor. Request hashing
is independently checked against the established operation tag; event/request/
attempt times are database-bounded and the cursor uses the assignment clock.
All prior attempts, reservations, events and requests must remain byte-identical.

Replay returns the same assignment and grant bounds with request-bounded fresh
server time. It changes no stored rows, spends no additional project turn and
does not report another new assignment/queue-wait observation. The initial test
incorrectly compared the retry list's YAML order; the corrected expectation uses
the submitted canonical representation, whose unordered retry set is sorted.
Review prompted the independent persisted-request-hash check and found no
remaining substantive issues after that correction.

Evidence: `.local/verification/r06-assignment-rollback-{initial,green,final,reviewed,control,lint,lint-final}.log`.
The broader race run includes acquisition eligibility/capacity/replay, blocker
sampling/locks, project rotation and queue timing. A test-only overlay disabling
the attempt fault fails for the intended missing-boundary reason. Faults require
the isolated schema. No-work and queue-blocker boundaries have separate gates;
this metadata gate does not prove physical worker execution.

## No-work acquisition

`TestAcquisitionNoWorkRollsBackResponseAndDeferredCommit` covers response INSERT
and deferred Commit for an empty queue and a draining worker, for four cases.
Each fault must observe the new request while preserving the preexisting live
assignment, lease, phase deadline and project cursor. Failure exposes no result
and leaves every application row unchanged.

Same-request recovery returns the exact expected no-work result. Only one request
row may be appended, with the correct host/session/request, null attempt, reason,
independently computed operation hash and DB-bounded creation time. Every other
row, including queued work, active reservations and prior history, stays strict.
After new work arrives and draining is cleared, replay still returns the original
no-work result without changing rows or rotation. A fresh request acquires work.

Evidence: `.local/verification/r06-no-work-rollback-{initial,final,control,repository}.log`.
The race run includes assignment rollback, no-work replay, nonrevival and scheduler
response-failure regressions. A test-only overlay disabling the response fault
fails for the intended missing-boundary reason. Fresh-context review found no
substantive issues; cross-model review was skipped in this autonomous run. These
fixtures do not sample diagnostics; their INSERT/ring replacement has a separate gate.

## Acquisition diagnostics

`TestAcquisitionDiagnosticsRollBackEachWriteAndDeferredCommit` samples two stale
histories: one with a vacant slot and one with all 16 slots occupied. It faults
the diagnostic INSERT, the oldest-slot UPDATE, and every later assignment write
through Commit. The no-work path faults both diagnostic writes, its response and
Commit. There are 13 cases. A third job has fresh history that must not be sampled;
an unrelated cross-project assignment seeds live authority/capacity and history.

The injected error must expose the exact prefix of complete diagnostic rows in
job-ID order. New entries have the requested host/session/request, attempt counter,
reason and independently expected slot. IDs must follow prior history, allowing
sequence gaps after rollback; entries share the selection's database-bounded
timestamp. Every untouched slot remains identical. Failure exposes no result and
restores every application row, including the entry tentatively evicted by UPDATE.

Same-request recovery changes exactly the two intended slots, commits the exact
request/hash/time and assignment ownership/capacity/event/cursor or no-work result,
and preserves all other history. Assignment lease/startup bounds are independently
checked; old append-only rows and immutable/unrelated data stay strict. Replay
preserves stored rows and the entire assignment except request-bounded fresh
server time, or preserves the exact no-work response. It cannot resample history.

Evidence: `.local/verification/r06-diagnostics-rollback-{initial,final,control,lint}.log`.
The final race run includes acquisition, diagnostic history/schema, scheduler
rotation and queue timing. Disabling the ring-update fault with a test-only
overlay fails for the intended missing-boundary reason. Fresh-context review
found no substantive issues; cross-model review was skipped in this autonomous
run. Only fixture observations are aged to bypass the cooldown; no natural
30-second wait, worker execution or storage-byte proof is claimed.

## Session registration and aliases

`TestRegistrationRollsBackEachWriteAndDeferredCommit` faults five first-session
boundaries: session insertion, worker capacity/readiness update, registration
alias insertion, audit insertion and deferred Commit. Existing sessions fault
alias insertion/Commit while REGISTERING and READY, for nine cases in total.
Exception details must show the exact pending session/worker/alias/audit prefix;
errors expose no session and preserve every application row.

The fixture advertises smaller nondefault resource claims and the strict quota
capability. Recovery with the same request checks exact claims/readiness, session
generation/hash/defaults, alias/audit identity and DB-bounded creation/liveness
times. The expected hash is encoded independently, excludes the request UUID and
normalizes capability order. Provisioned permissions/limits and an unrelated live
assignment remain strict; prior sessions, aliases and audit history survive.

Adding an alias to a current session changes only one registration row. Reversing
capability order preserves its replay identity. Readiness, cleanup requirement,
capacity, current session and liveness stay unchanged in both tested states.
Exact replay is inert; a changed valid CPU claim conflicts without stored mutation.

Evidence: `.local/verification/r06-registration-rollback-{initial,final,control,repository}.log`.
The final race run includes existing registration, heartbeat and recovery tests.
An overlay disabling the ready-session alias fault fails for the intended missing-
boundary reason. Fresh-context review found no substantive gaps; cross-model
review was skipped in this autonomous run. Faults require the disposable schema.
Takeover/fencing writes and physical readiness remain separate gates.

## Heartbeat cleanup and refresh

`TestHeartbeatRollsBackEachCleanupWriteAndDeferredCommit` uses an operator-approved
takeover to create two fenced LOST attempts with quarantined reservations. Eight
faults cover each reservation release/attempt cleanup flag, session sequence,
worker readiness/liveness, audit and deferred Commit. Three further faults cover
sequence, worker update and Commit for an already READY worker's ordinary refresh,
which must not add an audit. There are 11 cases.

Cleanup iterates a map, so the first/second fault is selected by pending row
counts rather than an assumed attempt order. Exception details must expose the
exact released/cleaned/partial pair counts and sequence/request/hash/readiness/
liveness/audit prefix. The result stays empty on error, and every fixture-schema
application row must survive failure, including both reservations and old history.

Same-report recovery releases exactly the predecessor capacity, clears only its
cleanup flags and advances the current session's sequence/request/hash and
readiness clock. The expected hash independently encodes the empty inventory as
`[]`. Generation/fences, execution deadlines, immutable/resource fields and a
second worker's live assignment remain unchanged. Cleanup adds one exact,
DB-bounded audit; ordinary refresh preserves the entire audit table. Replay with
`[]` instead of nil inventory changes no rows or liveness, and a changed valid
disk-pressure report cannot reuse the accepted sequence.

Evidence: `.local/verification/r06-heartbeat-rollback-{initial,final,control,lint}.log`.
The final race run includes registration, recovery, heartbeat and takeover-renewal
regressions. An overlay disabling the first reservation fault fails for the
intended missing-boundary reason. Fresh-context review found no substantive
issues; cross-model review was skipped in this autonomous run. Faults require the
disposable schema. Setup uses approved database takeover, not naturally expired
leases or actual containers; physical cleanup remains covered by runtime gates.

## Operator takeover approval

`TestTakeoverApprovalRollsBackEachWriteAndDeferredCommit` faults the approval
INSERT, audit INSERT and deferred Commit. Each fault is scoped to the exact
worker/from/to approval. Exception details must expose the expected unused
approval/audit prefix without creating a replacement session. Complete pending
attempt, reservation, session, worker and job rows must equal their original
snapshots; counts alone cannot hide a changed lease or reserved resource amount.
Every application row must also survive the failed transaction.

The fixture has two live assignments, queued work and another worker's existing
approval/audit. Recovery appends exactly one unused approval and one null-credential
operator audit with the correct identity and DB-bounded times. All prior rows and
other application tables remain unchanged. Exact replay is inert; a different
replacement UUID conflicts without stored mutation. Approval itself does not
fence a session or grant new execution authority.

Evidence: `.local/verification/r06-takeover-approval-rollback-{initial,final,reviewed,control,control-final,repository,lint}.log`.
The final race regression run covers takeover, recovery and registration. Review
prompted the exact audit predicate and full pending authority-row comparisons;
the reconciled review found no remaining substantive gaps. An overlay disabling
the approval fault fails for the intended missing-boundary reason. Cross-model
review was skipped in this autonomous run. Faults require the isolated schema;
executing replacement/fencing and physical cleanup remain separate gates.

## Approved takeover fencing

`TestTakeoverFencingRollsBackEachWriteAndDeferredCommit` replaces an approved
session with two unexpired ASSIGNED, retryable standalone jobs. Twenty faults
cover each job's finished/retry lifecycle counter, attempt, reservation, job and
loss event; old-session fence, approval consumption, fencing audit, replacement
session, worker claims/readiness, registration alias, registration audit and
deferred Commit. Counters exercise INSERT on the first job and UPSERT's UPDATE
on the second. AFTER row triggers observe the complete statement's changes, so
both counter rows are expected at either counter fault, consistent with
[PostgreSQL 17 trigger semantics](https://www.postgresql.org/docs/17/sql-createtrigger.html).

Each injected exception captures complete rows from every fixture-schema table.
An independent model compares the exact pending prefix, preserving immutable
fields, unrelated live work, existing history and an unrelated lifecycle counter.
JSON numbers retain integer precision. Failure returns no replacement session and
restores the entire original snapshot. Dynamic capture requires the disposable
schema and quotes catalog identifiers.

Same-request recovery marks both attempts LOST/WORKER_LOST, quarantines their
reservations, schedules retries and creates generation 2 in REGISTERING with the
submitted smaller capacity claims. Assertions check exact counter increments,
event/approval/audit identity, registration hash and a shared database-bounded
recovery clock. Retry eligibility must agree between event and persisted metadata,
remain in the submitted equal-jitter interval and preserve the same attempt's
delay across rollback/recovery at PostgreSQL microsecond precision. Exact replay,
old-session registration/renewal and used-approval replay cannot change rows or
revive authority. Quarantined capacity is not released by fencing.

The UTC assertion exposed a production defect: the database timestamp decoder
could preserve the host's local timezone in retry-event JSON, violating spec §6.
`fenceLostAttempt` now normalizes its clock to UTC before deriving/serializing
retry eligibility. This preserves the instant and serves both takeover and reaper.
`TestReaperEmitsUTCRetryEligibility` uses a separate fixture pool with an explicit
non-UTC timestamp decoder, verifies that precondition, accelerates only a fixture
lease and invokes the real reaper. It catches removal of the fix even on a UTC
host without changing process-global timezone state.

```sh
TZ=America/New_York sh scripts/test-store.sh .tools/go/bin/go test \
  -race -tags integration \
  -run '^(TestTakeoverFencingRollsBackEachWriteAndDeferredCommit|TestReaperEmitsUTCRetryEligibility)$' \
  -count=1 -v -timeout 3m ./internal/store
```

Evidence: `.local/verification/r06-takeover-fencing-rollback-{green,final,utc-green,utc-host,repository,lint-final}.log`.
Both takeover and reaper UTC assertions failed before the fix; the fixed suite
passes under America/New_York and UTC. The test-only production overlay removing
normalization fails the reaper regression under UTC
(`r06-fencing-utc-regression-control.log`). Disabling a counter fault also fails
for the intended missing-boundary reason (`r06-takeover-fencing-rollback-control-final.log`).
Fresh-context reviews found no remaining substantive issues within this scope;
cross-model review was skipped in this autonomous run.

This covers approved live-session takeover with retryable standalone work.
Natural-expiry, cancelled/exhausted/phase-timeout outcomes, sweep fail-fast writes
and physical cleanup are separate paths. The [timestamp audit](timestamps.md)
records the subsequent serialization fixes; reaper's complete write inventory
remains open.

## Upload declarations and backend binding

`TestUploadDeclarationRollsBackEachWriteAndDeferredCommit` covers four paths:

| Path | Explicit faults |
| --- | --- |
| Single-part creation | declaration, job sequence, creation event, deferred Commit (4) |
| Multipart creation | declaration, multipart identity, job sequence, creation event, deferred Commit (5) |
| Bind a new declaration | the four multipart creation writes, backend binding, second job sequence, initialization event, deferred Commit (8) |
| Bind an existing declaration | backend binding, job sequence, initialization event, deferred Commit (4) |

Each of the 21 faults captures complete fixture-schema rows. An independent
prefix model allows only the expected new declaration/initialization, backend
binding, job sequence and events. It checks the full persisted upload owner,
generation, request hash, kind/name, size/digest, part count/size and server-owned
project/job/attempt/upload object path. Hash encoding is independent of
`UploadRequest.hash` and production request/authority field tags. Generated UUIDs must be canonical;
creation/event times must be bounded by the database request clock. All existing
rows and immutable fields remain strict, including a verified log artifact,
finalization history, earlier events, an unrelated queued job and a separate
unbound multipart declaration.

An injected error must expose no declaration and restore every row. Removing the
fault lets the same request recover the exact final prefix and matching response,
with unchanged leases/deadlines and fresh server time. Existing initialization
identity/time survives binding. Exact replay is inert; changed content and changed
backend identity conflict without mutation. IDs generated by an uncommitted,
rejected call need not equal those of recovery. Initialization creates no storage
upload here; these checks prove metadata transactions, not actual storage bytes or
signed capabilities.

Evidence: `.local/verification/r06-upload-declaration-rollback-{verified,final,reviewed,control,control-reviewed,vet-final,lint-final}.log`.
The broader upload admission/limits/expiry/replay and multipart suites pass. A
test-only overlay disabling the existing-declaration backend UPDATE fault fails
for the expected missing-boundary reason. Tagged vet and lint pass. The preceding
part-grant slice passed repository test/lint/smoke; production source is unchanged
in both slices. Review prompted independent nested authority encoding and the
unrelated multipart row. A production overlay deliberately binding all unbound
uploads is rejected by the pending full-row comparison
(`r06-upload-binding-isolation-control.log`). Reconciled fresh-context review found
no remaining substantive issues; cross-model review was skipped in this autonomous run.

## Multipart part grants

`TestMultipartPartRollsBackInsertAndDeferredCommit` faults the checksum INSERT and
deferred Commit in the real `PrepareMultipartPart` transaction. Each exact
injected error must return an empty result. Exception details capture every
fixture table; the pending snapshot must equal the baseline plus exactly the
target upload/part/hash row, with database-request-bounded creation time. Failure
must then restore every stored row.

The fixture already has part 1 on the target upload and part 2 on a different
upload. Recovery adds only the target part 2, preserving both old rows, immutable
upload/backend identity, leases, deadlines, reservations, job/event history and
worker state. Its response returns the original upload and unchanged authority
bounds with fresh DB-bounded server time. Exact replay is inert; a changed hash
conflicts without mutation. Faults require the disposable test schema, and dynamic
snapshot identifiers are quoted. No capability is signed and no storage bytes
are transferred by this metadata gate.

Evidence: `.local/verification/r06-part-rollback-{initial,final,control,repository}.log`.
Multipart initialization/parts/completion and upload replay race regressions pass.
A test-only overlay disabling the INSERT fault fails for the intended missed-
boundary reason. Fresh-context review found no substantive issues; cross-model
review was skipped in this autonomous run. This closes this transaction's two
boundaries, not declaration, backend binding, multipart completion or verification.

## Multipart completion

`TestMultipartCompletionRollsBackEachWriteAndDeferredCommit` exercises both
transactions through the public `CompleteMultipartUpload`. Six faults cover the
prepared intent INSERT/Commit, followed by stored-version UPDATE, job sequence,
stored event and second Commit. Every exception must identify the intended
table/operation, expose the exact complete pending schema prefix and return no
result. The request hash independently encodes authority, ordered parts/ETags/
checksums, upload identity and the optional expected object, without production
field tags.

A first-transaction failure must restore every row and never invoke storage.
The callback independently checks that the complete prepared intent is already
durable, with null version/time and DB-bounded creation. A later failure preserves
exactly that intent and rolls back every tentative version/sequence/event write.
Recovery repeats the controlled callback using unchanged upload/backend and part
evidence, then stores one exact version/time and one matching event. It preserves
leases, deadlines, capacity, attempt/job outcome and all other rows; recording
storage completion does not create a verified artifact or canonical result.

The fixture includes another prepared multipart upload, a verified log artifact,
an unrelated live assignment and a queued job. These expose overbroad completion
or job updates and protect prior history. Exact accepted replay must skip the
callback and change no rows. A conflicting ETag must fail before the callback.
This is a metadata/callback gate, not actual storage byte transfer. A callback may
repeat after second-stage rollback; accepted version replay must not repeat it.

The initial six cases passed; broader multipart/artifact/upload race suites and
tagged vet/lint pass. Review prompted distinct active/queued jobs. A production
overlay broadening the job UPDATE is rejected specifically by unexpected pending
job rows; disabling the version fault is rejected for the missed boundary.
Reconciled fresh-context review found no remaining substantive issues; cross-model
review was skipped in this autonomous run. Evidence:
`.local/verification/r06-multipart-completion-rollback-{initial,final,reviewed,control,vet-final,lint-final}.log`
and `r06-multipart-sequence-isolation-control.log` in the same directory. The prior
native repository gate remains applicable because only integration tests changed.

## Artifact verification and aliases

`TestArtifactVerificationRollsBackEachWriteAndDeferredCommit` adds eight public
`FinalizeUpload` cases: finalization intent INSERT/Commit, verified artifact
INSERT/job sequence/event/Commit, and alias INSERT/Commit for an already verified
upload. Each exact injected failure returns an empty result, captures the expected
complete pending schema prefix and rolls back the correct transaction.

Preflight failures preserve the original snapshot and never invoke the verifier.
Second-stage failures preserve only the committed finalization intent; tentative
artifact/history writes disappear. The intent hash independently encodes request,
authority and object field order/tags. Recovery verifies the same exact object,
binds the artifact to the committed finalization UUID/version, records one matching
event and returns that artifact's DB-bounded verification time. It preserves every
other row, including another verified log, active assignment and queued job.
Verification itself does not accept a job or release capacity.

An alias appends only its finalization request. It skips verification and preserves
the existing artifact UUID/version/time, original finalization binding and event
history. Exact replay changes no rows and skips the verifier. A changed version
conflicts with an empty result, also without verification or stored mutation.
Callbacks here model trusted verification sequencing; no actual bytes are read.

All eight cases and the broader verification/version-contention/request-budget/
takeover/multipart/upload race suites pass. Review prompted checking the conflict
result as well as its error and snapshot. A production overlay returning artifact
metadata alongside `ErrConflict` is rejected by that assertion; disabling the
artifact INSERT fault fails for the expected missed-boundary reason. Reconciled
fresh-context review found no remaining issues; cross-model review was skipped in
this autonomous run. Tagged vet/lint pass. The prior native gate is reused because
only integration tests changed. Evidence:
`.local/verification/r06-artifact-verification-rollback-{initial,final,reviewed,control,vet-final,lint-final}.log`
and `r06-artifact-conflict-result-control.log` in the same directory.

## Successful result publication

`TestSuccessfulCompletionRollsBackEachWriteAndDeferredCommit` exercises eleven
occurrences: completion INSERT, two OUTPUT references, two LOG references, outcome
counter UPSERT, attempt, reservation, job, completion event and deferred Commit.
The fixture has a prior canonical success/counter, another live assignment, queued
work and an unrelated retry counter. Every exact injected error must expose no
result and restore all fixture-schema rows, including old canonical manifests.

Each exception captures the complete pending schema. An independent prefix model
checks the entire completion manifest and digest, exact verified object versions,
authority, spec/hash, ordered output/log identities, attempt history, empty metrics
contract and DB-bounded clocks. It then permits only the reached reference/counter/
attempt/reservation/job/event writes. Immutable resource/authority fields and all
unrelated rows remain strict. The accepted job manifest must equal the independently
checked completion manifest; its attempt pointer, terminal clock and released
reservation appear only at their expected boundaries.

Same-request recovery commits one exact canonical result, all four references and
one counter increment. Returned manifest bytes must equal stored completion bytes.
Replay with reversed output order returns those same bytes without another release,
counter increment or any stored mutation. A changed completion UUID conflicts with
an empty result and leaves every row unchanged. This is a database metadata gate;
actual verified storage bytes and physical cleanup have separate runtime evidence.

Evidence: `.local/verification/r06-success-completion-rollback-{initial,green,final,control,vet,lint}.log`.
The broader completion/cancellation/retry/expiry/lifecycle/retained-replay race
suite passes. Disabling the second-output reference fault with a test-only overlay
is rejected for the missed boundary. A production overlay substituting incorrect
output versions is rejected specifically by the independent manifest comparison
(`r06-completion-version-identity-control.log` in the same directory). Fresh-context
review found no substantive issues within this scope; cross-model review was
skipped in this autonomous run. Tagged vet/lint pass; prior native evidence
is reused because only integration tests changed. This gate covers a stopped,
successful standalone attempt with four references and an existing outcome counter.
Failed/retry/cancel/quarantine and sweep fail-fast write paths remain separate.

## Failed and cancelled result completion

`TestFailedAndCancelledCompletionRollsBackEachWriteAndDeferredCommit` adds 68
cases across retryable and permanent failure with confirmed or uncertain physical
stop, cancellation acknowledgement, and exhausted retries. Each standalone fixture
faults the completion, two OUTPUT/two LOG references, each enabled finish/retry
counter, attempt, reservation, job, completion event and deferred Commit. Cancellation
uses the real cancellation operation before the snapshot; exhaustion uses an admitted
one-attempt policy. The target starts FINALIZING with verified diagnostic references,
complete logs and observed exit code zero.

An independent full-schema prefix model checks the diagnostic manifest/digest,
exact verified versions, reached reference inserts, outcome classification and all
other rows. Counter rows share one SQL statement, so an AFTER counter fault observes
both enabled rows. Every exact injected error returns an empty result and restores
the original snapshot, including cancellation intent/history, an earlier canonical
success, unrelated active/queued work and counters.

Recovery accepts only the diagnostic outcome: failed/cancelled attempts leave the
job's canonical result empty and return no manifest. Confirmed stop releases capacity;
uncertain stop quarantines it with cleanup pending. Retryable first attempts become
RETRY_WAIT; permanent or exhausted failures become FAILED; acknowledged cancellation
becomes CANCELLED. The nondefault retry policy uses 7-second initial and 19-second
maximum backoff. Because the final authority clock follows possible counter waits,
jitter is bounded against the DB request window (start + 3.5 seconds through end +
7 seconds), independently of the earlier manifest/finished-at sample. The event and
persisted eligibility must agree at PostgreSQL microsecond precision. Output-order
replay changes no rows; a changed completion UUID conflicts with an empty result.

These are database metadata checks, not physical cleanup or storage-byte evidence.
They cover the standalone FINALIZING paths above; unlaunched timeout classification
has separate existing tests; conditional sweep fail-fast is covered below.
The shared manifest/digest helpers retain the eleven successful publication cases.

All 68 cases pass, along with the broader completion/cancellation/retry/expiry/
lifecycle/retained-replay race suite. A disabled retry-counter fault fails for the
missed-boundary reason. A production overlay releasing an uncertain-stop reservation
is rejected on that exact pending row. Fresh-context review found no substantive
issues within this contract; cross-model review was skipped in this autonomous run.
Tagged vet/lint pass; the prior native gate is reused because only integration tests
changed. Evidence: `.local/verification/r06-failed-completion-{rollback-initial,rollback-final,fault-control,vet,lint}.log`
and `r06-completion-quarantine-control.log` in the same directory. Shared success
helper regression evidence: `r06-completion-outcomes-success-regression.log`.

## Expiry reaping and standalone loss outcomes

`TestReaperRollsBackEachWriteAndDeferredCommit` adds 46 cases through public
`ReapExpiredAttempts`: lease loss with retry or exhausted budget, cancellation of
a running target, and STARTING/RUNNING/FINALIZING phase timeout. Every enabled
outcome-counter UPSERT, attempt, reservation, job, event, worker update and deferred
Commit is explicitly faulted. Counter baselines are nonzero to exercise UPDATE;
a prior canonical success and unrelated live/queued work remain in the snapshot.

Targets reach their phases through real acquisition/report APIs. Cancellation uses
the real intent API. Only the selected deadline is moved into the past to avoid
wall-clock sleeps; the other assignment remains live. Existing classification tests
cover ASSIGNED startup timeout, non-opted-in retry, and earliest/equal deadline
precedence without multiplying the identical durable-write inventory.

Each exact injected error returns a processed count of zero. Its complete pending
schema must match the independently expected prefix, including all counter changes
from the same SQL statement. The rolled-back full-schema snapshot must equal the
baseline. Recovery processes exactly one target, preserves prior history and
canonical results, records the explicit outcome, quarantines capacity, marks cleanup
pending and makes the host REGISTERING/unreconciled. Timeout/cancel/exhausted outcomes
remain terminal; retryable loss becomes RETRY_WAIT with the admitted 7/19-second
backoff policy. UTC clocks are DB-window bounded, event and DB eligibility agree at
microsecond precision, and first-attempt jitter stays within 3.5–7 seconds and
stable across rollback/recovery within one microsecond of timestamp truncation.

Repeated reaping returns zero without mutations. Late completion returns the saved
terminal attempt state and cannot create a completion record, canonical manifest
or new authority. This standalone metadata gate does not prove physical cleanup,
actual container execution or storage bytes. Conditional sweep failure remains a
separate inventory item.

All 46 cases pass with the related expiry/deadline/recovery/takeover/lifecycle/
sweep-failure race regressions. Disabling an expired-lease counter fault is rejected
for the missed boundary; a production overlay keeping the host READY/reconciled is
rejected specifically on that pending worker row. Fresh-context review found no
substantive issues; cross-model review was skipped in this autonomous run. Tagged
vet/lint pass; the prior native gate is reused because only integration tests changed.
Evidence: `.local/verification/r06-reaper-rollback-{initial,final,fault-control,vet,lint}.log`
and `r06-reaper-readiness-control.log` in the same directory.

## Conditional sweep fail-fast

`TestSweepFailFastRollsBackEachSiblingWriteAndDeferredCommit` adds 24 public-call
cases: permanent `CompleteAttempt` failure or finalization-timeout reaping, each
with cancel-running disabled/enabled. A four-child fixture reaches source failure,
a retry-wait sibling with real prior failure history, an active sibling and a
queued sibling. It also retains a prior canonical success, an unrelated standalone
job and another sweep. Acquisition, phases and retry setup use the real APIs;
only the reaped source's finalization deadline is moved into the past.

Every eligible sibling job UPDATE and fail-fast event INSERT is deliberately
faulted, as is deferred Commit. These sibling writes share one data-modifying CTE;
AFTER faults see the complete statement. The full-schema prefix oracle combines
the independently checked source transition with only the exact allowed sibling
state/intent/sequence/terminal-clock/event changes. Reaping's later worker update
must be absent at an immediate sibling fault and present at deferred Commit.

Errors expose no completion result or processed count and restore every original
row. Recovery commits source failure and sibling intent together. Queued/retry-wait
siblings become CANCELLED with bounded terminal clocks. An active sibling becomes
CANCELLING only under the enabled policy; its attempt, reservation and current
pointer remain unchanged. The source's stopped completion releases its reservation;
uncertain timeout quarantines capacity and makes the worker ineligible. No canonical
result is published. Repeated calls preserve all history, counters and capacity.

The two standalone prefix helpers accept a narrowly scoped expected-row extension
for these explicit sibling effects; their existing standalone cases run unchanged.
Existing functional tests retain fail-fast-disabled, retry-preserves-siblings,
lease-loss and session-takeover coverage. This gate inventories the shared CTE in
completion and reaper transactions; it does not claim exhaustive caller/policy
permutations or physical cleanup evidence.

All 24 cases and the broader sweep/completion/reaper/takeover/deadline/lifecycle
race regressions pass, including all existing standalone cases for the extended
helpers. Disabling a live-sibling event fault is rejected for the missed boundary. A production overlay removing the sweep scope is rejected on unexpected
pending jobs/events for unrelated work. Fresh-context review found no substantive
issues; cross-model review was skipped in this autonomous run. Tagged vet/lint pass;
prior native evidence is reused because only integration tests changed. Evidence:
`.local/verification/r06-sweep-failure-rollback-{initial,final,fault-control,vet,lint}.log`
and `r06-sweep-failure-scope-control.log` in the same directory.

## Dataset declaration, registration and removal

`TestDatasetDeclarationAndRegistrationRollBackWriteAndDeferredCommit` faults
INSERT/Commit for declarations and verified registration (four cases).
`TestDatasetRemovalRollsBackEachWriteAndDeferredCommit` faults the tombstone,
paired operator audit and Commit (three cases). The baseline retains an existing
same-project dataset referenced by a queued job, its frozen input binding, operator
authorization/history and another project's registered exact version.

Every exact injected error exposes an empty DTO, the complete expected pending
schema and an unchanged rolled-back snapshot. Declaration expectations independently
encode the immutable name/size/hash claim and server-UUID/project storage path.
Registration checks the verifier's exact immutable object, persisted version and
all manifest file fields. The expected manifest has independent slice storage
before production receives its request. Failed registration verifies once, recovery
twice in total, while accepted/conflicting replay skips verification and changes
no rows. These callbacks model sequencing, not actual storage-byte validation.

Removal appends only the target tombstone and scoped audit. Its UTC removed time
is DB-window bounded; deleted time remains nil. Audit IDs must be fresh, allowing
nontransactional sequence gaps after rollback. Recovery returns exact identity,
name and clock; repeated intent is inert. Removed resolution returns no bindings,
and declaration/registration replays expose no usable identity or data and skip
verification. Existing referenced/foreign data, bindings and history remain exact.
Physical deletion receipts are a separate cleanup transaction and inventory.

All seven cases and related declaration/registration/resolution/removal race
regressions pass. Review found and corrected an ignored resolver error payload and
an aliased expected manifest. Reconciled fresh-context review found no remaining
substantive issues; cross-model review was skipped in this autonomous run. Overlays
are rejected for disabled deferred registration fault, a stored version differing
from the verified version, mutation of the caller's manifest slice, and bindings
returned alongside a removal error. Tagged vet/lint pass; prior native evidence is
reused because only integration tests changed. Evidence:
`.local/verification/r06-dataset-rollback-{initial,green,final,reviewed,fault-control,vet-final,lint-final}.log`
and `r06-dataset-{version,manifest-alias,resolver-payload}-control.log` in that directory.

## Project token creation and revocation

`TestTokenChangesRollBackEachWriteAndDeferredCommit` faults the token row, paired
audit and deferred Commit for creation and revocation (six cases). Existing
same-project operator/submit credentials, a foreign project's credential/audit,
and live/queued work with worker authority remain in each full-schema snapshot.
Every exact failure exposes the expected complete pending prefix, rolls back every
row and leaves the original token's authentication unchanged. Failed creation
returns neither bearer secret nor token ID.

Creation permits only a new canonical UUID, unique SHA-256-shaped digest, exact
project/submit role, bounded UTC creation time and one linked creation audit.
Random secret bits are intentionally unavailable after failure. On recovery the
returned secret is independently hashed and must match the durable digest, token
ID and exact authenticated principal. No raw bearer secret appears in test failure
diagnostics. Revocation changes only the target clock and one linked audit;
recovery immediately rejects authentication with an empty principal. Repeated
revocation changes no clocks, history, other credentials or work authority. Audit
identities must be fresh without assuming sequence rollback.

All six cases and related token permissions/revocation/disabled-project/operator-
drain race regressions pass. A disabled revocation fault fails for the missed
boundary. An overlay returning a secret with a failed Commit is rejected without
printing that secret. Fresh-context review found no substantive issues; cross-model
review was skipped in this autonomous run. Tagged vet/lint pass; prior native
repository evidence is reused because only integration tests changed. Evidence:
`.local/verification/r06-token-rollback-{initial,green,final,fault-control,vet,lint}.log`
and `r06-token-error-secret-control.log` in the same directory. The initial build
failure was an unused test import, removed before the passing runs.

## Worker provisioning and credential revocation

`TestWorkerProvisionRollsBackEachWriteAndDeferredCommit` faults host, authorization,
credential, both project bindings, worker audit and Commit (seven cases).
`TestWorkerCredentialRevocationRollsBackEachWriteAndDeferredCommit` faults the
credential update, audit and Commit (three cases). The strengthened baseline keeps
an existing ready host with live/queued work and authority, another project's
provisioned host/credential/permissions/audit, and an operator token/history.

Every exact error must expose its complete expected pending prefix and restore
every original schema row. Failed provisioning returns no partial identity and
its certificate cannot resolve to a worker. Expected labels/project storage is
independent of the mutable caller request. Nondefault resources/slots/labels,
sorted project bindings and certificate fingerprint are exact. A new host remains
REGISTERING, unhealthy and unreconciled, with no session or capabilities; provisioning
alone never claims runtime readiness.

Recovery binds the exact host/credential identities and certificate lookup. Duplicate
certificate provisioning conflicts with an empty identity and no partial host.
Revocation changes only its target credential clock and audit: failure retains
authentication, recovery rejects it with an empty identity, and repeats are inert.
Other host credentials and all existing sessions, reservations, leases, permissions
and jobs remain strict. Audit IDs must be fresh, allowing sequence gaps. These
checks cover database certificate lookup, not a real TLS handshake or physical stop;
credential revocation does not claim containers have stopped.

All ten cases and related provisioning/authentication/revocation/concurrent-
duplicate regressions pass. A second host/credential was added to make isolation
observable. An overlay revoking every credential is rejected on the unrelated
pending row; disabling the second project-binding fault is rejected for exposing
an accepted identity. Reconciled fresh-context review found no substantive issues
within the canonical UUID/linkage contract; this gate does not assert UUID version
or entropy. Cross-model review was skipped in this autonomous run. Tagged vet/lint
pass; prior native evidence is reused because only integration tests changed.
The final rerun with corrected fixture cleanup left zero Docker volumes/cache.
Evidence: `.local/verification/r06-worker-admin-rollback-{initial,final,cleanup-verified,fault-control,vet,lint}.log`
and `r06-worker-revocation-scope-control.log` in the same directory.

## Worker drain intent

`TestWorkerDrainRollsBackEachWriteAndDeferredCommit` faults worker UPDATE, worker
audit, operator audit and deferred Commit from READY and preexisting QUARANTINED
states (eight cases). The health fixture is established before the snapshot; it
is not a physical fault or cleanup demonstration. Existing active/queued work,
authority/capacity, unrelated host/credential and operator history remain strict.

Every exact error returns an empty DTO, exposes the independently expected full
pending prefix and restores every original row. Recovery changes only the target
drain flag and READY-to-DRAINING transition, or preserves QUARANTINED, plus the two
exact host/operator audits. Audit clocks are UTC and DB-window bounded; identities
are fresh without assuming sequence rollback. Repeated intent returns the same DTO
and changes no rows, including heartbeat/health, credentials, permissions, sessions,
leases/deadlines, reservations, jobs and all prior history. Broader admission,
renewal, concurrency and authorization behavior has separate functional tests.

All eight cases and related drain/provision/revocation race regressions pass.
An overlay overwriting quarantine with DRAINING fails on the pending worker row;
a disabled operator-audit fault is rejected for returning accepted intent. Fresh-
context review found no substantive issues; cross-model review was skipped in this
autonomous run. Tagged vet/lint pass; prior native evidence is reused because only
integration tests changed. Evidence:
`.local/verification/r06-worker-drain-rollback-{initial,final,fault-control,vet,lint}.log`
and `r06-worker-drain-health-control.log` in the same directory.

## Failed/cancelled-only sweep retry

`TestSweepRetryRollsBackEachOccurrenceAndDeferredCommit` faults all eleven
occurrences: key claim, retry sweep, both fresh jobs, all four input bindings,
both submitted events and deferred Commit. Its original four-child matrix has
success/failed/cancelled/success outcomes, verified canonical metrics/results,
two resolved mounts per child and nondefault resources/priority. Unrelated live
and queued work remains in the full-schema baseline.

Exact errors return no sweep/child DTO, expose the expected complete pending
schema and restore every original row. Jobs, input bindings and events each use
one batch statement; AFTER row faults see the whole batch. Expected declaration/
hash bind frozen source JSON and the explicit ordered nonrectangular selection
without calling the production retry serializer. New children copy immutable
spec/hash/resources/priority and both exact dataset bindings, with fresh identities,
parent links, contiguous subset indices, zero attempts, QUEUED state, no accepted
result/current attempt/cancellation/terminal clock, and one lineage-bound event.

Recovery of the same key returns exact sweep/child identity, declaration hash,
policy, ordered lineage and DB-window UTC creation time. Replay changes only the
response's replay marker; all persisted rows and clocks remain unchanged, including
successful originals and their large numeric metrics. The generalized source
fixture now resolves real ordered input bindings and preserves its default callers.
This is metadata evidence; dataset callbacks do not validate actual object bytes.

All eleven cases and the full existing retry regression gate pass, including
concurrency/scoping/policy/lineage and the 1,000-child boundary. An overlay dropping
the second mount fails on exact pending input rows. Disabling the cancelled-child
event fault is rejected for exposing accepted identities. Fresh-context review
found no substantive issues; cross-model review was skipped in this autonomous
run. Tagged vet/lint pass; prior native evidence is reused because only integration
tests changed. Evidence: `.local/verification/r06-sweep-retry-{fixture-regression,fixture-green,rollback-initial,rollback-final,rollback-fault-control,rollback-vet,rollback-lint,input-control}.log`.

## Retention policy update

`TestRetentionPolicyRollsBackEachWriteAndDeferredCommit` faults the project policy
UPDATE, trusted audit INSERT and deferred Commit (three cases). Its baseline has
an existing canonical success and already-sealed artifact expiry, another project,
active/queued work and operator/worker history. The aged completed-at fixture is
set before sealing; this is metadata evidence, not elapsed-time or object deletion.

Every exact injected error exposes the complete independent pending prefix and
restores every original row. Recovery changes only the requested project's four
retention fields and one correctly scoped nil-token audit with a fresh identity
and UTC DB-window timestamp. Existing tombstone expiry/retention/deletion fields,
results, authority, credentials, quotas and other project policy remain strict.
Exact policy reads are inert. The setter has no stable request-ID contract;
repeating the setter may legitimately append another policy-update audit.

All three cases and related policy/eligibility/concurrency/frozen-expiry/dataset/
active-work race regressions pass. An overlay updating every project's policy is
rejected on the unrelated pending project row; disabling the audit fault fails
for the missed boundary. Fresh-context review found no substantive issues;
cross-model review was skipped in this autonomous run. Tagged vet/lint pass; prior
native evidence is reused because only integration tests changed. Evidence:
`.local/verification/r06-retention-policy-rollback-{initial,final,fault-control,vet,lint}.log`
and `r06-retention-policy-scope-control.log` in the same directory.

## Artifact retention tombstones

`TestArtifactRetentionRollsBackEachInsertAndDeferredCommit` faults each of four
artifact tombstone INSERT occurrences and deferred Commit for successful and
permanently failed attempts (ten cases). Two outputs and two log artifacts use
nondefault 17/31-second outcome policies. A second project's eligible artifact,
prior accepted results and unrelated live/queued work remain unchanged.

The independently constructed complete pending schema checks exact artifact and
upload identities, frozen policy, finish-relative expiry, null deletion receipts
and DB-window creation clocks. Batch AFTER faults observe all four INSERT rows.
Every exact injected error returns no deletion targets and restores every original
row. Recovery returns exactly those four immutable key/version/size/hash targets;
repeat sealing is inert. Backdated fixture finish times establish eligibility,
not elapsed wall time, storage-byte verification or physical deletion.

The initial cases found local-offset return timestamps. `TombstoneExpiredArtifacts`
now normalizes both returned clocks to UTC without changing their instants or
eligibility. A non-UTC decoder/database pool makes this deterministic on UTC hosts;
function-scoped UTC fault snapshots preserve strict comparison with the baseline.
An initial fixture-format mismatch was corrected before the final gate. All ten
cases pass; omitting normalization fails the recovered response clock assertion,
and disabling the deferred fault fails for exposing accepted targets. Related
retention/cleanup/UTC race regressions, tagged vet and `make test lint smoke` pass. Fresh-context review
identified the fixture issue and found no further substantive issues after its
correction; cross-model review was skipped in this autonomous run. Evidence:
`.local/verification/r06-artifact-retention-{rollback-initial,rollback-utc-red,rollback-utc-green,utc-control,fault-control,regressions,vet,repository}.log`.

## Artifact deletion acknowledgements

`TestArtifactCleanupRollsBackEachReceiptAndImplicitCommit` faults each of four
`deleted_at` receipt UPDATEs and their implicit deferred commits (eight cases).
All four exact-version targets are sealed through the public retention operation;
only the disposable fixture grace clock is accelerated. Another eligible project,
accepted manifests, log metadata and unrelated execution authority remain strict.

The callback checks each frozen key/version in order and requires a null receipt
before confirming absence. The full pending schema contains exactly the receipts
through the faulted row, with independently bounded DB clocks. After failure,
resetting only that receipt to null must match the entire durable schema: earlier
per-object receipts stay committed. Counters/cursor report only accepted receipts.
Recovery replays the failed identity and later pending targets, preserves every
earlier receipt and leaves repeated completed cleanup inert.

Callbacks model confirmed storage absence; PostgreSQL cannot undo an external
deletion. These checks prove receipt sequencing and replay metadata, not physical
byte deletion or a database transaction spanning storage I/O. Existing real-storage
evidence remains separate. All eight cases pass in 4.66 seconds. A future-clock
overlay fails the request-clock bound; disabling the deferred fault fails the
partial-progress assertion. Tagged vet/lint pass. Related cleanup/retention and
full native evidence from the immediately preceding production slice are reused
because this slice changes only integration tests. Fresh-context review found no
substantive issues; cross-model review was skipped in this autonomous run.
Evidence: `.local/verification/r06-artifact-cleanup-{rollback-initial,clock-control,fault-control,vet,lint}.log`
and `r06-artifact-retention-{regressions,repository}.log` in the same directory.

## Orphan upload retention tombstones

`TestOrphanRetentionRollsBackEachInsertAndDeferredCommit` faults all six upload
seal INSERT occurrences and deferred Commit (seven cases). Four verified output/
log versions and two unverified output declarations distinguish frozen exclusions
from null exclusions. The fixture also has an eligible foreign project and an
actual unverified upload owned by another live attempt. Public declarations use
valid live authority; only completed-at fixture clocks are backdated.

Independent complete pending schemas permit only the six intended seals, with
exact upload/key/exclusion, 43-second policy and 120-second expiry floor derived
from frozen attempt finish times. Batch AFTER faults see the complete INSERT.
Every exact error exposes no authority and restores all original rows. Same-call
recovery returns exact UTC targets; repeat sealing is inert. The live upload,
eligible foreign upload, canonical results, worker authority and all other tables
remain unchanged. Explicit non-UTC decoding and function-scoped UTC snapshots make
the response/snapshot checks deterministic on UTC hosts.

All seven reviewed cases pass in 4.25 seconds. Review prompted an actual live
upload and explicit decoder; no remaining substantive issues were found. Earlier
fixture iterations correctly failed complete-log admission with unverified logs,
then failed an output-name mismatch on the live job; valid output declarations
and a live log declaration corrected those fixtures. An unused import and format
failure were also fixed before the final gate. Cross-model review was skipped in
this autonomous run. Removing project scoping fails on the unexpected foreign
pending seal; disabling the commit fault fails for exposing accepted authority.
Tagged vet/lint pass; existing artifact fixture regressions
and the immediately prior affected retention/native gates are reused because only
integration tests changed. No actual age, uploaded bytes or physical deletion is
claimed. Evidence:
`.local/verification/r06-orphan-retention-{fixture-regression,fixture-green,rollback-initial,rollback-green,rollback-final,rollback-reviewed,scope-control-final,fault-control-final,vet-final,lint-final}.log`
and `r06-retention-utc-{regressions-final,repository}.log` in the same directory.

## Orphan version tombstones

`TestOrphanVersionsRollBackEachInsertAndDeferredCommit` faults both exact-version
INSERT occurrences and deferred Commit for verified and unverified upload owners
(six cases). Each baseline retains a version for every sealed upload. Requests
contain two new versions, a duplicate, an existing same-owner version and, for the
verified owner, its protected version. The complete independent pending schema
permits only the two new rows for the selected owner, fresh UTC DB-window clocks
and null deletion/attempt receipts. All prior versions, upload seals, active work,
project history and other metadata remain strict.

Exact errors expose no cleanup targets and restore every row. Recovery returns
the exact ordered upload/key/version/UTC identities; reversed replay returns no
new targets and changes no rows. Explicit non-UTC decoding and UTC fault snapshots
separate response representation from schema serialization. The initial oracle
omitted the later `last_attempt_at` column; adding its required null expectation
made all six cases pass in 3.63 seconds.

An owner-scope overlay limited to the new-version operation fails on unexpected
other-owner pending rows; disabling the commit fault exposes accepted targets and
fails. The initial broad overlay failed during baseline seeding and was narrowed
before this pending-row check. Fresh-context review found no remaining substantive issues; cross-model review
was skipped in this autonomous run. Tagged vet/lint pass. Existing affected
retention/cleanup and native gates are reused for this test-only addition. These
metadata declarations do not establish stored bytes or physical deletion.
Evidence: `.local/verification/r06-orphan-version-{rollback-initial,rollback-green,owner-control,owner-control-final,fault-control,vet,lint}.log`
and `r06-retention-utc-{regressions-final,repository}.log` in the same directory.

## Multipart cleanup retention tombstones

`TestMultipartRetentionRollsBackInsertAndDeferredCommit` faults INSERT and deferred
Commit with bound and unbound multipart declarations (four cases). Each fixture
has two terminal declarations; a public one-item batch seals the earlier UUID
before the baseline, so an existing durable cleanup decision must remain unchanged.

The independent complete pending schema permits only the remaining upload's seal,
binding its exact key/initializer/backend (including null backend), default policy,
finish-relative expiry and request-clock-bounded creation. Exact errors expose no
abort targets and restore every row. Recovery returns the exact UTC identity and
policy clocks; repeat sealing is inert. Broader active-work, project scoping,
eligibility and policy concurrency remain covered by existing functional gates.
These metadata checks claim no storage abort, uploaded bytes or actual fixture age.

All four cases pass in 1.38 seconds. Replacing the returned initializer with a
different canonical UUID fails exact recovery; suppressing the deferred fault
fails for exposing accepted authority. Fresh-context review found no substantive
issues; cross-model review was skipped autonomously. Tagged vet/lint pass; prior
affected retention and full native evidence is reused for this test-only addition.
Evidence: `.local/verification/r06-multipart-retention-{rollback-initial,identity-control,fault-control,vet,lint}.log`
and `r06-retention-utc-{regressions-final,repository}.log` in the same directory.

## Dataset orphan upload tombstones

`TestDatasetOrphanRetentionRollsBackEachInsertAndDeferredCommit` faults the
registered and unregistered upload seal INSERTs and deferred Commit (three cases).
A fresh same-project declaration and old eligible foreign declaration make age
and project scoping observable. The registered dataset's exact version/manifest,
all upload declarations, policy and trusted history stay immutable.

The complete independently expected pending schema permits exactly two seals:
registered-version versus null exclusion, 43-second policy, declaration-relative
120-second expiry floor, UTC DB-window creation and a separate 120-second
post-seal cleanup grace. Exact errors expose no cleanup authority and restore all
rows. Recovery returns the exact ordered key/exclusion/UTC policy clocks; repeat
sealing is inert. Explicit non-UTC decoding and UTC function snapshots keep the
oracle independent of host timezone. Backdated declarations establish metadata
eligibility only; no actual age, stored bytes or physical deletion is claimed.

All three cases pass in 1.06 seconds. Removing project scoping fails on the
unexpected foreign pending seal; suppressing the commit fault fails for exposing
accepted targets. Fresh-context review found no substantive issues; cross-model
review was skipped autonomously. Tagged vet/lint pass. Prior affected dataset
retention/concurrency and full native evidence is reused for this test-only slice.
Evidence: `.local/verification/r06-dataset-orphan-{rollback-initial,scope-control,fault-control,vet,lint}.log`
and `r06-retention-utc-{regressions-final,repository}.log` in the same directory.

## Orphan cleanup scan seeding

`TestOrphanCleanupSeedRollsBackEachWriteAndDeferredCommit` reaches scan INSERT,
both known-version INSERT occurrences and deferred Commit through public
`ReconcileOrphanCleanup` (four cases). Failed verification intents provide two
known reclaimable versions; a subsequently verified version is protected and a
prior version receipt stays strict. The independent pending schema permits only
an empty-marker/revision-zero scan with a DB-window due clock and, after the batch
statement, exactly the two known versions with null deletion/attempt receipts.

Exact errors expose no scan/deletion progress, invoke no storage callbacks and
restore every original row. Recovery observes the complete committed seed inside
the listing callback, then deliberately cancels the following I/O stage. The public
result correctly reports one failed listing and cancellation, while preserving
the committed seed and performing no deletion. Repeated seeding preserves every
row. This isolates the seed transaction without claiming that the whole reconciler
or external storage effects share one transaction.

All four final cases pass in 1.74 seconds. A future scan-clock overlay fails the
DB request window; disabling the commit fault unexpectedly reaches listing and
fails. Fresh-context review found no substantive issues; cross-model review was
skipped autonomously. Tagged vet/lint pass. Prior affected orphan functional/race
and full native gates are reused for this test-only slice. Callback metadata
proves sequencing, not actual bytes, deletion or elapsed fixture age. Evidence:
`.local/verification/r06-orphan-seed-{rollback-initial,rollback-final,clock-control,fault-control,vet,lint}.log`
and `r06-retention-utc-{regressions-final,repository}.log` in the same directory.

## Orphan cleanup inventory pages

`TestOrphanCleanupPageRollsBackEachWriteAndDeferredCommit` reaches cursor UPDATE,
both discovered-version INSERTs and deferred Commit through the public reconciler
for continuation and finished pages (eight cases). The baseline already contains
known versions, a retained receipt, protected verified data and an opaque prior
cursor. Pages include new, existing and protected versions.

Independent complete pending schemas bind exact cursor markers, revision advance,
immediate continuation versus 60-second rescan clocks and only the two new version
rows. Exact errors expose no committed scan/deletion progress and restore every
original row. Recovery observes committed cursor/versions inside the next deletion
callback, then deliberately cancels before a receipt can be stored. The result
reports one scan and one cancelled deletion attempt; prior and new receipt fields
remain unchanged. Stale revision-one replay with both existing and previously
unseen versions is inert. This is page metadata
sequencing, not a successful byte deletion or a transaction across storage I/O.

Initial cases passed in 3.25 seconds; review identified that existing-version-only
stale replay could be masked by conflict skips. The strengthened unseen-version
gate passes all eight cases in 3.48 seconds. A one-day rescan corruption fails the exact
request-clock window; disabling the commit fault unexpectedly reaches deletion
and fails. Removing the stale-response early return fails on newly authorized
stale rows. Fresh-context review found no remaining substantive issues after the
correction; cross-model review was skipped autonomously. Tagged vet/lint pass; existing affected orphan race/functional and full
native evidence is reused for this test-only slice. Evidence:
`.local/verification/r06-orphan-page-{rollback-initial,rollback-reviewed,clock-control,fault-control,stale-control,vet-final,lint-final}.log`
and `r06-retention-utc-{regressions-final,repository}.log` in the same directory.

## Orphan deletion and failed-attempt receipts

`TestOrphanCleanupReceiptsRollBackEachWriteAndImplicitCommit` faults each of three
receipt UPDATEs and implicit deferred commits for confirmed absence and uncertain
storage outcomes (twelve cases). The fixture already has committed scan/version
discovery; only its next listing time is postponed beyond the test budget to
isolate receipts. Known/protected provenance and prior version records stay strict.

Each callback validates exact key/version order and requires no saved deletion
before reporting its modeled outcome. Complete independent pending schemas permit
only bounded `last_attempt_at` and, after confirmed absence, `deleted_at` clocks.
Every exact error restores only the current receipt's original fields, retaining
earlier per-version commits byte for byte. Partial attempted/deleted/failed counts
match storage outcomes. Recovery repeats the failed identity and later targets,
preserves earlier receipt clocks and checks exact invocation counts. Completed
replay performs no I/O or metadata changes. Database rollback cannot undo an
external deletion; these callbacks establish metadata sequencing, not actual bytes.

All twelve cases pass in 4.46 seconds. An overlay acknowledging uncertain absence
fails the exact pending schema; suppressing the commit fault fails partial counters.
Fresh-context review found no substantive issues; cross-model review was skipped
autonomously. Tagged vet/lint pass; previous affected orphan race/functional and
native evidence is reused for this test-only addition. Evidence:
`.local/verification/r06-orphan-receipt-{rollback-initial,outcome-control,fault-control,vet,lint}.log`
and `r06-retention-utc-{regressions-final,repository}.log` in the same directory.

## Job and sweep metadata expiry seals

`TestMetadataSealRollsBackInsertAndDeferredCommit` faults seal INSERT and deferred
Commit for standalone and two-child sweep scopes (four cases). An independently
verified prior seal has exact 90-day policy and terminal-derived expiry, then must
survive a policy change to 17 seconds unchanged. Current targets use the 86,400-
second minimum retry horizon. Sweep children are deliberately aged three and two
days, making latest-child expiry independent of incidental clock differences.

Complete independent pending schemas permit exactly the correctly typed scope
seal, project/nullable job/sweep identities, effective policy, latest-terminal
expiry and UTC DB-window creation. Exact errors return a zero DTO and restore
every row, including the prior seal, history and unrelated active/queued authority.
Recovery returns the exact UTC identity and clocks; replay through either sweep
child preserves that seal and all stored rows. Explicit non-UTC decoding and UTC
fault snapshots separate response representation from snapshot encoding.

Initial cases passed in 1.51 seconds. Review prompted independent prior-policy
validation and deliberately distinct child ages; all four strengthened cases pass
in 1.58 seconds. A recovered-scope identity overlay fails the exact DTO check;
disabling the commit fault exposes accepted authority and fails. Fresh-context
review found no remaining substantive issues; cross-model review was skipped
autonomously. Tagged vet/lint pass; prior affected metadata and native gates are
reused for this test-only slice. Only disposable terminal clocks are changed; no
actual age, payload reclamation or storage-byte deletion is claimed. Evidence:
`.local/verification/r06-metadata-seal-{rollback-initial,rollback-reviewed,identity-control,fault-control,vet,lint}.log`
and `r06-retention-utc-{regressions-final,repository}.log` in the same directory.

## Multipart cleanup scan seeding

`TestMultipartCleanupSeedRollsBackEachWriteAndDeferredCommit` faults scan INSERT
and deferred Commit for unbound declarations, plus the bound-abort INSERT for
bound declarations (five cases). Independent complete pending schemas permit an
empty-marker/revision-zero due scan and, only after its write, the exact bound
backend at revision one with null attempt/confirmation fields.

Exact errors expose no cleanup progress or storage callbacks and restore every
row. Recovery observes the complete committed seed inside listing, then deliberately
cancels later I/O. Repeated seeding preserves scan clocks and pending aborts. A
separate metadata-only confirmed receipt establishes acknowledged replay: both
inside listing and after cancellation, its confirmation, revision, timestamps and
all other rows must remain unchanged. No physical abort or uploaded bytes are
claimed by these metadata fixtures.

Initial five cases passed in 2.13 seconds. Review found pending-only replay could
miss reopening confirmation; the strengthened acknowledged-row gate passes in
2.15 seconds. An unconditional reseed upsert that clears confirmation is rejected
at the acknowledged snapshot. A retargeted backend fails pending rows; suppressing
the commit fault unexpectedly reaches listing and fails. Fresh-context review
found no remaining substantive issues; cross-model review was skipped autonomously.
Tagged vet/lint pass; prior affected multipart and native gates are reused for this
test-only slice. Evidence:
`.local/verification/r06-multipart-seed-{rollback-initial,rollback-reviewed,identity-control,fault-control,reopen-control,vet-final,lint-final}.log`
and `r06-retention-utc-{regressions-final,repository}.log` in the same directory.

## Multipart cleanup inventory pages

`TestMultipartCleanupPageRollsBackEachWriteAndDeferredCommit` faults cursor UPDATE,
two new-backend INSERTs, rediscovery UPDATEs for confirmed and pending backends,
and deferred Commit for continuing/finished pages (twelve cases). The baseline
independently verifies revision-one confirmation/pending state and DB-window prior
attempt/confirmation clocks. Each page's ordered statements have a distinct prefix.

Independent complete pending schemas bind exact cursor/revision and immediate or
60-second rescan, new revision-one pending identities, incremented rediscovery
revisions and cleared confirmations while retaining old attempt history. Exact
errors expose no committed scan/abort progress and restore every row. Recovery
observes the committed full page inside abort before deliberately cancelling that
following receipt stage. Expected partial counters and unchanged receipt clocks
are checked. Original and previously unseen stale-revision pages cannot reopen
revisions, clear confirmations or authorize new targets. Callback metadata does
not establish physical abort, object deletion or actual terminal age.

Initial twelve cases passed; review prompted independent fixture receipt-clock
bounds. All reviewed cases and existing multipart cleanup functional/race/migration
regressions pass (package 9.415 seconds, page cases 4.53 seconds). Lost rediscovery
revision increments fail pending rows; removing stale-response rejection changes
the replay snapshot; disabling the commit fault unexpectedly reaches abort.
Fresh-context review found no remaining substantive issues; cross-model review
was skipped autonomously. Tagged vet/lint pass; native R06ak evidence is reused
for this test-only slice. Evidence:
`.local/verification/r06-multipart-page-{rollback-initial,rollback-reviewed-regressions,revision-control,stale-control,fault-control,vet-final,lint-final}.log`.

## Multipart abort and failed-attempt receipts

`TestMultipartCleanupReceiptsRollBackEachWriteAndImplicitCommit` faults each of
three ordered backend receipt UPDATEs, immediately and at implicit commit, for
confirmed and uncertain outcomes (twelve cases). Public reconciliation uses two
new pending identities, one previously attempted pending identity and a prior
confirmed bound backend. Complete independent pending schemas constrain exact
key/backend identities, unchanged revisions and DB-window attempt/confirmation
clocks. Errors preserve exact partial counters and earlier committed receipts;
only the failed current receipt restores its original fields, including its prior
attempt clock. Recovery retries pending identities, preserves prior confirmations
and completed receipt clocks, and completed replay performs no I/O or writes.

All twelve cases passed in 4.91 seconds (package 6.329 seconds). Incorrectly
confirming an uncertain abort fails the pending-row oracle; suppressing the commit
fault exposes incorrect partial counters. Fresh-context review found no substantive
issues; cross-model review was skipped in autonomous goal execution. Tagged vet
and lint pass. Existing multipart functional/rediscovery-race/migration evidence
is `r06-multipart-page-rollback-reviewed-regressions.log`; native R06ak evidence is
reused for this test-only addition. Metadata callbacks establish no physical abort
or reclaimed storage. Evidence:
`.local/verification/r06-multipart-receipt-{rollback-initial,confirm-control,fault-control,vet,lint}.log`.

## Dataset orphan cleanup scan seeding

`TestDatasetOrphanCleanupSeedRollsBackInsertAndImplicitCommit` faults the scan
INSERT and its implicit commit through public reconciliation after fixture grant
grace. Complete independent pending schemas require the exact upload identity,
empty cursor, revision zero and DB-window due clock while preserving the registered
dataset and frozen protected version. Both exact database errors expose no storage
I/O or committed progress and restore every row. Recovery observes the committed
seed inside listing before cancelling the next stage; repeated seeding preserves
the entire schema without advancing discovery or changing cleanup authority.

The two cases passed in 0.59 seconds; the full existing dataset orphan cleanup
page/retry/rescan/cancellation/bounds/failure-rotation gate plus these cases passed
in 2.832 seconds. Incorrect initial revision fails pending rows; suppressing the
commit fault unexpectedly reaches listing. Fresh-context review found no actionable
issues; cross-model review was skipped in autonomous goal execution. Tagged vet
and lint pass; native R06ak evidence is reused for this test-only change. Backdated
fixture clocks prove metadata eligibility, not elapsed age or physical deletion.
Evidence:
`.local/verification/r06-dataset-orphan-seed-{rollback-initial,cleanup-regressions,revision-control,fault-control,vet,lint}.log`.

## Dataset orphan cleanup inventory pages

`TestDatasetOrphanCleanupPageRollsBackEachWriteAndDeferredCommit` faults cursor
UPDATE, both newly inserted version occurrences and deferred commit across
continuing/finished pages (eight cases). The fixture independently checks the
registered protected version, prior pending/confirmed receipts and all prior
creation/attempt/deletion clock bounds. Complete pending schemas require exact
opaque markers, incremented revision, immediate/60-second rescan schedule and new
version fields/clocks; batch INSERT AFTER faults observe the entire batch. Errors
expose no committed scan/deletion progress and restore every row, including prior
confirmed absence. Recovery observes the committed page before deliberately
cancelling receipt I/O. Existing and unseen stale responses change no rows.

All eight cases passed in 2.59 seconds (package 3.990 seconds). Incorrect rescan
scheduling fails the bounded clock oracle; lost stale-response rejection changes
the replay snapshot; suppressing commit failure unexpectedly reaches deletion.
Fresh-context review found no substantive contract failures; cross-model review
was skipped in autonomous goal execution. Tagged vet/lint pass; affected dataset
cleanup evidence from R06aw and native R06ak evidence are reused for this test-only
addition. Callback metadata establishes no physical deletion or elapsed age.
Evidence:
`.local/verification/r06-dataset-orphan-page-{rollback-initial,rescan-control,stale-control,fault-control,vet,lint}.log`.

## Dataset orphan deletion and failed-attempt receipts

`TestDatasetOrphanCleanupReceiptsRollBackEachWriteAndImplicitCommit` faults each
of three ordered version receipt UPDATEs and implicit commits for confirmed and
uncertain outcomes (twelve cases). Two new pending versions, one previously
attempted pending version and a prior confirmed version establish partial progress.
Complete independent pending schemas enforce exact identities, bounded attempt/
deletion clocks and unchanged registered exclusion/history. Errors preserve prior
receipt commits and exact counters; only the failed current receipt restores its
original fields, including an existing attempt timestamp. Recovery retries pending
exact versions once, preserves earlier clocks, and completed replay changes no rows
and performs no storage callbacks.

All twelve cases passed in 3.95 seconds (package 5.288 seconds). Incorrectly
acknowledging uncertain deletion fails pending rows; suppressing the commit fault
exposes incorrect partial counters. Fresh-context review found no substantive
contract failures; cross-model review was skipped in autonomous goal execution.
Tagged vet/lint pass; affected dataset cleanup R06aw and native R06ak evidence are
reused for this test-only addition. Metadata callbacks establish no physical byte
deletion. Evidence:
`.local/verification/r06-dataset-orphan-receipt-{rollback-initial,confirm-control,fault-control,vet,lint}.log`.

## Removed-dataset deletion receipts

`TestDatasetCleanupRollsBackEachReceiptAndImplicitCommit` faults both ordered
removed-dataset receipt UPDATEs and their implicit commits (four cases). Separate
registered versions/keys, an unremoved dataset and a prior confirmed removal constrain
scope. Complete independent pending schemas permit only bounded deletion clocks;
errors preserve exact partial counters and earlier committed receipts while the
failed current receipt returns to its original pending state. Recovery retries only
unacknowledged identities, preserves earlier receipt clocks, and completed replay
performs no I/O or writes. Storage callbacks establish confirmed-absence metadata,
not actual byte deletion; fixture clocks establish grace eligibility, not real age.

An initial test-only query typo (`artifact_id` instead of `dataset_id`) failed
before receipt verification and was corrected. All four cases then passed in
1.10 seconds; both complete dataset cleanup domains, including concurrent replay,
cancellation, pages/retries/rescans and all new rollback cases, passed in 11.018
seconds. Incorrect acknowledgement clocks fail bounded timestamps; suppressing the
commit fault exposes incorrect partial counters. Fresh-context review found no
substantive contract violations; cross-model review was skipped in autonomous goal
execution. Tagged vet/lint pass; native R06ak evidence is reused for this test-only
addition. Docker ends with zero containers/volumes/build cache and about20 GiB free
on the host. Evidence:
`.local/verification/r06-dataset-cleanup-{rollback-initial,rollback-regressions,clock-control,fault-control,vet,lint}.log`.

## Canonical standalone metadata compaction

`TestMetadataCanonicalCompactionRollsBackEachWriteAndDeferredCommit` faults the
accepted completion manifest, job payload, every one of nine event DELETE
occurrences, log range, job/scope receipt INSERTs and deferred commit (fifteen
cases). PostgreSQL AFTER DELETE faults see the full batch. Complete independent
pending schemas allow only the exact statement prefix: empty canonical copies,
removed target events, cleared range/gaps and typed receipts with DB-window clocks.
Errors expose a zero result and restore every row, preserving immutable digest/
identity/cleanup authority, a prior compacted scope and unrelated queued work.
Recovery requires exactly12 reclaimed payload rows and both completion flags;
completed compaction and worker completion replay change no rows or authority.

An unused test import failed the first build and was removed; event inventories
are explicitly sorted across fixtures. The fifteen cases passed in 7.87 seconds;
the full metadata functional/migration/concurrency/read/seal plus rollback gate
passed in 15.989 seconds (canonical cases 6.51 seconds). Incorrect accounting fails
the exact recovered DTO; suppressing commit failure exposes uncommitted progress.
Fresh-context review found no substantive issues within this profile; cross-model
review was skipped in autonomous goal execution. Tagged vet/lint pass; native
R06ak evidence is reused for this test-only addition. Fixture storage receipts and
backdated clocks establish metadata semantics, not physical deletion or real age.
Evidence:
`.local/verification/r06-metadata-canonical-{rollback-initial,rollback-working,regressions,count-control,fault-control,vet,lint}.log`.

Historical noncanonical manifest/queue-blocker/input payload writes, partial bounded
batch rollback and sweep completion profiles still require explicit reconciliation.
Existing functional evidence for those branches is not a claim of per-write faults.

## Remaining inventory

The inventory distinguishes a last-stage rollback test from deliberate failure
at every write. The next bounded gaps are visible in the current source:

| Operation | Durable writes and commit | Current coverage / remaining proof |
| --- | --- | --- |
| Original sweep admission | key, sweep, each child/input/event, commit | All 11 occurrences in the two-child/two-input fixture explicitly faulted; recovery/replay checked |
| Log registration | catalog insert, commit | Both explicitly faulted with prior range, same-request recovery and continued sequence |
| Single-job admission | key, job, each input, event, commit | All six write/commit occurrences in a two-input fixture explicitly faulted; full-row rollback, same-key recovery, exact replay and conflicting replay checked |
| Cancellation | job intent/state, event, audit, commit | All four boundaries explicitly faulted in QUEUED/RETRY_WAIT/ACTIVE (12 cases); full-row rollback, stable history/capacity, timestamp-bounded recovery and repeat intent checked |
| Phase reports | request claim, attempt state/deadline, job sequence, event, commit | All five boundaries explicitly faulted on four forward paths; claim/commit on three same-phase paths (26 cases), full-row rollback and evidence-bound recovery/replay checked |
| Lease renewal | request claim, each eligible lease, response history, commit | All five occurrences explicitly faulted in a two-lease batch; full-row rollback, 30-second grants, prior history/unrelated attempt preservation, reordered replay and conflicting replay checked |
| Assignment without blockers | attempt, reservation, job state/counter/sequence, event, cursor, response, commit | All seven boundaries explicitly faulted with prior cross-project live work; full-row rollback, exact recovery and immutable replay checked |
| No-work acquisition without diagnostics | response, commit | Both faulted for QUEUE_EMPTY and draining WORKER_NOT_READY (four cases); exact recovery, prior authority/capacity preservation and stable replay after new work/readiness checked |
| Acquisition diagnostics | each sampled blocker INSERT or ring-slot UPDATE before assignment/no-work writes | Both branches and all later assignment/no-work write/commit boundaries explicitly faulted (13 cases); exact pending prefix, evicted-row restoration, retained/fresh history preservation and recovery/replay checked |
| New session and registration alias | session INSERT, worker capacity/readiness UPDATE, registration history INSERT, audit INSERT, commit; alias INSERT/commit on an existing session | All five first-session boundaries plus alias/commit while REGISTERING and READY explicitly faulted (nine cases); exact claims/hash/history recovery and inert/conflicting replay checked. Takeover fencing is separate |
| Heartbeat and predecessor cleanup | each released reservation/attempt cleanup flag, session sequence, worker readiness/clock, conditional audit, commit | All eight occurrences in a two-predecessor cleanup plus three ordinary-refresh boundaries explicitly faulted (11 cases); exact recovery, audit presence/absence, immutable authority and inert/conflicting replay checked |
| Operator takeover approval | approval INSERT, worker audit INSERT, commit | All three boundaries explicitly faulted; pending complete authority rows, full rollback, unused approval/audit recovery and inert/conflicting replay checked. Executing replacement/fencing is separate |
| Approved live-session takeover | each job's counters/attempt/reservation/state/event, old fence, used approval, fence audit, new session, worker, alias, registration audit, commit | All 20 occurrences in a two-job retryable standalone fixture explicitly faulted; complete pending/rollback rows, quarantine, retry timing, exact recovery and fenced/inert replay checked. Other outcome branches remain open |
| Standalone reaper and loss outcomes | each enabled finish/retry/expired-lease counter, attempt, reservation, job/event, worker readiness, commit | All 46 occurrences in six profiles explicitly faulted with existing counter updates; complete pending/rollback rows, exact quarantine/retry/terminal recovery and inert repeated reaping/late completion checked. Conditional sweep fail-fast is separate |
| Upload declaration and multipart binding | declaration, multipart identity, creation sequence/event, backend UPDATE, initialization sequence/event, commit | All 21 occurrences across single/multipart creation and new/existing-declaration binding explicitly faulted; exact complete prefixes, full rollback, independent hash/path/plan, authority/history preservation, recovery and replay/conflicts checked |
| Multipart part grant | immutable checksum INSERT, commit | Both explicitly faulted with complete pending/rollback rows, preserved prior same/other-upload parts, exact recovery and inert/conflicting replay |
| Multipart completion | prepared completion INSERT/commit; exact-version UPDATE, job sequence, stored event, commit | All six boundaries explicitly faulted through the public two-transaction operation; exact pending prefixes, retained prepared intent, complete rollback/recovery, immutable history/authority and callback-free accepted/conflicting replay checked |
| Artifact verification | finalization intent INSERT/commit; verified artifact INSERT, job sequence/event, commit; verified alias INSERT/commit | All eight boundaries explicitly faulted; complete pending/rollback rows, retained intent, exact finalization/artifact/version/event recovery, unchanged authority/history and callback-free alias/replay/conflicts checked |
| Successful result completion | completion/each artifact-reference INSERT, outcome counter, attempt, reservation, job, completion event, commit | All eleven occurrences explicitly faulted with two outputs/two log references; full pending/rollback rows, independently checked manifest/digest, preserved prior canonical history, exact recovery and immutable/reordered/conflicting replay checked |
| Failed/cancelled standalone completion | completion/each reference INSERT, finish/retry counters, attempt, reservation, job/event, commit | All 68 occurrences in six outcome profiles explicitly faulted; complete pending/rollback rows, independent diagnostic manifest/digest, release/quarantine/retry/terminal recovery, empty canonical results and immutable/reordered/conflicting replay checked |
| Conditional sweep fail-fast | each selected sibling job state/sequence/intent/terminal clock and fail-fast event, enclosing commit | All 24 occurrences explicitly faulted through completion/reaper with cancel-running off/on; complete source/sibling pending prefixes, full rollback, scoped recovery, retained active capacity and inert replay checked. Other caller/policy functional evidence remains separate |
| Dataset declaration/registration/removal | declaration INSERT/commit; verified registration INSERT/commit; tombstone/audit/commit | All seven boundaries explicitly faulted; independent claim/path/version/manifest, complete pending/rollback rows, exact UTC recovery, retained input bindings/foreign data, inert replay and empty conflicts/removed payloads checked |
| Project token creation/revocation | token INSERT or revoke UPDATE, linked audit INSERT, commit | All six boundaries explicitly faulted; exact complete pending/rollback rows, empty failure credentials, durable secret-to-digest/scope recovery, preserved prior/foreign authorization and inert revocation replay checked |
| Worker provisioning/revocation | host, authorization, credential, each project binding, worker audit, commit; credential revoke/audit/commit | All ten boundaries explicitly faulted; complete pending/rollback rows, exact independent configuration/fingerprint, empty failed/conflicting identities, scoped certificate lookup/revoke recovery and preserved unrelated host/execution authority checked |
| Worker drain | target flag/state, worker audit, operator audit, commit | All eight boundaries from READY/QUARANTINED explicitly faulted; complete pending/rollback schemas, exact health-preserving drain/audit recovery, prior/unrelated authority preservation and inert replay checked |
| Failed/cancelled-only sweep retry | claim, retry sweep, each child/input/event, commit | All eleven occurrences explicitly faulted in a two-child/two-mount subset; complete pending/rollback rows, exact frozen declaration/hash/lineage/bindings, fresh lifecycle state and inert same-key replay checked |
| Retention policy | project policy UPDATE, trusted audit, commit | All three boundaries explicitly faulted; complete pending/rollback rows, exact scoped policy/audit recovery, unchanged frozen expiry and unrelated project/work state, inert reads checked |
| Artifact retention | each expired artifact INSERT, commit | All ten occurrences across success/failure explicitly faulted; complete pending/rollback rows, frozen outcome policy/expiry, exact UTC immutable targets, unrelated eligible project preservation, recovery and inert repeat sealing checked |
| Artifact deletion acknowledgements | each confirmed exact-version receipt UPDATE, implicit commit | All eight occurrences explicitly faulted; complete pending schemas, rollback of only the current receipt, preservation of earlier commits, exact partial progress and metadata callback replay/recovery checked |
| Orphan upload retention | each upload seal INSERT, commit | All seven occurrences explicitly faulted; full pending/rollback schemas, independent verified/null exclusion, short-policy floor, exact UTC recovery, live upload/foreign candidate preservation and inert repeat sealing checked |
| Orphan version tombstones | each discovered version INSERT, commit | All six occurrences with verified/null owner exclusions explicitly faulted; full pending/rollback schemas, preserved same/other-owner records, deduplicated/protected filtering, exact UTC recovery and inert reordered replay checked |
| Multipart cleanup retention | seal INSERT, commit with bound/unbound binding | All four occurrences explicitly faulted; full pending/rollback schemas, immutable prior seal/binding preservation, exact backend/initializer/key and UTC policy-clock recovery, inert repeat checked |
| Dataset orphan upload retention | each registered/unregistered seal INSERT, commit | All three occurrences explicitly faulted; full pending/rollback schemas, exact protected/null exclusions, short-policy floor and post-seal grace, fresh/foreign preservation, exact UTC recovery and inert repeat checked |
| Orphan cleanup scan seeding | scan INSERT, each known-version INSERT, commit | All four occurrences explicitly faulted through the public reconciler; full pending/rollback schemas, protected/prior version preservation, committed seed visible before following cancelled I/O, inert reseeding checked |
| Orphan cleanup inventory page | cursor UPDATE, each discovered version INSERT, commit | All eight occurrences for continuing/finished pages explicitly faulted; complete pending/rollback schemas, exact opaque cursor/revision/rescan recovery visible before cancelled next I/O, prior/protected data and existing/unseen stale-version preservation checked |
| Orphan deletion/failed-attempt receipts | each last-attempt/deletion UPDATE, implicit commit | All twelve occurrences for confirmed/uncertain outcomes explicitly faulted; complete pending schemas, current-only rollback, exact partial counters, retained earlier commits, immutable callback identities/counts and inert completed replay checked |
| Job/sweep metadata expiry seal | scope INSERT, commit | All four occurrences explicitly faulted; complete pending/rollback schemas, independently frozen prior policy, minimum horizon/latest-sibling expiry, exact typed UTC recovery, live-work preservation and inert cross-child replay checked |
| Multipart cleanup scan seeding | scan INSERT, conditional bound-abort INSERT, commit | All five occurrences explicitly faulted; complete pending/rollback schemas, exact binding/initial revision, committed pre-I/O recovery and unchanged pending/acknowledged reseed snapshots checked |
| Multipart cleanup inventory page | cursor UPDATE, each new INSERT/rediscovery UPDATE, commit | All twelve occurrences for continuing/finished pages explicitly faulted; complete independent statement prefixes, new/reopened pending revisions, retained prior attempt clocks, exact pre-I/O committed recovery and original/unseen stale-replay protection checked |

| Multipart abort/failed-attempt receipts | each last-attempt/confirmation UPDATE, implicit commit | All twelve occurrences for confirmed/uncertain outcomes explicitly faulted; complete pending schemas, current-only rollback, retained earlier confirmations/clocks, exact partial counters, pending-only recovery and inert completed replay checked |

| Dataset orphan cleanup scan seeding | scan INSERT, implicit commit | Both boundaries explicitly faulted through public reconciliation; independent full schemas, exact initial cursor/revision/clock, registered-version preservation, committed pre-I/O recovery and unchanged reseed snapshot checked |

| Dataset orphan inventory pages | cursor UPDATE, each discovered version INSERT, commit | All eight continuing/finished page occurrences explicitly faulted; complete independent prefixes, protected and prior confirmed/pending version preservation, exact pre-I/O recovery and existing/unseen stale-response rejection checked |

| Dataset orphan deletion/failed-attempt receipts | each last-attempt/deletion UPDATE, implicit commit | All twelve confirmed/uncertain outcome occurrences explicitly faulted; complete schemas, current-only rollback, earlier receipt/clock preservation, exact partial counters, pending-only recovery and inert completed replay checked |

| Removed-dataset deletion receipts | each deletion UPDATE, implicit commit | All four occurrences explicitly faulted; complete independent pending schemas, exact partial counters, current-only rollback, prior confirmed/unremoved dataset preservation, pending-only recovery and inert completed replay checked |

| Canonical standalone metadata compaction | accepted manifest/job payload UPDATEs, each event DELETE, log-range UPDATE, job/scope receipts, commit | All fifteen occurrences explicitly faulted; exact independent statement prefixes, full rollback, prior/live preservation, exact scope/count recovery and immutable completed/worker replay checked |

Other durable operations still need their existing assertions reconciled against
all writes and commit, rather than inferred from a final audit/event failure:

| Operation group | Source and remaining inventory |
| --- | --- |
| Retention and cleanup | Remaining metadata compaction: historical manifests, queue blockers, input release, partial bounded batches and sweep completion. Inventory each transaction and reuse existing failure evidence only where it reaches that boundary |

These completed gates do not close the entire §21.2 or R06 requirement. The list
above makes the next reconciliation work concrete; runtime/storage evidence remains
separate, and no storage side effect can be rolled back by a PostgreSQL transaction.
