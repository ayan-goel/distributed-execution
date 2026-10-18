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

## Remaining inventory

Original sweep admission is now explicit rather than inferred from validation
rejection or retry-sweep tests. Log catalog registration still needs insert/commit
fault coverage. It performs one INSERT followed by commit and has no separate
job-event write. Other core operations already have named event/history/manifest
rollback tests, but their earlier writes must still be reconciled against the
specification before the full R06 requirement is closed. See the
[contract audit](contract-audit.md) for the wider surface and existing race evidence.
