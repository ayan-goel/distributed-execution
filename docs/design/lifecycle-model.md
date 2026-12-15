# Generated lifecycle interleavings

`TestGeneratedLifecycleInterleavings` compares a small independent policy oracle
with real PostgreSQL store transactions. It runs 32 reproducible seeds of 24
commands. Fixed prefixes guarantee important boundaries; seeded tails vary the
remaining order. Failures report the seed, full trace, step, expected decision
and preceding model state.

Each isolated schema has one target job, one ready worker, a required 32-byte
output and a one-attempt retry policy. The target requests the worker's full CPU,
memory and scratch capacity. A second queued job probes capacity while the target
is active. The adapter binds generated IDs but does not infer expected lifecycle
state from database observations or reuse production transition helpers.

## What the gate checks

The checks cover the following parts of the spec's [eight invariants](../spec.md#73-core-invariants):

| Invariant | Assertions after every command |
| --- | --- |
| One active owner | Target attempt count, current pointer, exact worker/session/generation 1, and global active-attempt uniqueness |
| Reserved ownership | Active reservation matches the job's demand and worker; every retained reservation, including quarantine, keeps that exact demand |
| Capacity | CPU, memory, scratch and slot totals include active and quarantined reservations; competing work cannot obtain capacity during an active assignment |
| Fencing | Expired attempts cannot renew, advance phase, verify output or complete; production reaping changes the terminal outcome and retains quarantine |
| Canonical results | Only success has an accepted pointer/manifest; returned and stored completion identity, submitted spec/hash and exact output metadata match the fixture |
| Cancellation | Intent at each preparation cut prevents success; acknowledgement resolves cancellation; success committed first survives subsequent cancellation |
| Authority on request loss | An already-cancelled DB context changes no lease or state; this is a DB cancellation check, not a network-partition simulation |
| Upload versus acceptance | Declaration and verification leave the job active with no canonical result until accepted completion |

Preparation has separate STARTING, RUNNING, FINALIZING, declaration and verification
commands. Cancellation and lease expiry interrupt these steps independently.
Fresh renewal must advance the persisted lease and return its exact bounds.
Replay cannot renew the database lease or borrow a later request's grant; initially
rejected renewal decisions remain rejected. Other mutations preserve the issued
lease. Unchanged phases preserve their deadline.

Terminal snapshots freeze job, attempt, reservation, completion, upload declaration
and artifact rows.
Accepted completion responses must preserve the original bytes and identity.
Seed 1 also waits for the original terminal lease to expire naturally, then replays
the exact accepted completion without rewriting that terminal row.

## Reproduce

With the repository toolchain and Docker available:

```sh
sh scripts/test-store.sh .tools/go/bin/go test -race -tags integration \
  -run '^TestGeneratedLifecycleInterleavings$' -count=1 -v -timeout 3m ./internal/store
```

The wrapper creates and removes disposable PostgreSQL. Ordinary `make test` also
checks explicit oracle examples and bounded, repeatable trace generation.
The generated suite is included in the store integration package.

## Verification boundary

This is bounded exploration, not exhaustive model checking. It excludes retries,
multiple generations, session takeover, concurrent command execution, metadata
retention and physical execution. The existing race, rollback and worker/runtime
fault gates remain necessary. The wider R06 API and invariant audit remains open.

Most expiry commands accelerate only the target lease in an explicitly checked
`test_` schema; production fencing/reaping then handles that lease. This fixture is
not natural-expiry evidence. The terminal replay trace separately waits for real
database time. Unmodeled live lease or phase expiry fails explicitly instead of
changing the oracle to match observed state.

Artifact verification uses a metadata callback fixture. It does not validate object
bytes or a real storage service. Likewise, a cancelled DB request does not prove
network disconnection or Rust supervision behavior. Those boundaries have separate
[worker lease](worker-leases.md), [runtime failure](../verification/runtime-failures.md),
[multipart](multipart-uploads.md) and [independent worker](../verification/independent-workers.md) gates.
No production lifecycle, API or protocol behavior changes in this slice.
