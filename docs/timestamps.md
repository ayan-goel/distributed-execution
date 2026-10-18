# UTC timestamp serialization

Spec §6 requires UTC server timestamps and database-clock lease comparisons.
PostgreSQL stores timestamp instants, but Go decoding can attach the host's local
zone, and PostgreSQL JSON formatting can use the connection timezone. Explicit
normalization at serialization/read boundaries preserves the instant while
removing that deployment-dependent representation.

## Verified output paths

| Path | UTC boundary and evidence |
| --- | --- |
| Takeover/reaper retry events | `fenceLostAttempt` normalizes its clock; [takeover rollback and deterministic reaper regression](transaction-rollback.md#approved-takeover-fencing) |
| Phase events | `appendPhaseEvent` serializes `phaseDeadline.UTC()`; STARTING, RUNNING and FINALIZING cases compare the event to the persisted deadline |
| Completion events/manifests | UTC retry eligibility and current/historical attempt creation/finish times; a real failed attempt followed by successful generation 2 checks both histories and unchanged saved manifests/replay |
| Lease grants/history | Fresh and replay grants normalize all three times after authority decisions; independent DB-clock request bounds, exact lease duration, persisted bounds and immutable replay history are checked |
| Log catalog reads | `registeredAt` is normalized before leaving the store; the exact persisted instant and unchanged database snapshot are checked |
| Queue diagnostics | Both job inspection and direct history use one decoder that normalizes `observedAt`; the test exercises PostgreSQL JSON under a non-UTC connection timezone and preserves stored rows |
| Dataset removal | `removedAt` and non-null `deletedAt` use UTC; pending and completed cleanup replay check persisted instants, unchanged metadata and stable responses while preserving null before cleanup |
| Artifact retention | `expiresAt` and `createdAt` use UTC; ten success/failure rollback and recovery cases compare exact persisted instants with an explicit non-UTC decoder, including on UTC hosts |

These conversions do not change retry delays, lease/phase comparisons, capacity,
outcomes or stored timestamp instants. Already accepted manifest/event JSON is not
rewritten: its saved replay evidence remains immutable. Historical local-offset
JSON can therefore remain in existing records. New manifests normalize attempt
history when they are constructed.

## Reproduction

`nonUTCFixturePool` clones an isolated test pool, preserves its existing connection
hook, configures an explicit fixed-offset timestamp decoder and a non-UTC database
timezone, and verifies both preconditions. It changes no process-global timezone
or original fixture connections. Thus the regression works on UTC hosts too.

```sh
TZ=UTC sh scripts/test-store.sh .tools/go/bin/go test -race -tags integration \
  -run '^(TestPhaseEventJSONUsesUTC|TestCompletionJSONUsesUTCWithHistoricalAttempts|TestLeaseHistoryJSONUsesUTC|TestLogCatalogJSONUsesUTC|TestQueueHistoryJSONUsesUTC|TestReaperEmitsUTCRetryEligibility|TestDatasetRemovalJSONUsesUTCBeforeAndAfterCleanup)$' \
  -count=1 -v -timeout 3m ./internal/store
```

All five new paths failed before normalization. After the fix, the UTC-host gate
passed, the affected phase/completion/lease/log/queue/takeover race suites passed
under America/New_York, and repository tests/lint/smoke passed. Review prompted
independent request-clock bounds for lease ServerTime; the strengthened gate and
reconciled review passed. Cross-model review was skipped in this autonomous run.
Local evidence: `.local/verification/r06-utc-serialization-{red,green,regressions,reviewed,repository}.log`.

The dataset-removal regression separately failed on the post-cleanup local-offset
response before its fix, then passed alongside the existing removal/cleanup race
tests and other UTC regressions. Its deletion callback asserts exact object
identity and confirms metadata sequencing; it does not delete storage bytes.
Only disposable fixture grace time is accelerated. Evidence:
`.local/verification/r06-dataset-removal-utc-{red,green,repository}.log`.

## Scope limits

Artifact retention initially returned local-offset clocks. Its correction passes
the ten-case rollback/recovery gate under `TZ=UTC`; an overlay omitting conversion
fails on the returned response clock. The fault function serializes its complete
snapshot in UTC independently of the non-UTC operation connection. Evidence:
`.local/verification/r06-artifact-retention-{rollback-utc-green,utc-control,regressions,repository}.log`.

The existing UTC conversions on job/list/sweep/attempt/worker/event envelopes and
signed-link expiry have also been inspected. This slice does not claim a deployed
HTTP/mTLS run for every timestamp field or rewrite historical JSON. Wider contract
and write-boundary reconciliation still keep R06 open.
