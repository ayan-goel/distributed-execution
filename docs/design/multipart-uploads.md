# Multipart output transfers

Specification §13.3 requires multipart outputs above a configurable threshold.
The storage lifecycle is implemented and verified against the local versioned
backend. Part plans, initialization identities, and completion intent/version
are durable. The authenticated worker API coordinates multipart initialization,
individual part grants, completion recovery, and verified publication. Paired
Rust client contracts, durable part evidence, and streamed delivery are implemented.
Collection, multipart publication, exact-version verification, and downloads share
an 8 GiB cap. Single-part uploads retain their 64 MiB cap. A submitted 65 MiB job
on the strict Linux profile now verifies lost-reply recovery and CLI retrieval.
Scheduled abandoned-upload cleanup is verified under R03. A submitted transfer
also recovers after actual agent death mid-part. A fully uploaded old multipart
completion is rejected after independent replacement succeeds. R02 is complete for
the documented native-controller/strict-Linux-worker and versioned-storage profile.

## Storage lifecycle

`internal/objectstore` provides:

| Operation | Contract |
| --- | --- |
| `BeginMultipart` | Check versioning and bounded size/part plan, request SHA-256 part checksums, return backend upload identity |
| `BeginIdentifiedMultipart` | Bind the durable initialization UUID to server-owned object metadata during creation |
| `PresignPart` | Bind one key/upload/part number, exact length, and SHA-256 to a short-lived PUT capability |
| `CompleteMultipart` | Require consecutive ordered parts with ETags/checksums, check versioning, return the exact non-null version from storage |
| `AbortMultipart` | Abort only the supplied key/upload, then inspect at most one remaining part; repeated missing-upload responses establish absence at the time of the check |
| `RecoverMultipartVersion` | Inspect at most 16 listed versions/markers, HEAD exact versions, require one initialization/size match, and return its immutable version |
| `ListMultipartUploadsForKey` | Read one page of at most 16 backend uploads under a fixed key prefix, return only exact-key identities, and preserve backend continuation markers |

Plans obey the existing configured object cap. Parts are 5–64 MiB except the
last, which can be smaller; part counts are capped at 10,000. Calls share the
adapter's concurrency permits and 30-second operation budget. Invalid plans,
part indices, checksums, and completion lists fail before network access.
Abort validates stable identity independently of current admission size limits,
so lowering a limit cannot prevent cleanup of older uploads.

The storage SDK handles errors embedded in HTTP 200 completion replies. Missing
upload state returns `ErrMultipartGone`, not success: the upload may have been
completed or aborted. Other transport/backend errors expose stable categories
without signed URLs or raw diagnostics. The adapter never substitutes the key's
latest version after an uncertain completion.

Identified uploads can recover after a completion reply is lost: enumerate the
generated key's versions, then inspect each exact version's server-bound
initialization metadata. Recovery requires exactly one match of the declared
size. It refuses truncated inventories, duplicate version IDs, null/substituted
versions, and ambiguous matches. No match returns `ErrMultipartGone`, which does
not distinguish an aborted upload from an unfinished or deleted one. The caller
still needs durable completion intent and full-byte `Verify` before publication.
Recovery shares the 30-second/concurrency budget and requires backend permission
for `s3:ListBucketVersions` and exact-version metadata reads. The 16-entry bound
keeps abnormal version histories from consuming unbounded finalization work.

Multipart completion alone does not verify or accept a result. Call `Verify`
against the returned exact version to check declared size and full-object
SHA-256, then pass through the existing fenced artifact/completion transactions.
Multipart ETags and composite part checksums are not full-object SHA-256 evidence.

In-flight part uploads can race abort. The coordinator must stop transfers and
retry cleanup after capabilities expire if needed. A single successful abort is
not a claim that no in-flight write can still finish remotely.

Backend upload discovery supports reconciliation after a lost initialization
reply leaves an upload ID unrecorded. Callers supply a zero
`MultipartInventoryCursor` for the first page and replay the returned `Next`
cursor until both marker fields are empty. A page can contain no exact-key entries
and still have a continuation because the backend prefix also matches neighboring
keys. Do not stop on an empty `Uploads` slice. Calls do not paginate automatically;
the reconciler must bound total work and persist progress or rescan after restart.
Returned identities omit size/part plans and cannot authorize completion or grants.

Discovery preserves service markers and does not assume key or upload-ID order.
AWS returns a key/upload marker pair; pinned SeaweedFS 4.47 returns only an upload
marker and scans backend upload entries. Both are exercised. Invalid scope,
oversized/duplicate entries, repeated continuation positions, and ambiguous
truncated responses fail without returning partial candidates. Discovery uses the
existing 30-second/concurrency and bounded XML budgets, is independent of current
upload size caps, and requires `s3:ListBucketMultipartUploads`. This is storage
inventory, not evidence that work is inactive or permission to abort it. Durable
abort eligibility now comes from terminal-attempt tombstones in migration `0025`;
see [retention controls](../guides/retention.md#durable-multipart-abort-eligibility-r03h).
Durable scan progress, bounded abort retry, and repeated scans now run through
`ReconcileMultipartCleanup`, scheduled by the server when storage and retention are
enabled. Completed versions
are outside this abort-only executor.

Sources: [S3 listing markers](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html),
[pinned SeaweedFS listing implementation](https://github.com/seaweedfs/seaweedfs/blob/4.47/weed/s3api/filer_multipart.go#L1038-L1088).

## Durable declaration and initialization metadata

Migration `0021` adds immutable part sizing to output declarations and a separate
multipart identity row. Internal declarations permit up to 8 GiB, with 5–64 MiB
parts and at most 10,000 parts; the existing 8 GiB aggregate attempt budget still
applies. Single-part payloads retain their original canonical hash and size cap.
This metadata limit does not enable larger public uploads or downloads.

`CreateUpload` persists the plan and a stable initialization UUID.
`BindMultipartUpload` saves one backend upload ID after fresh attempt-authority
checks. Concurrent identical declarations return the same identity; competing
backend IDs have one winner, and a repeat of the winner is idempotent. Binding
and its audit event commit together. Backend IDs are omitted from public events.

The coordinator creates the declaration before storage initialization, performs
storage I/O outside the transaction, and binds afterward. A confirmed losing or
fenced initializer aborts its unused backend upload with a separate bounded
context. A generic binding error can hide a successful database commit, so it
preserves the backend for replay or reconciliation. Ambiguous storage creation
responses are resolved by scheduled discovery and abort/retry/rescan after the
attempt ends and orphan retention expires. A separate scheduled completed-object
cleanup loop deletes unverified versions after the same orphan retention period,
while protecting the verified artifact version; see [retention](../guides/retention.md).
The initialization UUID alone is not proof of a completed storage version.
Only the winning backend identity may receive part grants or completion calls;
unused initializers must be aborted. Recovery rejects multiple completed versions
carrying the same initialization UUID instead of choosing one.

The migration preserves existing single-part replay and attempt deadlines. Its
downgrade refuses to discard any multipart declaration or identity.

## Durable completion and publication gate

Migration `0022` stores one completion intent per multipart upload: a stable
request ID, immutable ordered part numbers/ETags/SHA-256 values, and a set-once
exact completed version. The internal `CompleteMultipartUpload` path commits
this intent before invoking storage outside database transactions. After storage
returns, a second transaction rechecks credentials, session, cancellation, lease,
and phase using fresh database time before saving the version and audit event.
Storage failure or an event rollback leaves the prepared intent available for
retry. Downgrade refuses to discard prepared or stored intents.

A stored replay returns its version without another storage call. Concurrent
prepared requests may both call storage; the callback must tolerate concurrent
completion and use identified exact-version recovery for lost replies or
`NoSuchUpload`. Only one version/event can be recorded. Changed request IDs or
part evidence conflict. Binding the storage version does not verify bytes or
accept a job result.

`FinalizeUpload` and its database guard require multipart artifact verification
to use this stored version. The existing trusted full-byte verifier and fenced
artifact transaction still apply. Another version with matching bytes cannot
substitute for the completed version. These paths now permit multipart OUTPUT
artifacts up to 8 GiB, matching collection, storage, and download bounds.

## Durable part grants

Migration `0023` binds one SHA-256 to each upload/part number before a capability
is signed. `PrepareMultipartPart` checks the active worker/session/attempt and
finalization phase with fresh database time after locks. Repeated requests reuse
the same content identity; a changed hash conflicts. Part numbers must fit the
immutable declaration. A completed upload cannot acquire another part grant.
Completion intent must match every previously declared part hash in both Go and
SQL. The migration backfills part hashes from existing completion intents and
refuses to discard any bound part evidence on downgrade. This is the metadata
prerequisite for bounded part RPCs.

## Authenticated worker API

`CreateUpload` accepts an OUTPUT plan with `part_count` and `part_size_bytes`.
Initialization returns the stable public upload ID, object key, and plan; it
returns no inline part capabilities or backend upload ID. Equal retries return
the winning binding after a fresh authority check.

`GrantUploadPart` accepts the attempt authority, public upload ID, part number,
and lowercase SHA-256. It persists the content identity before signing one
30-second PUT capability with its required headers and expiry. It rechecks
authority after signing, so cancellation or fencing during storage I/O prevents
delivery. Changing the checksum for an already bound part conflicts.

Multipart `FinalizeUpload` takes the expected key, full size and SHA-256 with an
empty version, plus ordered part numbers, ETags, and checksums. It binds the
expected object and part evidence to durable completion intent, completes or
recovers the identified storage version, then verifies every byte before fenced
artifact publication. A replay returns the same artifact and exact version.
Single-part requests retain their existing version-bearing contract.

Rust's control client validates these requests and responses, including plan
consistency, consecutive parts, checksums, capability bounds, and returned exact
versions. The worker selects single-part or multipart delivery using its
configured threshold and the immutable plan already saved for a retry.

## Rust journal

`prepare_output_plan` persists immutable part sizing with the declaration.
`prepare_output_part` saves a part checksum before any grant or PUT, and
`record_output_part` records its ETag once after a successful transfer. Part
evidence is sorted by number, so independent acknowledgements can arrive out of
order. Changed checksums, ETags, plans, or authority conflict. Empty ETags identify
prepared parts whose PUT outcome still needs resolving with the same bytes.

`prepare_multipart_finalization` requires every part's checksum and ETag, then
seals one ordered versionless request for the coordinator's exact-version
completion path. Reopening retains the same request ID and payload. The verified
reply subsequently saves the returned exact version and artifact ID. Preparing
or acknowledging new parts after finalization or attempt completion is sealed
fails; equal historical retries remain readable.

Only stable evidence is journaled; signed capabilities are never persisted.
Existing single-part journal records remain readable with an empty part list.
Delivery skips parts with saved ETags, hashes and streams each remaining range,
then saves its acknowledgement before advancing. A lost PUT reply retries only
the same checksum-bound part number. Once every ETag is durable, finalization
needs no local source. Parts are sequential so cloned file descriptors never
race their shared cursor; four shared permits bound transfer work across outputs.
The finalization supervisor continues to enforce cancellation and authority/phase
deadlines around all hashing, grants, PUTs, and completion work.

Worker configuration defaults to a 16 MiB threshold and 8 MiB parts. Both may
range from 5 to 64 MiB, with part size at most the threshold. Exactly-at-threshold
outputs use single-part transfer. A saved plan takes precedence over new settings.

## Large-output policy and deadlines

Collection and multipart objects allow 8 GiB per file. The aggregate attempt
upload budget remains 8 GiB, including diagnostics; dataset archives and single-part
uploads remain capped at 64 MiB. Migration 0021 already enforces this multipart
shape, so no schema change is needed.

Server verification reads the full exact version with fixed memory. For files above
64 MiB, its budget is 30 seconds plus one second per started 16 MiB (at most 542
seconds); the finalization RPC allows another 30 seconds for completion/metadata.
The Rust client bounds that RPC to ten minutes. Earlier caller, lease, and phase
deadlines still apply, and publication rechecks authority after I/O. Ordinary control
calls and authentication retain five-second deadlines.

Only four large finalizations may run concurrently, using capacity separate from
256 short control calls. Overflow returns retryable `Unavailable`; worker retries
remain bounded by their finalization supervisor. A saturated storage queue cannot
consume every renewal/heartbeat slot. CLI downloads use ten minutes above 64 MiB.
These limits do not promise that every 8 GiB file finishes on slow storage: reserve
sufficient workspace/backend space and choose a realistic job finalization timeout.

## Release evidence boundary

Submitted Linux workloads now cover lost responses, actual interrupted-transfer
recovery, fully uploaded stale-result rejection and exact CLI retrieval. Abandoned
initializers use R03 retention's scheduled durable discovery/abort/retry/rescan
executor, which preserves active uploads and completed versions. R02 is complete
with that combined worker/storage/retention evidence. It does not establish 8 GiB
throughput or packaged Linux-controller deployment; benchmarks and deployment
remain R08/R09, and the broader contract audit remains R06.

## Submitted transfer interrupted by actual agent death

`TestIndependentLinuxMultipartTransferRecoversAfterAgentDeath` submits a 65 MiB
output with the executed attempt ID appended. Both independent Linux VMs advertise
strict scratch quotas; the output uses the default nine-part plan under a 128 MiB
reservation. A private storage front receives 64 KiB of the second PUT body and
holds the remainder. A real S3 `ListParts` must independently show exactly part
one, 8 MiB with an ETag, already stored. The stopped workload's container is observed
before SIGKILL targets only its enrolled agent.

The issued lease stays unchanged. The production reaper marks natural loss and
quarantines old capacity; another VM publishes a generation-2 nine-part result.
The interrupted upload has no completed object, verified output or completion
record. The replacement's full byte count/hash must match its own distinct attempt
ID, with an exact-version CLI download. This reruns the workload under retry policy;
it does not claim to resume uncommitted predecessor bytes after session replacement.

Restarting the old agent reuses its actual journal and quota filesystem. Old
container/workspace removal and released capacity/new READY session are verified.
The canonical manifest remains byte-identical using database snapshots on both
sides; a second full CLI download preserves attempt/artifact/version/hash/length.
Exactly two attempts and one completion remain, with no old verified output.
Abandoned backend parts remain subject to the separately verified R03 grace/abort
policy; this gate does not bypass retention time or fabricate completion evidence.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxMultipartTransferRecoversAfterAgentDeath$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The final actual race gate passed on 2026-10-18 in 37.17 seconds, including natural
lease expiry; accepted size was 68,157,477 bytes. Tagged vet, formatting/diff checks
and repository `make test lint smoke` passed. Evidence:
`.local/verification/multipart-interruption-{verified,verified-vet,repository}.log`.

## Fully uploaded stale multipart result

`TestIndependentLinuxMultipartRejectsDelayedCompletionAfterReplacement` submits the
same 65 MiB attempt-distinct output, then delays the original worker's actual sealed
completion before production acceptance. All nine part declarations, the completed
backend version and verified artifact must already exist. Full-byte verification
checks the original source size/hash. The request reports observed exit zero and
stopped execution; the database remains FINALIZING without a canonical result or
completion record. Missing/fabricated output cannot explain the later rejection.

The original agent is killed and its unchanged lease expires naturally. Another
strict worker executes generation 2, publishes nine parts and supplies a full
exact-version CLI download containing its own distinct attempt ID. The fixture
then sends the original sealed completion three times through the real mTLS
listener using its enrolled leaf and original session/generation. Every reply is
ALREADY_TERMINAL/LOST with no accepted manifest. Database snapshots require the
accepted job, event history and artifact version bindings to remain identical
across those RPCs, with only two attempts and one accepted completion.

Restarting the old worker reuses its journal/quota filesystem and verifies physical
container/workspace cleanup plus released capacity/new READY session. The accepted
manifest and a second full download preserve the replacement's artifact/version/
hash/length. The original exact object still verifies as unaccepted diagnostic data;
stale rejection does not delete it outside retention policy. Reconciliation may
record its own cleanup history, so full history snapshots bracket stale replay,
while accepted manifest/version checks also bracket old-worker return.

```sh
DISPATCH_TEST_VM_RUN='^TestIndependentLinuxMultipartRejectsDelayedCompletionAfterReplacement$' \
  sh scripts/test-independent-workers.sh .local/linux-worker/target/debug/dispatch-worker
```

The actual race gate passed on 2026-10-18 in 37.65 seconds including natural loss;
accepted size was 68,157,477 bytes. Tagged vet, formatting/diff checks and repository
`make test lint smoke` passed. Evidence:
`.local/verification/multipart-stale{,-final-vet,-repository}.log`.

## Observed evidence

The real mTLS worker test initializes a two-part output, uploads both signed
checksum-bound parts, rejects changed checksum replay, and verifies the exact
completed version and stable finalization replay. The file is 64 MiB plus three
bytes. After acceptance, another part capability is refused. A focused regression
preserves the backend on generic binding errors; five Go-to-Rust-to-Go fixtures preserve initialization, part grant, and
completion fields.

The real Rust probe uploads the same two-part output through the authenticated
coordinator and actual storage. It loses the first initialization reply, is killed
while requesting part two, and reopens without requesting part one again. After
finalization commits, it is killed again; with source bytes removed, reopening
recovers the same exact version and artifact. A further reopen works with upload
RPCs unavailable. Counts require one Rust declaration, artifact, and object version.
This fixture seeds a FINALIZING assignment and preserves its test session to
isolate delivery; a full production restart still registers a new incarnation
and fences unfinished predecessor attempts.

The strict Linux daemon gate submits a job through the CLI, executes it under a
128 MiB scratch quota, and publishes 65 MiB plus its attempt ID using the default
16 MiB threshold and nine 8 MiB-or-smaller parts. It loses committed initialization,
part-two capability, finalization, and completion replies. Acknowledged part one
is not requested again; the backend retains one exact object version. The accepted
artifact and CLI download match the executed attempt's full SHA-256 and byte count.
This is an ARM64 VM execution test, not an 8 GiB throughput measurement or a
multipart daemon-restart test. See [the VM gate](../verification/independent-workers.md).

Multipart delivery allows three consecutive transient failures at the current
durable position. More acknowledged part ETags or a sealed finalization request
renew that budget; new grants and prepared checksums do not. Single-part outputs
retain three total delivery rounds. The original finalization deadline and live
lease still bound all output delivery and backoff.

The real storage gate creates two multipart versions of one object, checks each
with full SHA-256, rejects altered part content, and confirms a wrong full hash
fails even for an existing version. It uploads an abandoned part, lowers the
configured object cap, aborts twice, rejects the old part capability, and verifies
that completed versions survive. Each test owns a fresh bucket inside the
disposable backend.

The multipart gate also discards each successful completion response after the
backend commits, reconstructs the client, and recovers its exact version. After
overwrite, recovery still selects the original identified version and full-byte
verification succeeds. Unit cases cover missing, ambiguous, truncated,
wrong-size, null, and substituted-version inventories.

Unit tests cover signed scope/length/checksum, invalid plans, completion order,
versioning loss, null versions, embedded errors, missing uploads, and remaining
or truncated parts after abort. Run:

```sh
sh scripts/test-objectstore.sh .tools/go/bin/go test -race -tags integration \
  ./internal/objectstore -run 'TestRealMultipart|TestRealVersioned' -count=1 -v
```

Sources: [S3 multipart lifecycle](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpuoverview.html),
[completion and embedded errors](https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html),
[abort and in-flight uploads](https://docs.aws.amazon.com/AmazonS3/latest/API/API_AbortMultipartUpload.html),
and [part limits](https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html).
Recovery uses [version listing](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html)
and [exact-version metadata reads](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html).
