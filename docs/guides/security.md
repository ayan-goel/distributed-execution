# Security boundaries and implemented evidence

This document distinguishes implemented protections from remaining release work.
Dispatch v0.1 runs trusted workloads on dedicated hosts. Container controls do not
establish a hostile multi-tenant sandbox.

## Project tokens (D05b)

Operator provisioning generates 32 cryptographically random bytes and returns a
`dsp_`-prefixed URL-safe bearer token once. PostgreSQL stores only its SHA-256 digest.
This hashing choice relies on 256-bit random input; it is not a password-storage
scheme. Neither raw tokens nor hashes belong in logs, errors, events, or manifests.

Every token belongs to exactly one project. Roles are cumulative:

| Role | Permissions |
| --- | --- |
| read | Inspect that project's jobs, logs, artifacts, events |
| submit | Read plus submit/cancel in that project |
| operator | Submit plus operator actions within the authorized project |

Unknown roles fail closed. Authentication queries PostgreSQL on every request and
rejects revoked tokens and disabled projects without revealing which condition
failed. There is no revocation cache. Tokens do not confer access to another project.

Issuance and revocation write audit events in the same transaction as the token
change. Revocation is idempotent and project-scoped. Database failures return no new
raw token. The provisioning CLI is an operator tool with database access;
there is no unauthenticated token-creation HTTP endpoint.

## Verified so far

Real PostgreSQL tests cover all three role levels, malformed/unknown tokens, hash
storage, cross-project revocation denial, repeated revocation, immediate rejection
after revocation, project disabling, unknown-role denial, and one audit event per
issuance/revocation. Full migration rollback/reapply includes the token tables.

## Worker authorization foundation (D06a)

Worker credentials are separate from project bearer tokens. The store now supports
atomic provisioning of a host, its approved resource ceilings, Linux architecture
and placement labels, explicit project memberships, and a SHA-256 fingerprint of
its public leaf certificate. No private key enters PostgreSQL. The fingerprint is
globally unique even after revocation, so concurrent enrollment cannot attach the
same credential to two hosts. Multiple credentials can belong to one host for
future rotation; adding/rotating them is not exposed yet.

Provisioning requires 1–64 distinct enabled projects and bounded capacities/labels.
It creates a `REGISTERING` worker without a session. Neither a certificate lookup
nor provisioning grants execution authority. The registration handshake must check
claimed resources against these stored ceilings, establish a session, and reconcile
old executions before making capacity eligible. Scheduling filters through
`worker_projects`; workers cannot grant themselves project membership.

`AuthenticateWorker` is an internal lookup for an **already verified mTLS leaf
certificate**, not a public fingerprint-based login. A fingerprint supplied in an
RPC body is not authentication. The mTLS transport boundary below now verifies
this distinction. Session registration/recovery and heartbeat state transitions
are implemented as described in [worker sessions](../design/worker-sessions.md). Provisioning
commands and executable listener wiring are documented in the [operator guide](running.md).

Credential revocation and its audit event commit together. Repeated revocation adds
no extra event; authentication checks the database without caching. Revocation
does not claim to stop a container or release its reservation. Lease expiry/fencing
and physical cleanup must handle that independently.

Real PostgreSQL tests passed for 16 concurrent duplicate enrollments with one host,
identity lookup, unknown/revoked credential rejection, cross-host revocation denial,
project scoping, missing-project rollback, and injected audit failures that roll
back both provisioning and revocation. Unit tests cover platform/label/resource
bounds. All migrations pass fresh apply, rollback, and reapply.

## Worker mTLS transport boundary (D06b)

`internal/workerapi.NewServer` constructs a gRPC server requiring TLS 1.3 and a
client certificate verified against explicit operator-provided client CA roots.
After TLS verifies the chain and client-authentication purpose, the interceptor
looks up the public leaf's SHA-256 fingerprint in PostgreSQL. It does not trust
certificate subjects, request fields, or metadata to identify the installed host.

Every unary worker method binds its worker ID to that identity. Heartbeat inventory
may report old sessions only on the same host; renewal batches must also match the
enclosing session. Registration and heartbeat now enforce durable session state in
their transactions. Attempt mutations also check current job/attempt/session/
generation, phase and lease authority; a valid host credential does not itself
authorize an attempt mutation.

The interceptor rechecks certificate-chain validity dates and database revocation
on every RPC, including an existing connection. Calls have a five-second deadline,
256 global in-flight slots, 4-MiB request/response limits, and 16-KiB header limits.
Connections allow at most 64 simultaneous streams and have a five-second handshake
timeout. This constructor has no plaintext mode.

Tests use a real gRPC/TLS listener and PostgreSQL with a test-only identity-echo
service. They prove valid identity propagation, host impersonation rejection,
unknown certificate rejection, live revocation on the same connection, oversized
message rejection, and TLS refusal of missing, untrusted, and server-only client
certificates. Invalid-certificate fingerprints are deliberately enrolled in the
database so lookup rejection cannot hide a missing TLS check. Unit tests cover
certificate expiry after handshake and nested inventory/renewal identity binding.
This test verifies transport authentication. A separate service integration test
now verifies actual registration, heartbeat readiness, server restart replay, and
approved takeover through the same mTLS boundary. Neither test proves execution.

References: [Go TLS configuration](https://pkg.go.dev/crypto/tls#Config) and
[gRPC TLS peer information](https://pkg.go.dev/google.golang.org/grpc/credentials#TLSInfo).

## HTTP admission limits (R04k)

Each HTTP server instance admits at most 200 requests in a one-second fixed
window and 256 simultaneous requests. The cap runs before database authentication
and includes health checks, invalid credentials and unknown paths. Excess rate
returns HTTP 429 with `Retry-After: 1`; exhausted in-flight capacity returns 503.
Both use retryable, correlated JSON errors without request secrets. Completed
requests release their in-flight permit even on early authentication failure.
The limits are shared across clients on that instance; they are not per-token,
per-project, or coordinated across replicas. A fixed-window boundary can admit
two adjacent bursts, so this is not a rolling-window throughput guarantee.

Race-enabled tests send 512 concurrent requests through the actual handler,
verify exactly 200 reach authentication, verify window reset and instance
isolation, and exercise saturation/recovery of all 256 permits. Frozen test
windows avoid timing-dependent sleeps. These are admission checks, not a
completed-job throughput or deployment load benchmark. Worker gRPC and metrics
listeners have their own bounds described above and in the metrics guides.

## Audit coverage (R04m)

Supported mutations commit their operational evidence with the state change:

| Action | Durable record | Boundary |
| --- | --- | --- |
| Local project creation | `audit_events.PROJECT_CREATED` with project ID | CLI `project create`; one data-modifying SQL statement |
| Token issuance/revocation | `audit_events.TOKEN_CREATED` / `TOKEN_REVOKED` with target token ID | `IssueToken` / `RevokeToken` transactions |
| Job/sweep/retry admission | `job_events.SUBMITTED` per new job, with spec hash and retry parent IDs where applicable | `SubmitJobResolved`, `SubmitSweepResolved`, `RetrySweep` transactions |
| Job cancellation | `job_events.CANCEL_REQUESTED` and `audit_events.JOB_CANCEL_REQUESTED` | `RequestCancellation` transaction |
| Worker provisioning/credential revocation | `worker_audit_events.WORKER_PROVISIONED` / `WORKER_CREDENTIAL_REVOKED` | `ProvisionWorker` / `RevokeWorkerCredential` transactions |
| Approved session takeover | `worker_audit_events.SESSION_TAKEOVER_APPROVED` | `ApproveSessionTakeover` transaction |
| Operator worker drain | Host `WORKER_DRAIN_REQUESTED` and project `WORKER_DRAIN_REQUESTED:workerUUID` audit rows | `RequestWorkerDrain` transaction |
| Operator dataset removal | `audit_events.DATASET_REMOVED:datasetUUID` | `RequestDatasetRemoval` transaction |
| Local retention policy update | `audit_events.RETENTION_POLICY_UPDATED` | `SetRetentionPolicy` transaction |

Project creation uses the inserted ID through `RETURNING` to write its audit row
in the same [PostgreSQL statement](https://www.postgresql.org/docs/17/queries-with.html#QUERIES-WITH-MODIFYING).
An audit failure leaves no project available for token issuance or scheduling.
Duplicate creation preserves the existing error contract without adding an audit.
An output-stream failure after commit preserves both the project and its audit;
it is not reported as a database rollback. The CLI still returns only ID and name.

Audit rows contain controlled action names, IDs and timestamps; submission events
contain hashes/parent IDs rather than command arguments, environment values,
credential contents or capability URLs. Token-change rows identify the token
being changed. Project drain/removal rows identify the invoking operator token;
local DB commands have no API actor token. Job events record the project-owned
entity transition rather than identifying an individual API actor. Job event
history follows [metadata retention](../design/job-metadata-retention.md); the project/token/
worker audit tables are separate from that compaction. Existing projects receive
no fabricated historical creation records.

Real PostgreSQL tests verify project success/duplicates/output failure and
rollback/recovery when audit writes fail. Token fault tests prove failed issuance
returns no secret/ID, failed revocation leaves authentication valid, and committed
revocation takes effect. Existing admission/cancellation/retry, worker provisioning,
takeover, drain, dataset removal and policy tests establish their transaction,
replay and rollback behavior. Current full Docker integration evidence includes
the actual CLI/HTTP/mTLS, scoped-storage and execution paths. The
[HTTP contract](http-api.md), [worker guide](worker-agent.md) and
[runtime boundaries](../design/docker-runtime.md) describe their implemented controls.

## Still required before release

The supported target remains trusted workloads on dedicated Linux hosts. Finish
the dedicated-VM fault matrix (R05), consolidated contract/security review and
dependency vulnerability audit (R06), and deployment/backup/restore verification
(R09). See the [release checklist](../verification/release-checklist.md) for the remaining gates.
Foundation transport tests and Docker Desktop execution do not replace those
deployment-specific checks.
