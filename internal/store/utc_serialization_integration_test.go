//go:build integration

package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

func nonUTCFixturePool(t *testing.T, pool *pgxpool.Pool) *pgxpool.Pool {
	t.Helper()
	config := pool.Config()
	previous := config.AfterConnect
	// Exercise both Go decoding and PostgreSQL JSON timestamp encoding without
	// changing process-global time.Local or the other fixture pool's connections.
	config.ConnConfig.RuntimeParams["timezone"] = "America/New_York"
	config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if previous != nil {
			if err := previous(ctx, conn); err != nil {
				return err
			}
		}
		conn.TypeMap().RegisterType(&pgtype.Type{Name: "timestamptz", OID: pgtype.TimestamptzOID, Codec: &pgtype.TimestamptzCodec{ScanLocation: time.FixedZone("fixture", -4*60*60)}})
		return nil
	}
	local, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(local.Close)
	var decoded time.Time
	var encoded string
	if err := local.QueryRow(context.Background(), "SELECT clock_timestamp(),to_jsonb(clock_timestamp())#>>'{}'").Scan(&decoded, &encoded); err != nil {
		t.Fatal(err)
	}
	if _, offset := decoded.Zone(); offset != -4*60*60 {
		t.Fatal("fixture did not use non-UTC timestamp decoder", decoded)
	}
	parsed, err := time.Parse(time.RFC3339Nano, encoded)
	if err != nil {
		t.Fatal(err)
	}
	if _, offset := parsed.Zone(); offset == 0 {
		t.Fatal("fixture did not use non-UTC PostgreSQL JSON timestamps", encoded)
	}
	return local
}

func assertUTCInstant(t *testing.T, field string, got, want time.Time) {
	t.Helper()
	if got.IsZero() {
		t.Errorf("%s is absent", field)
		return
	}
	if _, offset := got.Zone(); offset != 0 {
		t.Errorf("%s is not UTC: %s", field, got.Format(time.RFC3339Nano))
	}
	if !got.Truncate(time.Microsecond).Equal(want.Truncate(time.Microsecond)) {
		t.Errorf("%s changed instant: %s, want %s", field, got, want)
	}
}

func TestPhaseEventJSONUsesUTC(t *testing.T) {
	pool, id, _, work := leaseFixture(t)
	local := nonUTCFixturePool(t, pool)
	ctx := context.Background()
	code := int32(0)
	for _, report := range []PhaseReport{
		{Authority: work.Authority, EventID: uuid.NewString(), Phase: "STARTING"},
		{Authority: work.Authority, EventID: uuid.NewString(), Phase: "RUNNING", ContainerID: strings.Repeat("a", 64)},
		{Authority: work.Authority, EventID: uuid.NewString(), Phase: "FINALIZING", ContainerID: strings.Repeat("a", 64), ExitCode: &code},
	} {
		t.Run(report.Phase, func(t *testing.T) {
			result, err := ReportPhase(ctx, local, id, report)
			if err != nil || result.Decision != "ACCEPTED" || result.State != report.Phase {
				t.Fatal(result, err)
			}
			var body []byte
			var deadline time.Time
			if err := pool.QueryRow(ctx, `SELECT e.payload,a.phase_deadline FROM job_events e JOIN attempts a ON a.id=e.attempt_id WHERE a.id=$1 AND e.type='PHASE_CHANGED' ORDER BY e.sequence DESC LIMIT 1`, work.Authority.AttemptID).Scan(&body, &deadline); err != nil {
				t.Fatal(err)
			}
			var payload struct {
				PhaseDeadline time.Time `json:"phaseDeadline"`
			}
			if err := json.Unmarshal(body, &payload); err != nil {
				t.Fatal(err)
			}
			assertUTCInstant(t, "phaseDeadline", payload.PhaseDeadline, deadline)
		})
	}
}

func TestCompletionJSONUsesUTCWithHistoricalAttempts(t *testing.T) {
	pool, id, registration := readyAcquisitionWorker(t)
	local := nonUTCFixturePool(t, pool)
	ctx := context.Background()
	job := queueAcquisitionJob(t, pool, func(job *spec.Job) {
		job.Spec.Outputs = nil
		job.Spec.Retry.MaxAttempts = 2
		job.Spec.Retry.On = []string{"TRANSFER_FAILED"}
	})
	var previous string
	for number := 1; number <= 2; number++ {
		work := acquireSchedulerJob(t, local, id, registration.SessionID, job.ID)
		finalizeUploadFixture(t, local, id, work.Authority)
		request := completionRequest()
		request.Authority, request.Outputs = work.Authority, nil
		if number == 1 {
			request.Reason = "TRANSFER_FAILED"
		}
		signCompletion(t, &request)
		result, err := CompleteAttempt(ctx, local, id, request)
		if err != nil || result.Decision != "ACCEPTED" {
			t.Fatal(result, err)
		}
		var body, event []byte
		var eligible time.Time
		if err := pool.QueryRow(ctx, `SELECT c.manifest_json,e.payload,j.next_eligible_at FROM attempt_completions c JOIN jobs j ON j.id=c.job_id JOIN job_events e ON e.attempt_id=c.attempt_id AND e.type='ATTEMPT_COMPLETED' WHERE c.attempt_id=$1`, work.Authority.AttemptID).Scan(&body, &event, &eligible); err != nil {
			t.Fatal(err)
		}
		var payload struct {
			NextEligibleAt time.Time `json:"nextEligibleAt"`
		}
		if err := json.Unmarshal(event, &payload); err != nil {
			t.Fatal(err)
		}
		assertUTCInstant(t, "completion.nextEligibleAt", payload.NextEligibleAt, eligible)
		var manifest resultManifest
		if err := json.Unmarshal(body, &manifest); err != nil {
			t.Fatal(err)
		}
		if len(manifest.Attempts) != number {
			t.Fatal("manifest lost attempt history", manifest.Attempts)
		}
		for _, attempt := range manifest.Attempts {
			var created time.Time
			var finished *time.Time
			if err := pool.QueryRow(ctx, "SELECT created_at,finished_at FROM attempts WHERE id=$1", attempt.AttemptID).Scan(&created, &finished); err != nil {
				t.Fatal(err)
			}
			if attempt.FinishedAt == nil || finished == nil {
				t.Fatal("completed attempt lacks finish time", attempt)
			}
			assertUTCInstant(t, "manifest.attempt.createdAt", attempt.CreatedAt, created)
			assertUTCInstant(t, "manifest.attempt.finishedAt", *attempt.FinishedAt, *finished)
			if attempt.AttemptID == work.Authority.AttemptID {
				assertUTCInstant(t, "manifest.completedAt", manifest.CompletedAt, *finished)
			}
		}
		if number == 1 {
			if result.State != "FAILED" || len(result.Manifest) != 0 {
				t.Fatal("failed result became canonical", result)
			}
			previous = string(body)
			// Only fixture backoff is accelerated; retry generation still uses acquisition.
			if _, err := pool.Exec(ctx, "UPDATE jobs SET next_eligible_at=clock_timestamp()-interval '1 second' WHERE id=$1", job.ID); err != nil {
				t.Fatal(err)
			}
		} else {
			if result.State != "SUCCEEDED" {
				t.Fatal(result)
			}
			var replayBody []byte
			if err := pool.QueryRow(ctx, "SELECT manifest_json FROM attempt_completions WHERE job_id=$1 AND state='FAILED'", job.ID).Scan(&replayBody); err != nil || string(replayBody) != previous {
				t.Fatal("historical manifest changed", err)
			}
			before := rollbackRows(t, pool)
			replay, err := CompleteAttempt(ctx, local, id, request)
			// JSONB canonicalizes object ordering; compare the saved replay bytes directly.
			if err != nil || string(replay.Manifest) != string(body) || rollbackRows(t, pool) != before {
				t.Fatal("completion replay rewrote result", err)
			}
		}
	}
}

func TestLeaseHistoryJSONUsesUTC(t *testing.T) {
	pool, id, registration, work := leaseFixture(t)
	local := nonUTCFixturePool(t, pool)
	ctx := context.Background()
	clock := func() time.Time {
		var now time.Time
		if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
			t.Fatal(err)
		}
		return now
	}
	checkClock := func(field string, got, started, finished time.Time) {
		if _, offset := got.Zone(); offset != 0 {
			t.Errorf("%s is not UTC: %s", field, got.Format(time.RFC3339Nano))
		}
		if got.Before(started) || got.After(finished) {
			t.Errorf("%s is outside database request clock bounds: %s, [%s,%s]", field, got, started, finished)
		}
	}
	request := LeaseRenewal{SessionID: registration.SessionID, RequestID: uuid.NewString(), Attempts: []AttemptAuthority{work.Authority}}
	started := clock()
	grants, err := RenewLeases(ctx, local, id, request)
	finished := clock()
	if err != nil || len(grants) != 1 || grants[0].Decision != "ACCEPTED" {
		t.Fatal(grants, err)
	}
	var body []byte
	var lease, phase time.Time
	if err := pool.QueryRow(ctx, `SELECT r.results,a.lease_expires_at,a.phase_deadline FROM worker_lease_requests r JOIN attempts a ON a.id=$1 WHERE r.request_id=$2`, work.Authority.AttemptID, request.RequestID).Scan(&body, &lease, &phase); err != nil {
		t.Fatal(err)
	}
	var saved []LeaseGrant
	if err := json.Unmarshal(body, &saved); err != nil || len(saved) != 1 {
		t.Fatal(string(body), err)
	}
	for _, sample := range []LeaseGrant{grants[0], saved[0]} {
		checkClock("lease.serverTime", sample.ServerTime, started, finished)
		assertUTCInstant(t, "lease.expiresAt", sample.LeaseExpiresAt, lease)
		assertUTCInstant(t, "lease.phaseDeadline", sample.PhaseDeadline, phase)
	}
	if !saved[0].ServerTime.Equal(grants[0].ServerTime) || lease.Sub(grants[0].ServerTime) != InitialLease {
		t.Fatal("renewal changed its persisted clock or grant duration", saved, grants)
	}
	before := rollbackRows(t, pool)
	started = clock()
	replay, err := RenewLeases(ctx, local, id, request)
	finished = clock()
	if err != nil || len(replay) != 1 || replay[0].Decision != "ACCEPTED" || rollbackRows(t, pool) != before {
		t.Fatal("lease replay changed history", replay, err)
	}
	assertUTCInstant(t, "replay.lease.expiresAt", replay[0].LeaseExpiresAt, lease)
	assertUTCInstant(t, "replay.lease.phaseDeadline", replay[0].PhaseDeadline, phase)
	checkClock("replay.lease.serverTime", replay[0].ServerTime, started, finished)
}

func TestLogCatalogJSONUsesUTC(t *testing.T) {
	pool, id, request := verifiedLogFixture(t)
	local := nonUTCFixturePool(t, pool)
	ctx := context.Background()
	if result, err := RegisterLogSegment(ctx, local, id, request); err != nil || result.Decision != "ACCEPTED" {
		t.Fatal(result, err)
	}
	var project string
	var registered time.Time
	if err := pool.QueryRow(ctx, `SELECT j.project_id::text,s.created_at FROM log_segments s JOIN attempts a ON a.id=s.attempt_id JOIN jobs j ON j.id=a.job_id WHERE s.artifact_id=$1`, request.ArtifactID).Scan(&project, &registered); err != nil {
		t.Fatal(err)
	}
	before := rollbackRows(t, pool)
	page, err := ListLogSegments(ctx, local, project, request.Authority.AttemptID, "STDOUT", 0, 10)
	if err != nil || len(page.Segments) != 1 || rollbackRows(t, pool) != before {
		t.Fatal(page, err)
	}
	assertUTCInstant(t, "log.registeredAt", page.Segments[0].RegisteredAt, registered)
}

func TestQueueHistoryJSONUsesUTC(t *testing.T) {
	pool, id, registration := readyAcquisitionWorker(t)
	local := nonUTCFixturePool(t, pool)
	ctx := context.Background()
	job := queueAcquisitionJob(t, pool, nil)
	request := AcquisitionRequest{SessionID: registration.SessionID, RequestID: uuid.NewString()}
	if err := saveQueueBlocker(ctx, local, job.ID, id.WorkerID, request, "PLACEMENT_MISMATCH"); err != nil {
		t.Fatal(err)
	}
	var observed time.Time
	if err := pool.QueryRow(ctx, "SELECT observed_at FROM job_queue_blockers WHERE job_id=$1", job.ID).Scan(&observed); err != nil {
		t.Fatal(err)
	}
	before := rollbackRows(t, pool)
	history, err := GetQueueBlockers(ctx, local, job.ProjectID, job.ID)
	if err != nil || len(history) != 1 {
		t.Fatal(history, err)
	}
	record, err := GetJob(ctx, local, job.ProjectID, job.ID)
	if err != nil || record.QueueDiagnostics == nil || len(record.QueueDiagnostics.Observations) != 1 || rollbackRows(t, pool) != before {
		t.Fatal(record, err)
	}
	assertUTCInstant(t, "history.observedAt", history[0].ObservedAt, observed)
	assertUTCInstant(t, "job.observedAt", record.QueueDiagnostics.Observations[0].ObservedAt, observed)
}

func TestDatasetRemovalJSONUsesUTCBeforeAndAfterCleanup(t *testing.T) {
	pool, principal, dataset, _, _ := datasetRemovalFixture(t)
	local := nonUTCFixturePool(t, pool)
	ctx := context.Background()
	pending, err := RequestDatasetRemoval(ctx, local, principal, dataset.ID)
	if err != nil || pending.Replayed || pending.DeletedAt != nil {
		t.Fatal(pending, err)
	}
	var removed time.Time
	if err := pool.QueryRow(ctx, "SELECT removed_at FROM dataset_tombstones WHERE dataset_id=$1", dataset.ID).Scan(&removed); err != nil {
		t.Fatal(err)
	}
	assertUTCInstant(t, "pending.removedAt", pending.RemovedAt, removed)
	before := rollbackRows(t, pool)
	replay, err := RequestDatasetRemoval(ctx, local, principal, dataset.ID)
	if err != nil || !replay.Replayed || replay.DeletedAt != nil || rollbackRows(t, pool) != before {
		t.Fatal("pending replay changed metadata", replay, err)
	}
	assertUTCInstant(t, "pending.replay.removedAt", replay.RemovedAt, removed)
	ageDatasetRemovalFixture(t, pool)
	calls := 0
	// The callback proves exact-version metadata sequencing, not storage-byte deletion.
	deleted, err := DeleteRemovedDatasets(ctx, local, deletionFunc(func(_ context.Context, key, version string) error {
		calls++
		if key != dataset.Object.Key || version != dataset.Object.Version {
			t.Fatal("cleanup changed immutable object identity", key, version)
		}
		return nil
	}), "", 1)
	if err != nil || deleted.Deleted != 1 || calls != 1 {
		t.Fatal(deleted, calls, err)
	}
	var finished time.Time
	if err := pool.QueryRow(ctx, "SELECT removed_at,deleted_at FROM dataset_tombstones WHERE dataset_id=$1", dataset.ID).Scan(&removed, &finished); err != nil {
		t.Fatal(err)
	}
	before = rollbackRows(t, pool)
	var previous []byte
	for range 2 {
		replay, err := RequestDatasetRemoval(ctx, local, principal, dataset.ID)
		if err != nil || !replay.Replayed || replay.DeletedAt == nil || rollbackRows(t, pool) != before {
			t.Fatal("deleted replay changed metadata", replay, err)
		}
		assertUTCInstant(t, "deleted.replay.removedAt", replay.RemovedAt, removed)
		assertUTCInstant(t, "deleted.replay.deletedAt", *replay.DeletedAt, finished)
		body, err := json.Marshal(replay)
		if err != nil {
			t.Fatal(err)
		}
		if previous != nil && string(previous) != string(body) {
			t.Fatal("deleted replay changed response")
		}
		previous = body
	}
}
