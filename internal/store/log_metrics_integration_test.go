//go:build integration

package store

import (
	"context"
	"errors"
	"math"
	"testing"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func assertLogSnapshot(t *testing.T, pool *pgxpool.Pool, stdout, stderr float64, complete, incomplete, unreported int64) {
	t.Helper()
	s, err := ReadPlatformSnapshot(context.Background(), pool)
	if err != nil {
		t.Fatal(err)
	}
	if s.Logs.GapRecords["stdout"] != stdout || s.Logs.GapRecords["stderr"] != stderr ||
		s.Logs.Finished["complete"] != complete || s.Logs.Finished["incomplete"] != incomplete || s.Logs.Finished["unreported"] != unreported {
		t.Fatal("incorrect retained log evidence", s.Logs)
	}
}

func TestLogSnapshotReplacesSegmentsWithFinalSummaryAndExpiresAtSeal(t *testing.T) {
	pool, worker, completion := completedOutputFixture(t)
	ctx := context.Background()
	assertLogSnapshot(t, pool, 0, 0, 0, 0, 0)
	for _, segment := range []struct {
		stream                         string
		first, last, gapFirst, gapLast uint64
	}{
		{"STDOUT", 1, 4, 2, 3}, {"STDOUT", 5, 9, 6, 7}, {"STDERR", 1, 6, 1, 2},
	} {
		name := "stdout"
		if segment.stream == "STDERR" {
			name = "stderr"
		}
		r := LogSegmentRequest{Authority: completion.Authority, RequestID: uuid.NewString(),
			ArtifactID: verifiedCatalogArtifact(t, pool, worker, completion.Authority, "LOG", name),
			Stream:     segment.stream, FirstSequence: segment.first, LastSequence: segment.last,
			Gaps: []LogSequenceGap{{FirstSequence: segment.gapFirst, LastSequence: segment.gapLast}}}
		for range 2 {
			if result, err := RegisterLogSegment(ctx, pool, worker, r); err != nil || result.Decision != "ACCEPTED" {
				t.Fatal(result, err)
			}
		}
	}
	assertLogSnapshot(t, pool, 4, 2, 0, 0, 0)
	completion.LogsComplete = false
	signCompletion(t, &completion)
	if _, err := CompleteAttempt(ctx, pool, worker, completion); !errors.Is(err, ErrInvalid) {
		t.Fatal("summary hid known gaps", err)
	}
	assertLogSnapshot(t, pool, 4, 2, 0, 0, 0)
	completion.Gaps = []CompletionLogGap{
		{Stream: "stdout", First: 2, Last: 3}, {Stream: "stdout", First: 6, Last: 7},
		{Stream: "stdout", First: 10, Last: 12}, {Stream: "stderr", First: 1, Last: 2}, {Stream: "stderr", First: 7, Last: 7},
	}
	signCompletion(t, &completion)
	for range 2 {
		if result, err := CompleteAttempt(ctx, pool, worker, completion); err != nil || result.State != "SUCCEEDED" {
			t.Fatal(result, err)
		}
		assertLogSnapshot(t, pool, 7, 3, 0, 1, 0)
	}
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs WHERE id=$1", completion.Authority.JobID).Scan(&project); err != nil {
		t.Fatal(err)
	}
	ageMetadataJobs(t, pool, []string{completion.Authority.JobID}, "91 days")
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '91 days'"); err != nil {
		t.Fatal(err)
	}
	if _, err := TombstoneExpiredArtifacts(ctx, pool, project, 100); err != nil {
		t.Fatal(err)
	}
	// Only this isolated catalog fixture acknowledges deletion without storage I/O.
	// Log evidence follows metadata expiry, not object cleanup or project enablement.
	if _, err := pool.Exec(ctx, "UPDATE artifact_tombstones SET deleted_at=clock_timestamp(); UPDATE projects SET enabled=false"); err != nil {
		t.Fatal(err)
	}
	assertLogSnapshot(t, pool, 7, 3, 0, 1, 0)
	if _, err := SealJobMetadataExpiry(ctx, pool, project, completion.Authority.JobID); err != nil {
		t.Fatal(err)
	}
	assertLogSnapshot(t, pool, 0, 0, 0, 0, 0)
	if progress, err := CompactJobMetadata(ctx, pool, project, completion.Authority.JobID); err != nil || !progress.ScopeDone {
		t.Fatal(progress, err)
	}
	assertLogSnapshot(t, pool, 0, 0, 0, 0, 0)
}

func TestLogSnapshotKeepsKnownGapsWhenWorkerNeverCompletes(t *testing.T) {
	pool, worker, segment := verifiedLogFixture(t)
	ctx := context.Background()
	segment.Gaps = []LogSequenceGap{{FirstSequence: 2, LastSequence: 2}}
	if _, err := RegisterLogSegment(ctx, pool, worker, segment); err != nil {
		t.Fatal(err)
	}
	assertLogSnapshot(t, pool, 1, 0, 0, 0, 0)
	if _, err := pool.Exec(ctx, "UPDATE attempts SET lease_expires_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	if n, err := ReapExpiredAttempts(ctx, pool, 64); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	queued := queueAcquisitionJob(t, pool, nil)
	if _, err := RequestCancellation(ctx, pool, queued.ProjectID, queued.ID); err != nil {
		t.Fatal(err)
	}
	assertLogSnapshot(t, pool, 1, 0, 0, 0, 1)
}

func TestLogSnapshotFinalCompletenessDoesNotInventMissingRecords(t *testing.T) {
	for _, complete := range []bool{true, false} {
		t.Run(map[bool]string{true: "complete", false: "incomplete"}[complete], func(t *testing.T) {
			pool, worker, r := completedOutputFixture(t)
			r.LogsComplete = complete
			signCompletion(t, &r)
			if _, err := CompleteAttempt(context.Background(), pool, worker, r); err != nil {
				t.Fatal(err)
			}
			if complete {
				assertLogSnapshot(t, pool, 0, 0, 1, 0, 0)
			} else {
				assertLogSnapshot(t, pool, 0, 0, 0, 1, 0)
			}
		})
	}
}

func TestLogSnapshotSumsLargeAllDroppedStreamsWithoutBigintOverflow(t *testing.T) {
	pool, worker, registration := readyAcquisitionWorker(t)
	ctx := context.Background()
	for range 2 {
		queueAcquisitionJob(t, pool, func(j *spec.Job) { j.Spec.Outputs = nil })
		acquired, err := AcquireWork(ctx, pool, worker, AcquisitionRequest{SessionID: registration.SessionID, RequestID: uuid.NewString()}, AcquisitionPolicy{})
		if err != nil || acquired.Assignment == nil {
			t.Fatal(acquired, err)
		}
		a := acquired.Assignment.Authority
		finalizeUploadFixture(t, pool, worker, a)
		r := completionRequest()
		r.Authority, r.Outputs, r.LogsComplete = a, nil, false
		r.Gaps = []CompletionLogGap{{Stream: "stdout", First: 1, Last: math.MaxInt64}, {Stream: "stderr", First: math.MaxInt64, Last: math.MaxInt64}}
		signCompletion(t, &r)
		if _, err := CompleteAttempt(ctx, pool, worker, r); err != nil {
			t.Fatal(err)
		}
	}
	assertLogSnapshot(t, pool, 2*float64(math.MaxInt64), 2, 0, 2, 0)
}

func TestLogSnapshotWholeSweepExpiryUsesCommittedSeal(t *testing.T) {
	pool, _, _, sweep := failedSweepFixture(t)
	ctx := context.Background()
	assertLogSnapshot(t, pool, 0, 0, 3, 0, 0)
	ageMetadataJobs(t, pool, sweep.ChildIDs, "91 days")
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '91 days'"); err != nil {
		t.Fatal(err)
	}
	if _, err := TombstoneExpiredArtifacts(ctx, pool, sweep.ProjectID, 100); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE artifact_tombstones SET deleted_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	// Hold the same trigger-validated seal insertion open to check MVCC visibility.
	// A concurrent scrape must retain every child until the whole scope commits.
	if _, err := tx.Exec(ctx, `INSERT INTO metadata_retention_tombstones(scope_id,project_id,sweep_id) VALUES($1,$2,$1)`, sweep.ID, sweep.ProjectID); err != nil {
		t.Fatal(err)
	}
	assertLogSnapshot(t, pool, 0, 0, 3, 0, 0)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	assertLogSnapshot(t, pool, 0, 0, 0, 0, 0)
	if progress, err := CompactJobMetadata(ctx, pool, sweep.ProjectID, sweep.ChildIDs[0]); err != nil || !progress.JobDone || progress.ScopeDone {
		t.Fatal("expected partial whole-sweep compaction", progress, err)
	}
	assertLogSnapshot(t, pool, 0, 0, 0, 0, 0)
}
