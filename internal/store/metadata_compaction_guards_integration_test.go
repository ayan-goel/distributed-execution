//go:build integration

package store

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func metadataCompactionFixture(t *testing.T, extraEvents int) (*pgxpool.Pool, WorkerIdentity, CompletionRequest, string) {
	t.Helper()
	pool, worker, completion := completedOutputFixture(t)
	ctx := context.Background()
	artifact := verifiedCatalogArtifact(t, pool, worker, completion.Authority, "LOG", "stdout")
	if _, err := RegisterLogSegment(ctx, pool, worker, LogSegmentRequest{Authority: completion.Authority,
		RequestID: uuid.NewString(), ArtifactID: artifact, Stream: "STDOUT", FirstSequence: 1, LastSequence: 3,
		Gaps: []LogSequenceGap{{FirstSequence: 2, LastSequence: 2}}}); err != nil {
		t.Fatal(err)
	}
	completion.LogsComplete = false
	completion.Gaps = []CompletionLogGap{{Stream: "stdout", First: 2, Last: 2}}
	signCompletion(t, &completion)
	if _, err := CompleteAttempt(ctx, pool, worker, completion); err != nil {
		t.Fatal(err)
	}
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs WHERE id=$1", completion.Authority.JobID).Scan(&project); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO job_events(job_id,sequence,type,payload)
		SELECT $1,5000+n,'HISTORY','{"retained":"payload"}' FROM generate_series(1,$2::integer) n`, completion.Authority.JobID, extraEvents); err != nil {
		t.Fatal(err)
	}
	ageMetadataJobs(t, pool, []string{completion.Authority.JobID}, "91 days")
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '91 days' WHERE id=$1", completion.Authority.AttemptID); err != nil {
		t.Fatal(err)
	}
	if _, err := TombstoneExpiredArtifacts(ctx, pool, project, 100); err != nil {
		t.Fatal(err)
	}
	// Catalog fixtures acknowledge deletion without touching external storage.
	// Exact-version physical deletion has separate real-storage verification.
	if _, err := pool.Exec(ctx, "UPDATE artifact_tombstones SET deleted_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	if _, err := SealJobMetadataExpiry(ctx, pool, project, completion.Authority.JobID); err != nil {
		t.Fatal(err)
	}
	return pool, worker, completion, project
}

func TestMetadataCompactionPayloadWriterSeesSealAfterLockWait(t *testing.T) {
	pool, _, _ := readyAcquisitionWorker(t)
	ctx := context.Background()
	job := queueAcquisitionJob(t, pool, nil)
	if _, err := RequestCancellation(ctx, pool, job.ProjectID, job.ID); err != nil {
		t.Fatal(err)
	}
	ageMetadataJobs(t, pool, []string{job.ID}, "91 days")
	stale, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(stale)
	if _, err := stale.Exec(ctx, "SELECT id FROM jobs WHERE id=$1", job.ID); err != nil {
		t.Fatal(err)
	}
	sealing, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(sealing)
	if _, err := sealing.Exec(ctx, "INSERT INTO metadata_retention_tombstones(scope_id,project_id,job_id) VALUES($1,$2,$1)", job.ID, job.ProjectID); err != nil {
		t.Fatal(err)
	}
	runner, wait := datasetRemovalRunner(t, ctx, pool)
	done := make(chan error, 1)
	const lateEvent = "INSERT INTO job_events(job_id,sequence,type) VALUES($1,999,'LATE')"
	go func() { _, err := runner.Exec(ctx, lateEvent, job.ID); done <- err }()
	wait()
	if err := sealing.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var pgErr *pgconn.PgError
	if err := <-done; !errors.As(err, &pgErr) || pgErr.ConstraintName != "metadata_payload_live" {
		t.Fatal("waiting writer missed committed expiry", err)
	}
	if _, err := stale.Exec(ctx, lateEvent, job.ID); !errors.As(err, &pgErr) || pgErr.Code != "25001" {
		t.Fatal("stale snapshot bypassed payload fencing", err)
	}
}

func TestMetadataCompactionRequiresSealsAndCompleteReceipts(t *testing.T) {
	pool, worker, completion := completedOutputFixture(t)
	ctx := context.Background()
	artifact := verifiedCatalogArtifact(t, pool, worker, completion.Authority, "LOG", "stdout")
	segment := LogSegmentRequest{Authority: completion.Authority, RequestID: uuid.NewString(), ArtifactID: artifact,
		Stream: "STDOUT", FirstSequence: 1, LastSequence: 3}
	if _, err := RegisterLogSegment(ctx, pool, worker, segment); err != nil {
		t.Fatal(err)
	}
	if _, err := CompleteAttempt(ctx, pool, worker, completion); err != nil {
		t.Fatal(err)
	}
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs WHERE id=$1", completion.Authority.JobID).Scan(&project); err != nil {
		t.Fatal(err)
	}
	if _, err := CompactJobMetadata(ctx, pool, project, completion.Authority.JobID); !errors.Is(err, ErrConflict) {
		t.Fatal("compactor bypassed seal eligibility", err)
	}
	for _, sql := range []string{
		"UPDATE jobs SET spec='{}' WHERE id=$1",
		"UPDATE attempt_completions SET manifest_json=convert_to('{}','UTF8') WHERE job_id=$1",
		"UPDATE log_segments SET first_sequence=NULL,last_sequence=NULL,gaps='[]' WHERE attempt_id=(SELECT id FROM attempts WHERE job_id=$1)",
		"INSERT INTO log_segments SELECT gen_random_uuid(),attempt_id,worker_id,session_id,gen_random_uuid(),request_hash,artifact_id,upload_id,stream,logical_name,kind,NULL,NULL,gaps,created_at FROM log_segments WHERE attempt_id=(SELECT id FROM attempts WHERE job_id=$1)",
	} {
		if _, err := pool.Exec(ctx, sql, completion.Authority.JobID); err == nil {
			t.Fatal("unexpired metadata lost its payload invariant", sql)
		}
	}
	ageMetadataJobs(t, pool, []string{completion.Authority.JobID}, "91 days")
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '91 days'"); err != nil {
		t.Fatal(err)
	}
	if _, err := TombstoneExpiredArtifacts(ctx, pool, project, 100); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE artifact_tombstones SET deleted_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	if _, err := SealJobMetadataExpiry(ctx, pool, project, completion.Authority.JobID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE attempt_completions SET manifest_json=convert_to('{}','UTF8') WHERE job_id=$1", completion.Authority.JobID); err == nil {
		t.Fatal("direct clearing committed mismatched canonical manifest copies")
	}
	for _, sql := range []string{
		"INSERT INTO metadata_compacted_jobs(job_id,scope_kind,scope_id) VALUES($1,'JOB',$1)",
		"INSERT INTO metadata_compactions(scope_kind,scope_id) VALUES('JOB',$1)",
	} {
		if _, err := pool.Exec(ctx, sql, completion.Authority.JobID); err == nil {
			t.Fatal("partial payloads received a completion receipt", sql)
		}
	}
}

func TestMetadataCompactionRejectsLatePayloadWrites(t *testing.T) {
	pool, _, completion, _ := metadataCompactionFixture(t, 0)
	ctx := context.Background()
	for name, sql := range map[string]string{
		"event":        `INSERT INTO job_events(job_id,sequence,type,payload) VALUES($1,999,'LATE','{"secret":"restored"}')`,
		"event update": `UPDATE job_events SET payload='{"secret":"restored"}' WHERE job_id=$1`,
		"completion":   `INSERT INTO attempt_completions SELECT * FROM attempt_completions WHERE job_id=$1`,
		"log":          `INSERT INTO log_segments SELECT s.* FROM log_segments s JOIN attempts a ON a.id=s.attempt_id WHERE a.job_id=$1`,
		"diagnostic": `INSERT INTO job_queue_blockers(job_id,slot,worker_id,session_id,request_id,attempt_counter,reason,observed_at)
			SELECT $1,0,worker_id,session_id,gen_random_uuid(),generation,'NO_RESOURCE_FIT',clock_timestamp() FROM attempts WHERE job_id=$1`,
	} {
		_, err := pool.Exec(ctx, sql, completion.Authority.JobID)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23514" || pgErr.ConstraintName != "metadata_payload_live" {
			t.Fatal("sealed payload write was not fenced", name, err)
		}
	}
}
