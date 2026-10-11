//go:build integration

package store

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMetadataExpiredJobReadsAndSubmissionReplaysRemainScoped(t *testing.T) {
	pool, worker, completion := completedOutputFixture(t)
	ctx := context.Background()
	if _, err := CompleteAttempt(ctx, pool, worker, completion); err != nil {
		t.Fatal(err)
	}
	jobID, attemptID := completion.Authority.JobID, completion.Authority.AttemptID
	var project, projectName, key, hash string
	err := pool.QueryRow(ctx, `SELECT p.id::text,p.name,k.key,k.request_hash FROM idempotency_keys k
		JOIN projects p ON p.id=k.project_id WHERE endpoint='/v1/jobs' AND response_reference=$1`, jobID).Scan(&project, &projectName, &key, &hash)
	if err != nil {
		t.Fatal(err)
	}
	ageMetadataJobs(t, pool, []string{jobID}, "91 days")
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '91 days' WHERE id=$1", attemptID); err != nil {
		t.Fatal(err)
	}
	if _, err := TombstoneExpiredArtifacts(ctx, pool, project, 100); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE artifact_tombstones SET deleted_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	if _, err := SealJobMetadataExpiry(ctx, pool, project, jobID); err != nil {
		t.Fatal(err)
	}
	for _, owner := range []string{project, uuid.NewString()} {
		want := ErrMetadataExpired
		if owner != project {
			want = ErrNotFound
		}
		for name, read := range map[string]func() error{
			"job":      func() error { _, err := GetJob(ctx, pool, owner, jobID); return err },
			"attempts": func() error { _, err := ListAttempts(ctx, pool, owner, jobID); return err },
			"events":   func() error { _, err := ListJobEvents(ctx, pool, owner, jobID, 0, 100); return err },
			"logs":     func() error { _, err := ListLogSegments(ctx, pool, owner, attemptID, "STDOUT", 0, 100); return err },
			"cancel":   func() error { _, err := RequestCancellation(ctx, pool, owner, jobID); return err },
		} {
			if err := read(); !errors.Is(err, want) {
				t.Fatal("expired read escaped scope/contract", name, owner, err, want)
			}
		}
	}
	if _, err := LookupSubmission(ctx, pool, projectName, key, hash); !errors.Is(err, ErrMetadataExpired) {
		t.Fatal("matching expired key did not return gone", err)
	}
	if _, err := LookupSubmission(ctx, pool, projectName, key, strings.Repeat("0", 64)); !errors.Is(err, ErrConflict) {
		t.Fatal("expired key lost its original request hash", err)
	}
	if _, err := LookupSubmission(ctx, pool, "missing-project", key, hash); !errors.Is(err, ErrNotFound) {
		t.Fatal("expired key disclosed foreign ownership", err)
	}
	page, err := ListJobs(ctx, pool, project, JobListFilter{}, nil, 100)
	if err != nil || len(page.Jobs) != 0 || page.HasMore {
		t.Fatal("job listing exposed expired payloads", page, err)
	}
}

func TestMetadataExpiredListingResumesPastExpiredCursorAndSkipsExpiredRows(t *testing.T) {
	pool, _, _ := readyAcquisitionWorker(t)
	ctx := context.Background()
	job, hash := admittedExample(t)
	var jobs []JobRecord
	for range 4 {
		created, err := SubmitJob(ctx, pool, uuid.NewString(), hash, job)
		if err != nil {
			t.Fatal(err)
		}
		jobs = append(jobs, created)
	}
	page, err := ListJobs(ctx, pool, jobs[0].ProjectID, JobListFilter{}, nil, 1)
	if err != nil || !page.HasMore || page.Next == nil || len(page.Jobs) != 1 || page.Jobs[0].ID != jobs[3].ID {
		t.Fatal("fixture did not establish a listing cursor", page, err)
	}
	position := page.Next
	for _, created := range jobs[2:] {
		if _, err := RequestCancellation(ctx, pool, created.ProjectID, created.ID); err != nil {
			t.Fatal(err)
		}
	}
	ageMetadataJobs(t, pool, []string{jobs[2].ID, jobs[3].ID}, "91 days")
	for _, created := range jobs[2:] {
		if _, err := SealJobMetadataExpiry(ctx, pool, created.ProjectID, created.ID); err != nil {
			t.Fatal(err)
		}
	}
	page, err = ListJobs(ctx, pool, jobs[0].ProjectID, JobListFilter{}, position, 1)
	if err != nil || !page.HasMore || page.Next == nil || len(page.Jobs) != 1 || page.Jobs[0].ID != jobs[1].ID {
		t.Fatal("expired cursor/neighbor truncated a listing", page, err)
	}
	page, err = ListJobs(ctx, pool, jobs[0].ProjectID, JobListFilter{}, page.Next, 1)
	if err != nil || page.HasMore || len(page.Jobs) != 1 || page.Jobs[0].ID != jobs[0].ID {
		t.Fatal("expiry skipped or repeated retained work", page, err)
	}
}

type metadataLogReadBarrier struct{ before, resume chan struct{} }

func (b *metadataLogReadBarrier) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.HasPrefix(data.SQL, "SELECT s.artifact_id::text") {
		close(b.before)
		select {
		case <-b.resume:
		case <-ctx.Done():
		}
	}
	return ctx
}

func (*metadataLogReadBarrier) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestMetadataExpiredLogReadKeepsPreExpirySnapshotDuringCatalogReclamation(t *testing.T) {
	pool, worker, completion := completedOutputFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	artifact := verifiedCatalogArtifact(t, pool, worker, completion.Authority, "LOG", "stdout")
	segment := LogSegmentRequest{Authority: completion.Authority, RequestID: uuid.NewString(), ArtifactID: artifact, Stream: "STDOUT", FirstSequence: 1, LastSequence: 3}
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
	ageMetadataJobs(t, pool, []string{completion.Authority.JobID}, "91 days")
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '91 days' WHERE id=$1", completion.Authority.AttemptID); err != nil {
		t.Fatal(err)
	}
	if _, err := TombstoneExpiredArtifacts(ctx, pool, project, 100); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE artifact_tombstones SET deleted_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	barrier := &metadataLogReadBarrier{make(chan struct{}), make(chan struct{})}
	config := pool.Config()
	config.ConnConfig.Tracer = barrier
	waiting, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer waiting.Close()
	type outcome struct {
		page LogSegmentPage
		err  error
	}
	done := make(chan outcome, 1)
	go func() {
		page, err := ListLogSegments(ctx, waiting, project, completion.Authority.AttemptID, "STDOUT", 0, 100)
		done <- outcome{page, err}
	}()
	select {
	case <-barrier.before:
	case <-ctx.Done():
		t.Fatal("log read did not reach the range query", ctx.Err())
	}
	if _, err := SealJobMetadataExpiry(ctx, pool, project, completion.Authority.JobID); err != nil {
		t.Fatal(err)
	}
	// Simulate compaction's payload clearing in this disposable fixture.
	// A pinned reader must retain the complete old page; a new reader sees expiry.
	if _, err := pool.Exec(ctx, "UPDATE log_segments SET first_sequence=NULL,last_sequence=NULL,gaps='[]' WHERE attempt_id=$1", completion.Authority.AttemptID); err != nil {
		t.Fatal(err)
	}
	close(barrier.resume)
	result := <-done
	if result.err != nil || len(result.page.Segments) != 1 || result.page.Segments[0].ArtifactID != artifact || result.page.Completion == nil {
		t.Fatal("expiry/reclamation truncated an in-flight log page", result)
	}
	if _, err := ListLogSegments(ctx, pool, project, completion.Authority.AttemptID, "STDOUT", 0, 100); !errors.Is(err, ErrMetadataExpired) {
		t.Fatal("fresh read missed committed expiry", err)
	}
}

func TestMetadataExpiredSweepReadsAndResultReplayKeepKeyIdentity(t *testing.T) {
	pool, _, _, source := failedSweepFixture(t)
	ctx := context.Background()
	retry, err := RetrySweep(ctx, pool, source.ProjectID, source.ID, "metadata-read-retry")
	if err != nil {
		t.Fatal(err)
	}
	for _, child := range retry.Children {
		if _, err := RequestCancellation(ctx, pool, source.ProjectID, child.ID); err != nil {
			t.Fatal(err)
		}
	}
	ageMetadataJobs(t, pool, []string{retry.Children[0].ID, retry.Children[1].ID}, "91 days")
	if _, err := SealJobMetadataExpiry(ctx, pool, source.ProjectID, retry.Children[0].ID); err != nil {
		t.Fatal(err)
	}
	if _, err := GetSweep(ctx, pool, source.ProjectID, retry.ID, -1, 100); !errors.Is(err, ErrMetadataExpired) {
		t.Fatal("expired sweep returned progress/metrics", err)
	}
	if _, err := GetSweep(ctx, pool, uuid.NewString(), retry.ID, -1, 100); !errors.Is(err, ErrNotFound) {
		t.Fatal("expired sweep disclosed foreign ownership", err)
	}
	if _, err := GetJob(ctx, pool, source.ProjectID, retry.Children[0].ID); !errors.Is(err, ErrMetadataExpired) {
		t.Fatal("sweep seal did not expire child reads", err)
	}
	if _, err := RetrySweep(ctx, pool, source.ProjectID, source.ID, "metadata-read-retry"); !errors.Is(err, ErrMetadataExpired) {
		t.Fatal("expired retry result returned old mapping", err)
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM idempotency_keys WHERE endpoint=$1", "/v1/sweeps/"+source.ID+"/retry").Scan(&count); err != nil || count != 1 {
		t.Fatal("expired result replay created or forgot work", count, err)
	}
}
