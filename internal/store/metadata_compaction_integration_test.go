//go:build integration

package store

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMetadataCompactionReclaimsPayloadsAndPreservesRecovery(t *testing.T) {
	pool, worker, completion, project := metadataCompactionFixture(t, 0)
	ctx := context.Background()
	var originalSpec, originalManifest []byte
	var originalHash string
	if err := pool.QueryRow(ctx, "SELECT spec,accepted_manifest,spec_hash FROM jobs WHERE id=$1", completion.Authority.JobID).Scan(&originalSpec, &originalManifest, &originalHash); err != nil {
		t.Fatal(err)
	}
	phase := PhaseReport{Authority: completion.Authority, Phase: "FINALIZING", ExitCode: completion.ExitCode}
	if err := pool.QueryRow(ctx, `SELECT p.event_id::text,a.container_id FROM attempt_phase_reports p
		JOIN attempts a ON a.id=p.attempt_id WHERE p.attempt_id=$1 AND p.phase='FINALIZING'`, completion.Authority.AttemptID).Scan(&phase.EventID, &phase.ContainerID); err != nil {
		t.Fatal(err)
	}
	upload := uploadRequest()
	upload.Authority = completion.Authority
	if err := pool.QueryRow(ctx, "SELECT request_id::text FROM artifact_uploads WHERE attempt_id=$1 AND kind='OUTPUT'", completion.Authority.AttemptID).Scan(&upload.RequestID); err != nil {
		t.Fatal(err)
	}
	segment := LogSegmentRequest{Authority: completion.Authority, Stream: "STDOUT", FirstSequence: 1, LastSequence: 3,
		Gaps: []LogSequenceGap{{FirstSequence: 2, LastSequence: 2}}}
	if err := pool.QueryRow(ctx, "SELECT request_id::text,artifact_id::text FROM log_segments WHERE attempt_id=$1", completion.Authority.AttemptID).Scan(&segment.RequestID, &segment.ArtifactID); err != nil {
		t.Fatal(err)
	}
	progress, err := CompactJobMetadata(ctx, pool, project, completion.Authority.JobID)
	if err != nil || !progress.JobDone || !progress.ScopeDone || progress.RowsReclaimed == 0 {
		t.Fatal("compaction did not finish the bounded fixture", progress, err)
	}
	var cleared bool
	if err := pool.QueryRow(ctx, `SELECT j.spec='{}' AND j.accepted_manifest='{}' AND j.spec_hash=$2
		AND c.manifest_json=convert_to('{}','UTF8') AND c.payload_digest=$3
		AND s.first_sequence IS NULL AND s.last_sequence IS NULL AND s.gaps='[]'
		AND NOT EXISTS(SELECT 1 FROM job_events WHERE job_id=j.id)
		AND NOT EXISTS(SELECT 1 FROM job_queue_blockers WHERE job_id=j.id)
		AND NOT EXISTS(SELECT 1 FROM job_inputs WHERE job_id=j.id)
		AND (SELECT count(*) FROM artifacts)=2 AND (SELECT count(*) FROM artifact_tombstones)=2
		AND (SELECT count(*) FROM completion_artifacts)=2 AND r.state='released'
		FROM jobs j JOIN attempt_completions c ON c.job_id=j.id JOIN log_segments s ON s.attempt_id=c.attempt_id
		JOIN reservations r ON r.attempt_id=c.attempt_id WHERE j.id=$1`, completion.Authority.JobID, originalHash, completion.PayloadSHA256).Scan(&cleared); err != nil || !cleared {
		t.Fatal("payloads or compact cleanup/replay authority changed incorrectly", cleared, err)
	}
	if result, err := CompleteAttempt(ctx, pool, worker, completion); err != nil || result.Decision != "ALREADY_TERMINAL" || result.State != "SUCCEEDED" || len(result.Manifest) != 0 {
		t.Fatal("compacted completion could not recover its outcome", result, err)
	}
	if result, err := ReportPhase(ctx, pool, worker, phase); err != nil || result.Decision != "ALREADY_TERMINAL" {
		t.Fatal("compacted phase recovery required an execution spec", result, err)
	}
	if result, err := CreateUpload(ctx, pool, worker, upload); err != nil || result.Decision != "ALREADY_TERMINAL" || result.Upload != nil {
		t.Fatal("compacted upload recovery required an execution spec or granted a write", result, err)
	}
	phase.ContainerID = strings.Repeat("b", 64)
	if _, err := ReportPhase(ctx, pool, worker, phase); !errors.Is(err, ErrConflict) {
		t.Fatal("compacted phase replay lost its hash conflict", err)
	}
	upload.SizeBytes++
	if _, err := CreateUpload(ctx, pool, worker, upload); !errors.Is(err, ErrConflict) {
		t.Fatal("compacted upload replay lost its hash conflict", err)
	}
	if result, err := RegisterLogSegment(ctx, pool, worker, segment); err != nil || result.Decision != "ACCEPTED" || result.State != "SUCCEEDED" {
		t.Fatal("compacted log registration lost replay identity", result, err)
	}
	segment.LastSequence++
	if _, err := RegisterLogSegment(ctx, pool, worker, segment); !errors.Is(err, ErrConflict) {
		t.Fatal("compacted log registration lost its hash conflict", err)
	}
	for _, sql := range []string{
		"UPDATE jobs SET spec=$2::jsonb WHERE id=$1",
		"UPDATE jobs SET accepted_manifest=$2::jsonb WHERE id=$1",
		"UPDATE attempt_completions SET manifest_json=$2 WHERE job_id=$1",
	} {
		body := originalManifest
		if sql == "UPDATE jobs SET spec=$2::jsonb WHERE id=$1" {
			body = originalSpec
		}
		if _, err := pool.Exec(ctx, sql, completion.Authority.JobID, body); err == nil {
			t.Fatal("compaction allowed restored payload", sql)
		}
	}
	if replay, err := CompactJobMetadata(ctx, pool, project, completion.Authority.JobID); err != nil || !replay.JobDone || !replay.ScopeDone || replay.RowsReclaimed != 0 {
		t.Fatal("compaction replay duplicated work", replay, err)
	}
	if _, err := CompactJobMetadata(ctx, pool, uuid.NewString(), completion.Authority.JobID); !errors.Is(err, ErrNotFound) {
		t.Fatal("compaction disclosed a foreign job", err)
	}
}

func TestMetadataCompactionBatchesResumeAcrossConnectionsAndConcurrency(t *testing.T) {
	pool, _, completion, project := metadataCompactionFixture(t, 250)
	ctx := context.Background()
	var events int64
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM job_events WHERE job_id=$1", completion.Authority.JobID).Scan(&events); err != nil {
		t.Fatal(err)
	}
	first, err := CompactJobMetadata(ctx, pool, project, completion.Authority.JobID)
	if err != nil || first.JobDone || first.ScopeDone || first.RowsReclaimed != MaxMetadataCompactionRows+2 {
		t.Fatal("first batch was unbounded or falsely complete", first, err)
	}
	resumed, err := pgxpool.NewWithConfig(ctx, pool.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	type outcome struct {
		result MetadataCompactionResult
		err    error
	}
	done := make(chan outcome, 8)
	for range 8 {
		go func() {
			result, err := CompactJobMetadata(ctx, resumed, project, completion.Authority.JobID)
			done <- outcome{result, err}
		}()
	}
	total := first.RowsReclaimed
	finished := false
	for range 8 {
		got := <-done
		if got.err != nil || got.result.RowsReclaimed > MaxMetadataCompactionRows {
			t.Fatal("resumed batch failed or exceeded history budget", got)
		}
		total += got.result.RowsReclaimed
		finished = finished || got.result.ScopeDone
	}
	var receipts, jobs int
	if err := pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM metadata_compactions),(SELECT count(*) FROM metadata_compacted_jobs)").Scan(&receipts, &jobs); err != nil || receipts != 1 || jobs != 1 || !finished || total != events+3 {
		t.Fatal("restart/concurrent replay lost or duplicated compaction", receipts, jobs, finished, total, events, err)
	}
}

func TestMetadataCompactionReceiptFailureRollsBackPayloadBatch(t *testing.T) {
	pool, _, completion, project := metadataCompactionFixture(t, 0)
	ctx := context.Background()
	const snapshot = `SELECT jsonb_build_object('spec',j.spec,'accepted',j.accepted_manifest,'manifest',encode(c.manifest_json,'hex'),
		'first',s.first_sequence,'last',s.last_sequence,'gaps',s.gaps,'events',(SELECT count(*) FROM job_events WHERE job_id=j.id))
		FROM jobs j JOIN attempt_completions c ON c.job_id=j.id JOIN log_segments s ON s.attempt_id=c.attempt_id WHERE j.id=$1`
	var before, after []byte
	if err := pool.QueryRow(ctx, snapshot, completion.Authority.JobID).Scan(&before); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `CREATE FUNCTION fail_compaction_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'fixture receipt failure'; END $$;
		CREATE TRIGGER fail_compaction_receipt BEFORE INSERT ON metadata_compacted_jobs
		FOR EACH ROW EXECUTE FUNCTION fail_compaction_receipt()`); err != nil {
		t.Fatal(err)
	}
	if _, err := CompactJobMetadata(ctx, pool, project, completion.Authority.JobID); err == nil {
		t.Fatal("failed receipt acknowledged reclamation")
	}
	if err := pool.QueryRow(ctx, snapshot, completion.Authority.JobID).Scan(&after); err != nil || string(before) != string(after) {
		t.Fatal("failed batch partially reclaimed payload", string(before), string(after), err)
	}
	if _, err := pool.Exec(ctx, "DROP TRIGGER fail_compaction_receipt ON metadata_compacted_jobs"); err != nil {
		t.Fatal(err)
	}
	if result, err := CompactJobMetadata(ctx, pool, project, completion.Authority.JobID); err != nil || !result.ScopeDone {
		t.Fatal("rolled-back batch could not resume", result, err)
	}
}

func TestMetadataCompactionReleasesInputsWithoutDroppingLiveRetryBindings(t *testing.T) {
	pool, _, _, source := failedSweepFixture(t)
	ctx := context.Background()
	retried, err := RetrySweep(ctx, pool, source.ProjectID, source.ID, "before-compaction")
	if err != nil {
		t.Fatal(err)
	}
	var dataset string
	if err := pool.QueryRow(ctx, "SELECT dataset_id::text FROM job_inputs WHERE job_id=$1", source.ChildIDs[0]).Scan(&dataset); err != nil {
		t.Fatal(err)
	}
	token, _, err := IssueToken(ctx, pool, "research", RoleOperator)
	if err != nil {
		t.Fatal(err)
	}
	principal, err := Authenticate(ctx, pool, token)
	if err != nil {
		t.Fatal(err)
	}
	ageMetadataJobs(t, pool, source.ChildIDs, "91 days")
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '91 days' WHERE job_id=ANY($1::uuid[])", source.ChildIDs); err != nil {
		t.Fatal(err)
	}
	if _, err := TombstoneExpiredArtifacts(ctx, pool, source.ProjectID, 100); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE artifact_tombstones SET deleted_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	if _, err := SealJobMetadataExpiry(ctx, pool, source.ProjectID, source.ChildIDs[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := RequestDatasetRemoval(ctx, pool, principal, dataset); !errors.Is(err, ErrDatasetInUse) {
		t.Fatal("sealing released inputs before compaction", err)
	}
	for index, child := range source.ChildIDs {
		result, err := CompactJobMetadata(ctx, pool, source.ProjectID, child)
		if err != nil || !result.JobDone || result.ScopeDone != (index == len(source.ChildIDs)-1) {
			t.Fatal("whole-sweep compaction lost per-job/scope completion", index, result, err)
		}
	}
	if _, err := RequestDatasetRemoval(ctx, pool, principal, dataset); !errors.Is(err, ErrDatasetInUse) {
		t.Fatal("source compaction released a live descendant's dataset", err)
	}
	if replay, err := RetrySweep(ctx, pool, source.ProjectID, source.ID, "before-compaction"); err != nil || replay.ID != retried.ID {
		t.Fatal("compacted source lost a live admitted retry replay", replay, err)
	}
	if _, err := RetrySweep(ctx, pool, source.ProjectID, source.ID, "after-compaction"); !errors.Is(err, ErrMetadataExpired) {
		t.Fatal("compacted source admitted a fresh retry", err)
	}
	if page, err := GetSweep(ctx, pool, source.ProjectID, retried.ID, -1, 100); err != nil || len(page.Children) != 2 {
		t.Fatal("source compaction changed its independent retry", page, err)
	}
	var childIDs []string
	for _, child := range retried.Children {
		childIDs = append(childIDs, child.ID)
		if _, err := RequestCancellation(ctx, pool, source.ProjectID, child.ID); err != nil {
			t.Fatal(err)
		}
	}
	ageMetadataJobs(t, pool, childIDs, "91 days")
	if _, err := SealJobMetadataExpiry(ctx, pool, source.ProjectID, childIDs[0]); err != nil {
		t.Fatal(err)
	}
	for _, child := range childIDs {
		if result, err := CompactJobMetadata(ctx, pool, source.ProjectID, child); err != nil || !result.JobDone {
			t.Fatal(result, err)
		}
	}
	if removed, err := RequestDatasetRemoval(ctx, pool, principal, dataset); err != nil || removed.DatasetID != dataset {
		t.Fatal("fully compacted references still blocked explicit removal", removed, err)
	}
	var preserved bool
	if err := pool.QueryRow(ctx, `SELECT d.object_version='frozen-version' AND jsonb_array_length(d.manifest->'files')=1
		AND NOT EXISTS(SELECT 1 FROM job_inputs WHERE dataset_id=d.id)
		AND (SELECT count(*) FROM metadata_compactions)=2 FROM datasets d WHERE id=$1`, dataset).Scan(&preserved); err != nil || !preserved {
		t.Fatal("compaction changed registered content or lost scope receipts", preserved, err)
	}
}
