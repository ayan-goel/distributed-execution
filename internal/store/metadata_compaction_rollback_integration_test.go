//go:build integration

package store

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"
)

func assertCanonicalCompactionRows(t *testing.T, before string, actual fencingRollbackRows, job, attempt string, stage int, started, finished time.Time) {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	fencingIDRow(t, expected, "attempt_completions", "attempt_id", attempt)["manifest_json"] = "\\x7b7d"
	if stage >= 1 {
		setFencingFields(fencingIDRow(t, expected, "jobs", "id", job), map[string]any{"spec": map[string]any{}, "accepted_manifest": map[string]any{}})
	}
	if stage >= 2 {
		kept := expected["job_events"][:0]
		for _, row := range expected["job_events"] {
			if row["job_id"] != job {
				kept = append(kept, row)
			}
		}
		expected["job_events"] = kept
	}
	if stage >= 3 {
		for _, row := range expected["log_segments"] {
			if row["attempt_id"] == attempt {
				setFencingFields(row, map[string]any{"first_sequence": nil, "last_sequence": nil, "gaps": []any{}})
			}
		}
	}
	if stage >= 4 {
		row := fencingIDRow(t, actual, "metadata_compacted_jobs", "job_id", job)
		fencingTime(t, row["created_at"], started, finished)
		expected["metadata_compacted_jobs"] = append(expected["metadata_compacted_jobs"], map[string]any{"job_id": job, "scope_kind": "JOB", "scope_id": job, "created_at": row["created_at"]})
	}
	if stage >= 5 {
		row := fencingRow(t, actual, "metadata_compactions", func(row map[string]any) bool { return row["scope_kind"] == "JOB" && row["scope_id"] == job })
		fencingTime(t, row["created_at"], started, finished)
		expected["metadata_compactions"] = append(expected["metadata_compactions"], map[string]any{"scope_kind": "JOB", "scope_id": job, "created_at": row["created_at"]})
	}
	assertUploadRowsEqual(t, expected, actual)
}

func TestMetadataCanonicalCompactionRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	// Discover fixture event identities before installing faults. Every event
	// deletion is faulted even though PostgreSQL AFTER triggers see the full batch.
	probe, _, completion, _ := metadataCompactionFixture(t, 0)
	probeRows := decodeFencingRows(t, []byte(rollbackRows(t, probe)))
	var sequences []int64
	for _, row := range probeRows["job_events"] {
		if row["job_id"] == completion.Authority.JobID {
			sequences = append(sequences, fencingInt(t, row["sequence"]))
		}
	}
	slices.Sort(sequences)
	if len(sequences) == 0 || len(sequences) >= MaxMetadataCompactionRows {
		t.Fatal("canonical fixture does not fit a single bounded batch", len(sequences))
	}
	type fault struct {
		name, table, operation string
		stage                  int
		sequence               int64
	}
	faults := []fault{{name: "canonical-manifest", table: "attempt_completions", operation: "UPDATE", stage: 0}, {name: "job-payload", table: "jobs", operation: "UPDATE", stage: 1}}
	for _, sequence := range sequences {
		faults = append(faults, fault{name: fmt.Sprintf("event-%d", sequence), table: "job_events", operation: "DELETE", stage: 2, sequence: sequence})
	}
	faults = append(faults, fault{name: "log-range", table: "log_segments", operation: "UPDATE", stage: 3}, fault{name: "job-receipt", table: "metadata_compacted_jobs", operation: "INSERT", stage: 4}, fault{name: "scope-receipt", table: "metadata_compactions", operation: "INSERT", stage: 5}, fault{name: "commit", table: "metadata_compactions", operation: "INSERT", stage: 6})
	for _, f := range faults {
		t.Run(f.name, func(t *testing.T) {
			pool, worker, completion, project := metadataCompactionFixture(t, 0)
			ctx := context.Background()
			job, attempt := completion.Authority.JobID, completion.Authority.AttemptID
			prior := queueAcquisitionJob(t, pool, nil)
			if _, err := RequestCancellation(ctx, pool, prior.ProjectID, prior.ID); err != nil {
				t.Fatal(err)
			}
			ageMetadataJobs(t, pool, []string{prior.ID}, "91 days")
			if _, err := SealJobMetadataExpiry(ctx, pool, prior.ProjectID, prior.ID); err != nil {
				t.Fatal(err)
			}
			if result, err := CompactJobMetadata(ctx, pool, prior.ProjectID, prior.ID); err != nil || !result.JobDone || !result.ScopeDone {
				t.Fatal("prior compacted authority fixture", result, err)
			}
			queueAcquisitionJob(t, pool, nil)
			predicate := fmt.Sprintf("NEW.job_id='%s'::uuid", job)
			switch f.table {
			case "jobs":
				predicate = fmt.Sprintf("NEW.id='%s'::uuid", job)
			case "job_events":
				predicate = fmt.Sprintf("OLD.job_id='%s'::uuid AND OLD.sequence=%d", job, f.sequence)
			case "log_segments":
				predicate = fmt.Sprintf("NEW.attempt_id='%s'::uuid", attempt)
			case "metadata_compactions":
				predicate = fmt.Sprintf("NEW.scope_kind='JOB' AND NEW.scope_id='%s'::uuid", job)
			}
			boundary := uploadRollbackBoundary{name: f.name, table: f.table, operation: f.operation, predicate: predicate, deferred: f.stage == 6}
			remove := installUploadRollbackFault(t, pool, boundary)
			before := rollbackRows(t, pool)
			rows := decodeFencingRows(t, []byte(before))
			var actualSequences []int64
			for _, row := range rows["job_events"] {
				if row["job_id"] == job {
					actualSequences = append(actualSequences, fencingInt(t, row["sequence"]))
				}
			}
			slices.Sort(actualSequences)
			if !slices.Equal(sequences, actualSequences) {
				t.Fatal("fixture changed event boundary inventory", sequences, actualSequences)
			}
			started := datasetRollbackClock(t, pool)
			result, err := CompactJobMetadata(ctx, pool, project, job)
			finished := datasetRollbackClock(t, pool)
			if result != (MetadataCompactionResult{}) {
				t.Fatal("failed compaction exposed uncommitted progress", result)
			}
			assertCanonicalCompactionRows(t, before, datasetRollbackPending(t, err, boundary), job, attempt, f.stage, started, finished)
			if rollbackRows(t, pool) != before {
				t.Fatal("failed compaction changed payload, history, receipts or live authority")
			}
			remove()
			started = datasetRollbackClock(t, pool)
			result, err = CompactJobMetadata(ctx, pool, project, job)
			finished = datasetRollbackClock(t, pool)
			want := MetadataCompactionResult{JobID: job, ProjectID: project, ScopeID: job, ScopeKind: "JOB", RowsReclaimed: int64(len(sequences) + 3), JobDone: true, ScopeDone: true}
			if err != nil || result != want {
				t.Fatal("canonical compaction recovery changed exact scope, counts or completion", result, want, err)
			}
			committed := rollbackRows(t, pool)
			assertCanonicalCompactionRows(t, before, decodeFencingRows(t, []byte(committed)), job, attempt, 6, started, finished)
			want.RowsReclaimed = 0
			if replay, err := CompactJobMetadata(ctx, pool, project, job); err != nil || replay != want || rollbackRows(t, pool) != committed {
				t.Fatal("completed compaction repeated writes or changed recovery authority", replay, err)
			}
			if replay, err := CompleteAttempt(ctx, pool, worker, completion); err != nil || replay.Decision != "ALREADY_TERMINAL" || replay.State != "SUCCEEDED" || len(replay.Manifest) != 0 || rollbackRows(t, pool) != committed {
				t.Fatal("compaction lost immutable worker completion recovery", replay, err)
			}
		})
	}
}
