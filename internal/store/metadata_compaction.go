package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Bound variable history work independently of sweep size. Fixed work is one
// job/spec, its accepted completion, up to 64 input bindings, and one sweep spec.
const MaxMetadataCompactionRows = 100

type MetadataCompactionResult struct {
	JobID, ProjectID, ScopeID, ScopeKind string
	RowsReclaimed                        int64
	JobDone, ScopeDone                   bool
}

// CompactJobMetadata advances one already sealed job, committing bounded progress.
// A sweep stays hidden throughout; its receipt requires all children to finish.
// This is a trusted maintenance action, not an authenticated public endpoint.
func CompactJobMetadata(ctx context.Context, pool *pgxpool.Pool, projectID, jobID string) (MetadataCompactionResult, error) {
	if !canonicalUUID(projectID) || !canonicalUUID(jobID) {
		return MetadataCompactionResult{}, ErrInvalid
	}
	tx, err := beginTransition(ctx, pool)
	if err != nil {
		return MetadataCompactionResult{}, err
	}
	defer rollback(tx)
	result := MetadataCompactionResult{JobID: jobID, ProjectID: projectID, ScopeKind: "JOB"}
	var sweep *string
	var expired bool
	err = tx.QueryRow(ctx, `SELECT coalesce(j.sweep_id,j.id)::text,j.sweep_id::text,`+metadataExpiredJobSQL+`
		FROM jobs j WHERE j.id=$1 AND j.project_id=$2 FOR UPDATE OF j`, jobID, projectID).Scan(&result.ScopeID, &sweep, &expired)
	if errors.Is(err, pgx.ErrNoRows) {
		return MetadataCompactionResult{}, ErrNotFound
	}
	if err != nil {
		return MetadataCompactionResult{}, err
	}
	if !expired {
		return MetadataCompactionResult{}, ErrConflict
	}
	if sweep != nil {
		result.ScopeKind = "SWEEP"
	}
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM metadata_compacted_jobs WHERE job_id=$1)", jobID).Scan(&result.JobDone); err != nil {
		return MetadataCompactionResult{}, err
	}
	if !result.JobDone {
		// Clear the accepted completion and its job copy together. The existing
		// deferred equality constraint still validates the canonical result pointer.
		fixed := []string{
			`UPDATE attempt_completions c SET manifest_json=convert_to('{}','UTF8') FROM jobs j
				WHERE j.id=$1 AND c.attempt_id=j.accepted_attempt_id AND c.manifest_json<>convert_to('{}','UTF8')`,
			`UPDATE jobs SET spec='{}',accepted_manifest=CASE WHEN state='SUCCEEDED' THEN '{}'::jsonb ELSE NULL END
				WHERE id=$1 AND (spec<>'{}' OR accepted_manifest IS NOT NULL AND accepted_manifest<>'{}')`,
		}
		for _, sql := range fixed {
			changed, err := tx.Exec(ctx, sql, jobID)
			if err != nil {
				return MetadataCompactionResult{}, err
			}
			result.RowsReclaimed += changed.RowsAffected()
		}
		remaining := int64(MaxMetadataCompactionRows)
		for _, sql := range metadataCompactionBatches {
			if remaining == 0 {
				break
			}
			changed, err := tx.Exec(ctx, sql, jobID, remaining)
			if err != nil {
				return MetadataCompactionResult{}, err
			}
			result.RowsReclaimed += changed.RowsAffected()
			remaining -= changed.RowsAffected()
		}
		var pending bool
		if err := tx.QueryRow(ctx, metadataCompactionPendingSQL, jobID).Scan(&pending); err != nil {
			return MetadataCompactionResult{}, err
		}
		if !pending {
			// Reference release commits with the verified job receipt. Dataset removal
			// can proceed only once every retained job's own bindings have disappeared.
			changed, err := tx.Exec(ctx, "DELETE FROM job_inputs WHERE job_id=$1", jobID)
			if err != nil {
				return MetadataCompactionResult{}, err
			}
			result.RowsReclaimed += changed.RowsAffected()
			if _, err := tx.Exec(ctx, `INSERT INTO metadata_compacted_jobs(job_id,scope_kind,scope_id)
				VALUES($1,$2,$3)`, jobID, result.ScopeKind, result.ScopeID); err != nil {
				return MetadataCompactionResult{}, err
			}
			result.JobDone = true
		}
	}
	if result.JobDone {
		if err := tx.QueryRow(ctx, `SELECT NOT EXISTS(SELECT 1 FROM jobs j LEFT JOIN metadata_compacted_jobs c ON c.job_id=j.id
			WHERE (j.id=$1 OR j.sweep_id=$2) AND c.job_id IS NULL)`, jobID, sweep).Scan(&result.ScopeDone); err != nil {
			return MetadataCompactionResult{}, err
		}
		if result.ScopeDone {
			if sweep != nil {
				changed, err := tx.Exec(ctx, "UPDATE sweeps SET spec='{}',name='[expired]' WHERE id=$1 AND (spec<>'{}' OR name<>'[expired]')", *sweep)
				if err != nil {
					return MetadataCompactionResult{}, err
				}
				result.RowsReclaimed += changed.RowsAffected()
			}
			if _, err := tx.Exec(ctx, `INSERT INTO metadata_compactions(scope_kind,scope_id) VALUES($1,$2)
				ON CONFLICT DO NOTHING`, result.ScopeKind, result.ScopeID); err != nil {
				return MetadataCompactionResult{}, err
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return MetadataCompactionResult{}, err
	}
	return result, nil
}

var metadataCompactionBatches = []string{
	`WITH batch AS (SELECT sequence FROM job_events WHERE job_id=$1 ORDER BY sequence LIMIT $2)
		DELETE FROM job_events e USING batch b WHERE e.job_id=$1 AND e.sequence=b.sequence`,
	`WITH batch AS (SELECT s.id FROM log_segments s JOIN attempts a ON a.id=s.attempt_id
		WHERE a.job_id=$1 AND s.first_sequence IS NOT NULL ORDER BY s.id LIMIT $2)
		UPDATE log_segments s SET first_sequence=NULL,last_sequence=NULL,gaps='[]' FROM batch b WHERE s.id=b.id`,
	`WITH batch AS (SELECT attempt_id FROM attempt_completions WHERE job_id=$1
		AND manifest_json<>convert_to('{}','UTF8') ORDER BY attempt_id LIMIT $2)
		UPDATE attempt_completions c SET manifest_json=convert_to('{}','UTF8') FROM batch b WHERE c.attempt_id=b.attempt_id`,
	`WITH batch AS (SELECT slot FROM job_queue_blockers WHERE job_id=$1 ORDER BY slot LIMIT $2)
		DELETE FROM job_queue_blockers q USING batch b WHERE q.job_id=$1 AND q.slot=b.slot`,
}

const metadataCompactionPendingSQL = `SELECT
	EXISTS(SELECT 1 FROM job_events WHERE job_id=$1) OR
	EXISTS(SELECT 1 FROM job_queue_blockers WHERE job_id=$1) OR
	EXISTS(SELECT 1 FROM attempt_completions WHERE job_id=$1 AND manifest_json<>convert_to('{}','UTF8')) OR
	EXISTS(SELECT 1 FROM log_segments s JOIN attempts a ON a.id=s.attempt_id WHERE a.job_id=$1 AND s.first_sequence IS NOT NULL)`
