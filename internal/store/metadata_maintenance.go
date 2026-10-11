package store

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type MetadataMaintenanceJob struct {
	JobID, ProjectID           string
	MaySeal, PendingCompaction bool
}

// ListMetadataMaintenanceJobs scans a bounded identity page, including live and
// finished jobs. Advancing past ineligible rows prevents them from starving work
// later in the UUID order; callers wrap the cursor to discover changed eligibility.
func ListMetadataMaintenanceJobs(ctx context.Context, pool *pgxpool.Pool, after string, limit int) ([]MetadataMaintenanceJob, error) {
	if after != "" && !canonicalUUID(after) || limit < 1 || limit > MaxRetentionBatch {
		return nil, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	var cursor any
	if after != "" {
		cursor = after
	}
	// Materialize before eligibility joins so one page examines at most limit jobs.
	// Disabled projects retain cleanup obligations. Seal insertion independently
	// rechecks the whole scope, current policy, and storage acknowledgements.
	rows, err := pool.Query(ctx, `WITH page AS MATERIALIZED (
		SELECT id,project_id,terminal_at,sweep_id,sweep_index FROM jobs
		WHERE ($1::uuid IS NULL OR id>$1) ORDER BY id LIMIT $2
	) SELECT j.id::text,j.project_id::text,
		coalesce(j.terminal_at<=clock_timestamp()-greatest(p.job_retention_seconds,$3::bigint)*interval '1 second'
			AND (j.sweep_id IS NULL OR j.sweep_index=0) AND mt.scope_id IS NULL,false),
		mt.scope_id IS NOT NULL AND (c.job_id IS NULL OR
			((j.sweep_id IS NULL OR j.sweep_index=0) AND sc.scope_id IS NULL))
	FROM page j JOIN projects p ON p.id=j.project_id
	LEFT JOIN metadata_retention_tombstones mt ON mt.job_id=j.id OR mt.sweep_id=j.sweep_id
	LEFT JOIN metadata_compacted_jobs c ON c.job_id=j.id
	LEFT JOIN metadata_compactions sc ON sc.scope_kind=mt.scope_kind AND sc.scope_id=mt.scope_id
	ORDER BY j.id`, cursor, limit, MetadataRetryHorizonSeconds)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	jobs := make([]MetadataMaintenanceJob, 0, limit)
	for rows.Next() {
		var job MetadataMaintenanceJob
		if err := rows.Scan(&job.JobID, &job.ProjectID, &job.MaySeal, &job.PendingCompaction); err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	return jobs, rows.Err()
}
