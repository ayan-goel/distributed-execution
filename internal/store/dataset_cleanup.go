package store

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type DatasetCleanupBatch struct {
	After                      string
	Attempted, Deleted, Failed int
}

func DeleteRemovedDatasets(ctx context.Context, pool *pgxpool.Pool, objects ArtifactDeleter, after string, limit int) (DatasetCleanupBatch, error) {
	if objects == nil || after != "" && !canonicalUUID(after) || limit < 1 || limit > MaxRetentionBatch {
		return DatasetCleanupBatch{}, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, artifactCleanupBudget)
	defer cancel()
	var cursor any
	if after != "" {
		cursor = after
	}
	// Removal blocks new references and grants. The shared two-minute grace
	// covers the same 60-second capabilities and delivery margin as artifacts.
	rows, err := pool.Query(ctx, `SELECT t.dataset_id::text,u.object_key,d.object_version
        FROM dataset_tombstones t JOIN datasets d ON d.id=t.dataset_id
        JOIN dataset_uploads u ON u.id=d.upload_id AND u.project_id=d.project_id
        WHERE t.deleted_at IS NULL AND t.removed_at <= clock_timestamp()-$1::bigint*interval '1 second'
        AND t.dataset_id > COALESCE($2::uuid,'00000000-0000-0000-0000-000000000000'::uuid)
        AND NOT EXISTS(SELECT 1 FROM job_inputs i WHERE i.dataset_id=t.dataset_id)
        ORDER BY t.dataset_id LIMIT $3`, int64(ArtifactDeletionGrace/time.Second), cursor, limit)
	if err != nil {
		return DatasetCleanupBatch{After: after}, err
	}
	type target struct{ id, key, version string }
	targets := make([]target, 0, limit)
	for rows.Next() {
		var t target
		if err := rows.Scan(&t.id, &t.key, &t.version); err != nil {
			rows.Close()
			return DatasetCleanupBatch{After: after}, err
		}
		targets = append(targets, t)
	}
	err = rows.Err()
	// Release the pooled connection before storage I/O. Durable removal and
	// immutable registration keep these exact identities valid across retries.
	rows.Close()
	if err != nil {
		return DatasetCleanupBatch{After: after}, err
	}
	batch := DatasetCleanupBatch{After: after}
	for _, t := range targets {
		if err := ctx.Err(); err != nil {
			return batch, err
		}
		// Advance on failure so later datasets are served before cursor wrap.
		// Restart can repeat targets because exact-version absence is idempotent.
		batch.After, batch.Attempted = t.id, batch.Attempted+1
		deletionCtx, stop := context.WithTimeout(ctx, artifactDeletionBudget)
		err := objects.DeleteVersion(deletionCtx, t.key, t.version)
		stop()
		if err != nil {
			batch.Failed++
			if ctx.Err() != nil {
				return batch, ctx.Err()
			}
			continue
		}
		// INVARIANT: REMOVED -> DELETED requires confirmed exact-version absence.
		// An uncertain storage or database reply preserves replayable authority.
		result, err := pool.Exec(ctx, `UPDATE dataset_tombstones t
            SET deleted_at=COALESCE(t.deleted_at,clock_timestamp())
            FROM datasets d JOIN dataset_uploads u ON u.id=d.upload_id AND u.project_id=d.project_id
            WHERE t.dataset_id=$1 AND d.id=t.dataset_id AND u.object_key=$2 AND d.object_version=$3`, t.id, t.key, t.version)
		if err != nil {
			return batch, err
		}
		if result.RowsAffected() != 1 {
			return batch, ErrNotFound
		}
		batch.Deleted++
	}
	if len(targets) < limit {
		batch.After = ""
	}
	return batch, nil
}
