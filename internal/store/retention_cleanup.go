package store

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Two minutes cover the public 60-second grants and response-delivery margin.
// Tombstones deny fresh grants immediately; in-flight transfers are not revoked.
const ArtifactDeletionGrace = 2 * time.Minute
const artifactCleanupBudget = 30 * time.Second
const artifactDeletionBudget = 5 * time.Second

type ArtifactDeleter interface {
	// Success must mean the exact version is confirmed absent, not just DELETE sent.
	DeleteVersion(context.Context, string, string) error
}

type ArtifactCleanupBatch struct {
	After                      string
	Attempted, Deleted, Failed int
}

// DeleteTombstonedArtifacts resumes durable pending identities. Concurrent callers
// may repeat a deletion: exact-version absence and idempotent acknowledgement
// make that safe without holding a transaction across storage I/O.
func DeleteTombstonedArtifacts(ctx context.Context, pool *pgxpool.Pool, objects ArtifactDeleter, after string, limit int) (ArtifactCleanupBatch, error) {
	if objects == nil || after != "" && !canonicalUUID(after) || limit < 1 || limit > MaxRetentionBatch {
		return ArtifactCleanupBatch{}, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, artifactCleanupBudget)
	defer cancel()
	var cursor any
	if after != "" {
		cursor = after
	}
	rows, err := pool.Query(ctx, `SELECT t.artifact_id::text,u.object_key,a.object_version
		FROM artifact_tombstones t JOIN artifacts a ON a.id=t.artifact_id
		JOIN artifact_uploads u ON u.upload_id=a.upload_id
		WHERE t.deleted_at IS NULL AND t.created_at <= clock_timestamp()-$1::bigint*interval '1 second'
		AND t.artifact_id > COALESCE($2::uuid,'00000000-0000-0000-0000-000000000000'::uuid)
		ORDER BY t.artifact_id LIMIT $3`, int64(ArtifactDeletionGrace/time.Second), cursor, limit)
	if err != nil {
		return ArtifactCleanupBatch{After: after}, err
	}
	type target struct{ id, key, version string }
	targets := make([]target, 0, limit)
	for rows.Next() {
		var t target
		if err := rows.Scan(&t.id, &t.key, &t.version); err != nil {
			rows.Close()
			return ArtifactCleanupBatch{After: after}, err
		}
		targets = append(targets, t)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return ArtifactCleanupBatch{After: after}, err
	}
	batch := ArtifactCleanupBatch{After: after}
	for _, t := range targets {
		if err := ctx.Err(); err != nil {
			return batch, err
		}
		// Advance even on failure so a locked/unavailable object cannot starve
		// later identities. End-of-scan wraps; durable pending rows survive restart.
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
		// INVARIANT: acknowledge only confirmed absence of the selected immutable
		// key/version. An uncertain database reply leaves the same target replayable.
		result, err := pool.Exec(ctx, `UPDATE artifact_tombstones t
			SET deleted_at=COALESCE(t.deleted_at,clock_timestamp())
			FROM artifacts a JOIN artifact_uploads u ON u.upload_id=a.upload_id
			WHERE t.artifact_id=$1 AND a.id=t.artifact_id AND u.object_key=$2 AND a.object_version=$3`, t.id, t.key, t.version)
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
