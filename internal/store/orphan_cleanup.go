package store

import (
	"context"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"github.com/jackc/pgx/v5/pgxpool"
)

const OrphanRescanInterval = time.Minute

type OrphanCleaner interface {
	ArtifactDeleter
	ListObjectVersionsForKey(context.Context, string, objectstore.VersionInventoryCursor, int) (objectstore.VersionInventoryPage, error)
}

type OrphanCleanupBatch struct {
	After                               string
	Scanned, Attempted, Deleted, Failed int
}

// ReconcileOrphanCleanup visits sealed keys only. Each visit discovers one
// bounded page, seeds at most 16 known versions, and deletes at most 16 targets.
// Storage I/O never holds a transaction or pooled database connection.
func ReconcileOrphanCleanup(ctx context.Context, pool *pgxpool.Pool, objects OrphanCleaner, after string, limit int) (OrphanCleanupBatch, error) {
	if objects == nil || after != "" && !canonicalUUID(after) || limit < 1 || limit > MaxRetentionBatch {
		return OrphanCleanupBatch{}, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, artifactCleanupBudget)
	defer cancel()
	rows, err := pool.Query(ctx, `SELECT t.upload_id::text,u.object_key FROM orphan_upload_tombstones t
        JOIN artifact_uploads u USING(upload_id) LEFT JOIN orphan_cleanup_scans s USING(upload_id)
        WHERE t.upload_id>COALESCE(NULLIF($1,'')::uuid,'00000000-0000-0000-0000-000000000000'::uuid)
          AND (s.upload_id IS NULL OR s.next_scan_at<=clock_timestamp() OR EXISTS (
              SELECT 1 FROM orphan_version_tombstones v WHERE v.upload_id=t.upload_id AND v.deleted_at IS NULL)
            OR EXISTS (SELECT 1 FROM (
                SELECT object_version FROM artifact_finalizations WHERE upload_id=t.upload_id
                UNION SELECT object_version FROM artifact_multipart_completions WHERE upload_id=t.upload_id AND object_version IS NOT NULL
            ) known WHERE t.protected_version IS DISTINCT FROM known.object_version AND NOT EXISTS (
                SELECT 1 FROM orphan_version_tombstones v WHERE v.upload_id=t.upload_id AND v.object_version=known.object_version)))
        ORDER BY t.upload_id LIMIT $2`, after, limit)
	if err != nil {
		return OrphanCleanupBatch{After: after}, err
	}
	type target struct{ id, key string }
	var targets []target
	for rows.Next() {
		var t target
		if err := rows.Scan(&t.id, &t.key); err != nil {
			rows.Close()
			return OrphanCleanupBatch{After: after}, err
		}
		targets = append(targets, t)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return OrphanCleanupBatch{After: after}, err
	}
	batch := OrphanCleanupBatch{After: after}
	for _, t := range targets {
		if err := ctx.Err(); err != nil {
			return batch, err
		}
		// Advance past failing keys; pending targets and backend markers remain
		// durable across cursor wrap, overlapping executors, and process restart.
		batch.After = t.id
		if err := seedOrphanCleanup(ctx, pool, t.id); err != nil {
			return batch, err
		}
		var cursor objectstore.VersionInventoryCursor
		var revision int64
		var due bool
		if err := pool.QueryRow(ctx, `SELECT key_marker,version_id_marker,revision,next_scan_at<=clock_timestamp()
            FROM orphan_cleanup_scans WHERE upload_id=$1`, t.id).Scan(&cursor.KeyMarker, &cursor.VersionIDMarker, &revision, &due); err != nil {
			return batch, err
		}
		if due {
			operationCtx, stop := context.WithTimeout(ctx, artifactDeletionBudget)
			page, scanErr := objects.ListObjectVersionsForKey(operationCtx, t.key, cursor, objectstore.MaxVersionInventoryPage)
			stop()
			if scanErr != nil {
				batch.Failed++
			} else {
				if err := saveOrphanCleanupPage(ctx, pool, t.id, t.key, revision, cursor, page); err != nil {
					return batch, err
				}
				batch.Scanned++
			}
		}
		if err := deletePendingOrphans(ctx, pool, objects, t.id, t.key, &batch); err != nil {
			return batch, err
		}
	}
	if len(targets) < limit {
		batch.After = ""
	}
	return batch, nil
}

func seedOrphanCleanup(ctx context.Context, pool *pgxpool.Pool, id string) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "INSERT INTO orphan_cleanup_scans(upload_id) VALUES($1) ON CONFLICT DO NOTHING", id); err != nil {
		return err
	}
	// Known verification/completion versions remain reclaimable during listing
	// outages. Seed only a bounded new batch; later visits drain the remaining IDs.
	if _, err := tx.Exec(ctx, `INSERT INTO orphan_version_tombstones(upload_id,object_version)
        SELECT t.upload_id,known.object_version FROM orphan_upload_tombstones t CROSS JOIN (
            SELECT object_version FROM artifact_finalizations WHERE upload_id=$1
            UNION SELECT object_version FROM artifact_multipart_completions WHERE upload_id=$1 AND object_version IS NOT NULL
        ) known WHERE t.upload_id=$1 AND t.protected_version IS DISTINCT FROM known.object_version
          AND NOT EXISTS (SELECT 1 FROM orphan_version_tombstones v WHERE v.upload_id=t.upload_id AND v.object_version=known.object_version)
        ORDER BY known.object_version LIMIT $2 ON CONFLICT DO NOTHING`, id, objectstore.MaxVersionInventoryPage); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
