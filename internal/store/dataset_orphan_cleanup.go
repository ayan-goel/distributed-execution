package store

import (
	"context"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"github.com/jackc/pgx/v5/pgxpool"
)

func ReconcileDatasetOrphanCleanup(ctx context.Context, pool *pgxpool.Pool, objects OrphanCleaner, after string, limit int) (OrphanCleanupBatch, error) {
	if objects == nil || after != "" && !canonicalUUID(after) || limit < 1 || limit > MaxRetentionBatch {
		return OrphanCleanupBatch{}, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, artifactCleanupBudget)
	defer cancel()
	// A seal permanently excludes the registered version. No scan or deletion
	// starts before its post-seal grant grace, including after process restart.
	rows, err := pool.Query(ctx, `SELECT t.upload_id::text,u.object_key FROM dataset_orphan_upload_tombstones t
        JOIN dataset_uploads u ON u.id=t.upload_id LEFT JOIN dataset_orphan_cleanup_scans s USING(upload_id)
        WHERE t.upload_id>COALESCE(NULLIF($1,'')::uuid,'00000000-0000-0000-0000-000000000000'::uuid)
          AND t.cleanup_after<=clock_timestamp()
          AND (s.upload_id IS NULL OR s.next_scan_at<=clock_timestamp() OR EXISTS (
              SELECT 1 FROM dataset_orphan_version_tombstones v WHERE v.upload_id=t.upload_id AND v.deleted_at IS NULL))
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
		// Move past failures so later keys receive service; durable positions and
		// pending versions survive cursor wrap and overlapping cleanup processes.
		batch.After = t.id
		if _, err := pool.Exec(ctx, "INSERT INTO dataset_orphan_cleanup_scans(upload_id) VALUES($1) ON CONFLICT DO NOTHING", t.id); err != nil {
			return batch, err
		}
		var cursor objectstore.VersionInventoryCursor
		var revision int64
		var due bool
		if err := pool.QueryRow(ctx, `SELECT key_marker,version_id_marker,revision,next_scan_at<=clock_timestamp()
            FROM dataset_orphan_cleanup_scans WHERE upload_id=$1`, t.id).Scan(&cursor.KeyMarker, &cursor.VersionIDMarker, &revision, &due); err != nil {
			return batch, err
		}
		if due {
			operationCtx, stop := context.WithTimeout(ctx, artifactDeletionBudget)
			page, scanErr := objects.ListObjectVersionsForKey(operationCtx, t.key, cursor, objectstore.MaxVersionInventoryPage)
			stop()
			if scanErr != nil {
				batch.Failed++
			} else {
				if err := saveDatasetOrphanPage(ctx, pool, t.id, t.key, revision, cursor, page); err != nil {
					return batch, err
				}
				batch.Scanned++
			}
		}
		if err := deletePendingDatasetOrphans(ctx, pool, objects, t.id, t.key, &batch); err != nil {
			return batch, err
		}
	}
	if len(targets) < limit {
		batch.After = ""
	}
	return batch, nil
}

func saveDatasetOrphanPage(ctx context.Context, pool *pgxpool.Pool, id, key string, revision int64, after objectstore.VersionInventoryCursor, page objectstore.VersionInventoryPage) error {
	versions, err := orphanPageVersions(key, after, page)
	if err != nil {
		return err
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	finished := page.Next == (objectstore.VersionInventoryCursor{})
	updated, err := tx.Exec(ctx, `UPDATE dataset_orphan_cleanup_scans SET key_marker=$2,version_id_marker=$3,revision=revision+1,
        next_scan_at=clock_timestamp()+CASE WHEN $5 THEN $6::bigint ELSE 0 END*interval '1 second'
        WHERE upload_id=$1 AND revision=$4`, id, page.Next.KeyMarker, page.Next.VersionIDMarker, revision, finished, int64(OrphanRescanInterval/time.Second))
	if err != nil {
		return err
	}
	// Commit targets and continuation together. A stale response cannot rewind
	// discovery or acquire deletion authority after losing the revision race.
	if updated.RowsAffected() == 0 {
		return nil
	}
	if len(versions) > 0 {
		if _, err := tx.Exec(ctx, `INSERT INTO dataset_orphan_version_tombstones(upload_id,object_version)
            SELECT t.upload_id,v.version FROM dataset_orphan_upload_tombstones t CROSS JOIN unnest($2::text[]) AS v(version)
            WHERE t.upload_id=$1 AND t.protected_version IS DISTINCT FROM v.version
            ORDER BY v.version ON CONFLICT DO NOTHING`, id, versions); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func deletePendingDatasetOrphans(ctx context.Context, pool *pgxpool.Pool, objects OrphanCleaner, id, key string, batch *OrphanCleanupBatch) error {
	rows, err := pool.Query(ctx, `SELECT object_version FROM dataset_orphan_version_tombstones WHERE upload_id=$1 AND deleted_at IS NULL
        ORDER BY last_attempt_at NULLS FIRST,object_version LIMIT $2`, id, objectstore.MaxVersionInventoryPage)
	if err != nil {
		return err
	}
	var versions []string
	for rows.Next() {
		var version string
		if err := rows.Scan(&version); err != nil {
			rows.Close()
			return err
		}
		versions = append(versions, version)
	}
	err = rows.Err()
	// Never hold a pooled connection through storage I/O. Immutable seal and
	// version evidence keep the selected deletion identities stable meanwhile.
	rows.Close()
	if err != nil {
		return err
	}
	for _, version := range versions {
		if err := ctx.Err(); err != nil {
			return err
		}
		batch.Attempted++
		operationCtx, stop := context.WithTimeout(ctx, artifactDeletionBudget)
		deleteErr := objects.DeleteVersion(operationCtx, key, version)
		stop()
		if deleteErr != nil {
			batch.Failed++
		}
		// INVARIANT: only confirmed exact-version absence acknowledges deletion.
		// Lost storage/database replies remain replayable; concurrent success
		// cannot be undone by a later failed attempt's acknowledgement.
		updated, err := pool.Exec(ctx, `UPDATE dataset_orphan_version_tombstones SET last_attempt_at=clock_timestamp(),
            deleted_at=CASE WHEN $3 THEN clock_timestamp() ELSE deleted_at END
            WHERE upload_id=$1 AND object_version=$2 AND deleted_at IS NULL`, id, version, deleteErr == nil)
		if err != nil {
			return err
		}
		if deleteErr == nil && updated.RowsAffected() == 1 {
			batch.Deleted++
		}
	}
	return ctx.Err()
}
