package store

import (
	"context"
	"strings"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"github.com/jackc/pgx/v5/pgxpool"
)

func saveOrphanCleanupPage(ctx context.Context, pool *pgxpool.Pool, id, key string, revision int64, after objectstore.VersionInventoryCursor, page objectstore.VersionInventoryPage) error {
	// Validate the adapter boundary before persisting destructive authority.
	// A foreign key/version or unusable continuation must leave progress unchanged.
	if len(page.Versions) > objectstore.MaxVersionInventoryPage ||
		page.Next.KeyMarker == "" && page.Next.VersionIDMarker != "" ||
		page.Next.KeyMarker != "" && (len(page.Next.KeyMarker) > 1024 || !artifactKeyPattern.MatchString(page.Next.KeyMarker) || !strings.HasPrefix(page.Next.KeyMarker, key)) ||
		page.Next.VersionIDMarker != "" && !validMultipartValue(page.Next.VersionIDMarker) ||
		page.Next != (objectstore.VersionInventoryCursor{}) && page.Next == after {
		return ErrInvalid
	}
	versions := make([]string, 0, len(page.Versions))
	seen := make(map[string]bool, len(page.Versions))
	for _, v := range page.Versions {
		if v.Key != key || !validMultipartValue(v.Version) || v.Version == "null" || seen[v.Version] {
			return ErrInvalid
		}
		seen[v.Version] = true
		versions = append(versions, v.Version)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	finished := page.Next == (objectstore.VersionInventoryCursor{})
	updated, err := tx.Exec(ctx, `UPDATE orphan_cleanup_scans SET key_marker=$2,version_id_marker=$3,revision=revision+1,
        next_scan_at=clock_timestamp()+CASE WHEN $5 THEN $6::bigint ELSE 0 END*interval '1 second'
        WHERE upload_id=$1 AND revision=$4`, id, page.Next.KeyMarker, page.Next.VersionIDMarker, revision, finished, int64(OrphanRescanInterval/time.Second))
	if err != nil {
		return err
	}
	// Discard stale responses instead of rewinding a newer scan or introducing
	// targets from a page that lost its compare-and-swap race.
	if updated.RowsAffected() == 0 {
		return nil
	}
	if len(versions) > 0 {
		// Use the same unique-key lock order as metadata seeding. Backend markers
		// stay opaque and unchanged; this order applies only to database inserts.
		if _, err := tx.Exec(ctx, `INSERT INTO orphan_version_tombstones(upload_id,object_version)
            SELECT t.upload_id,v.version FROM orphan_upload_tombstones t CROSS JOIN unnest($2::text[]) AS v(version)
            WHERE t.upload_id=$1 AND t.protected_version IS DISTINCT FROM v.version
            ORDER BY v.version ON CONFLICT DO NOTHING`, id, versions); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func deletePendingOrphans(ctx context.Context, pool *pgxpool.Pool, objects OrphanCleaner, id, key string, batch *OrphanCleanupBatch) error {
	rows, err := pool.Query(ctx, `SELECT object_version FROM orphan_version_tombstones WHERE upload_id=$1 AND deleted_at IS NULL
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
		// Immutable versions cannot be recreated; concurrent acknowledgements are
		// idempotent, and an uncertain database response leaves safe replay possible.
		updated, err := pool.Exec(ctx, `UPDATE orphan_version_tombstones SET last_attempt_at=clock_timestamp(),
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
