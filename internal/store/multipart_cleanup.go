package store

import (
	"context"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"github.com/jackc/pgx/v5/pgxpool"
)

const MultipartRescanInterval = time.Minute

type MultipartCleaner interface {
	ListMultipartUploadsForKey(context.Context, string, objectstore.MultipartInventoryCursor, int) (objectstore.MultipartInventoryPage, error)
	// Success must confirm absence or an empty parts inventory, not just DELETE.
	AbortMultipart(context.Context, objectstore.MultipartUpload) error
}

type MultipartCleanupBatch struct {
	After                               string
	Scanned, Attempted, Aborted, Failed int
}

// ReconcileMultipartCleanup visits only sealed declarations. Each visit reads
// at most one inventory page and aborts at most 16 durable pending identities.
// Storage I/O never holds a transaction or pooled database connection.
func ReconcileMultipartCleanup(ctx context.Context, pool *pgxpool.Pool, objects MultipartCleaner, after string, limit int) (MultipartCleanupBatch, error) {
	if objects == nil || after != "" && !canonicalUUID(after) || limit < 1 || limit > MaxRetentionBatch {
		return MultipartCleanupBatch{}, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, artifactCleanupBudget)
	defer cancel()
	rows, err := pool.Query(ctx, `SELECT t.upload_id::text,u.object_key,COALESCE(t.backend_upload_id,'')
        FROM multipart_cleanup_tombstones t JOIN artifact_uploads u USING(upload_id)
        LEFT JOIN multipart_cleanup_scans s USING(upload_id)
        WHERE t.upload_id>COALESCE(NULLIF($1,'')::uuid,'00000000-0000-0000-0000-000000000000'::uuid)
          AND (s.upload_id IS NULL OR s.next_scan_at<=clock_timestamp() OR EXISTS (
              SELECT 1 FROM multipart_cleanup_aborts a WHERE a.upload_id=t.upload_id AND a.confirmed_at IS NULL))
        ORDER BY t.upload_id LIMIT $2`, after, limit)
	if err != nil {
		return MultipartCleanupBatch{After: after}, err
	}
	type target struct{ id, key, bound string }
	var targets []target
	for rows.Next() {
		var t target
		if err := rows.Scan(&t.id, &t.key, &t.bound); err != nil {
			rows.Close()
			return MultipartCleanupBatch{After: after}, err
		}
		targets = append(targets, t)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return MultipartCleanupBatch{After: after}, err
	}
	batch := MultipartCleanupBatch{After: after}
	for _, t := range targets {
		if err := ctx.Err(); err != nil {
			return batch, err
		}
		// Advance across failing declarations so one backend fault cannot starve
		// other jobs. Durable pending records survive cursor wrap and restart.
		batch.After = t.id
		if err := seedMultipartCleanup(ctx, pool, t.id, t.bound); err != nil {
			return batch, err
		}
		var cursor objectstore.MultipartInventoryCursor
		var revision int64
		var due bool
		if err := pool.QueryRow(ctx, `SELECT key_marker,upload_id_marker,revision,next_scan_at<=clock_timestamp()
            FROM multipart_cleanup_scans WHERE upload_id=$1`, t.id).Scan(&cursor.KeyMarker, &cursor.UploadIDMarker, &revision, &due); err != nil {
			return batch, err
		}
		if due {
			operationCtx, stop := context.WithTimeout(ctx, artifactDeletionBudget)
			page, scanErr := objects.ListMultipartUploadsForKey(operationCtx, t.key, cursor, objectstore.MaxMultipartInventoryPage)
			stop()
			if scanErr != nil {
				batch.Failed++
			} else {
				if err := saveMultipartCleanupPage(ctx, pool, t.id, t.key, revision, page); err != nil {
					return batch, err
				}
				batch.Scanned++
			}
		}
		if err := abortPendingMultipart(ctx, pool, objects, t.id, t.key, &batch); err != nil {
			return batch, err
		}
	}
	if len(targets) < limit {
		batch.After = ""
	}
	return batch, nil
}

func seedMultipartCleanup(ctx context.Context, pool *pgxpool.Pool, id, bound string) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	inserted, err := tx.Exec(ctx, "INSERT INTO multipart_cleanup_scans(upload_id) VALUES($1) ON CONFLICT DO NOTHING", id)
	if err != nil {
		return err
	}
	// The bound winner is replayable even if storage listing is unavailable.
	// Initialize it exactly once; later scans can rediscover late backend writes.
	if inserted.RowsAffected() == 1 && bound != "" {
		if _, err := tx.Exec(ctx, "INSERT INTO multipart_cleanup_aborts(upload_id,backend_upload_id) VALUES($1,$2)", id, bound); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func saveMultipartCleanupPage(ctx context.Context, pool *pgxpool.Pool, id, key string, revision int64, page objectstore.MultipartInventoryPage) error {
	// Treat adapter output as scoped data at the destructive-operation boundary.
	// A malformed page must not persist candidates or advance its durable cursor.
	if len(page.Uploads) > objectstore.MaxMultipartInventoryPage || page.Next.KeyMarker != "" && page.Next.UploadIDMarker == "" {
		return ErrInvalid
	}
	for _, u := range page.Uploads {
		if u.Key != key || u.UploadID == "" {
			return ErrInvalid
		}
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	finished := page.Next == (objectstore.MultipartInventoryCursor{})
	updated, err := tx.Exec(ctx, `UPDATE multipart_cleanup_scans SET key_marker=$2,upload_id_marker=$3,revision=revision+1,
        next_scan_at=clock_timestamp()+CASE WHEN $5 THEN $6::bigint ELSE 0 END*interval '1 second'
        WHERE upload_id=$1 AND revision=$4`, id, page.Next.KeyMarker, page.Next.UploadIDMarker, revision, finished, int64(MultipartRescanInterval/time.Second))
	if err != nil {
		return err
	}
	// A concurrent scan already advanced this revision. Discard this stale page
	// rather than rewind progress or erase newer pending evidence.
	if updated.RowsAffected() == 0 {
		return nil
	}
	for _, u := range page.Uploads {
		if _, err := tx.Exec(ctx, `INSERT INTO multipart_cleanup_aborts(upload_id,backend_upload_id) VALUES($1,$2)
            ON CONFLICT(upload_id,backend_upload_id) DO UPDATE SET revision=multipart_cleanup_aborts.revision+1,confirmed_at=NULL`, id, u.UploadID); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func abortPendingMultipart(ctx context.Context, pool *pgxpool.Pool, objects MultipartCleaner, id, key string, batch *MultipartCleanupBatch) error {
	rows, err := pool.Query(ctx, `SELECT backend_upload_id,revision FROM multipart_cleanup_aborts
        WHERE upload_id=$1 AND confirmed_at IS NULL ORDER BY last_attempt_at NULLS FIRST,backend_upload_id LIMIT $2`, id, objectstore.MaxMultipartInventoryPage)
	if err != nil {
		return err
	}
	type pending struct {
		id       string
		revision int64
	}
	var targets []pending
	for rows.Next() {
		var t pending
		if err := rows.Scan(&t.id, &t.revision); err != nil {
			rows.Close()
			return err
		}
		targets = append(targets, t)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, t := range targets {
		if err := ctx.Err(); err != nil {
			return err
		}
		batch.Attempted++
		operationCtx, stop := context.WithTimeout(ctx, artifactDeletionBudget)
		abortErr := objects.AbortMultipart(operationCtx, objectstore.MultipartUpload{Key: key, UploadID: t.id})
		stop()
		if abortErr != nil {
			batch.Failed++
		}
		// INVARIANT: only confirmed storage outcomes acknowledge the observed
		// revision. Rediscovery during I/O must remain pending for another abort.
		updated, err := pool.Exec(ctx, `UPDATE multipart_cleanup_aborts SET last_attempt_at=clock_timestamp(),
            confirmed_at=CASE WHEN $4 THEN clock_timestamp() ELSE confirmed_at END
            WHERE upload_id=$1 AND backend_upload_id=$2 AND revision=$3`, id, t.id, t.revision, abortErr == nil)
		if err != nil {
			return err
		}
		if abortErr == nil && updated.RowsAffected() == 1 {
			batch.Aborted++
		}
	}
	return ctx.Err()
}
