package store

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type MultipartCleanupTombstone struct {
	UploadID, ObjectKey, InitializationID, BackendUploadID string
	RetentionSeconds                                       int64
	InactiveAt, ExpiresAt, CreatedAt                       time.Time
}

func (MultipartCleanupTombstone) String() string { return "multipart cleanup identity (redacted)" }

// TombstoneAbandonedMultipartUploads seals abort eligibility, not object-version
// deletion. Completed artifact/dataset bytes are outside the abort catalog.
func TombstoneAbandonedMultipartUploads(ctx context.Context, pool *pgxpool.Pool, projectID string, limit int) ([]MultipartCleanupTombstone, error) {
	// Bound ownership locks and durable decisions per maintenance transaction.
	if !canonicalUUID(projectID) || limit < 1 || limit > MaxRetentionBatch {
		return nil, ErrInvalid
	}
	tx, err := beginTransition(ctx, pool)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	var exists bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM projects WHERE id=$1)", projectID).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, ErrNotFound
	}
	// Eligibility is rechecked under job/attempt/policy/binding locks by the
	// insertion trigger. Listing storage cannot establish inactive ownership.
	rows, err := tx.Query(ctx, `WITH eligible AS (
        SELECT u.upload_id FROM artifact_uploads u JOIN artifact_multipart_uploads m USING(upload_id)
        JOIN attempts at ON at.id=u.attempt_id JOIN jobs j ON j.id=u.job_id JOIN projects p ON p.id=u.project_id
        WHERE p.id=$1 AND at.state IN ('SUCCEEDED','FAILED','LOST','CANCELLED') AND isfinite(at.finished_at)
          AND at.finished_at + GREATEST(p.orphan_retention_seconds,120) * interval '1 second' <= clock_timestamp()
          AND NOT EXISTS (SELECT 1 FROM multipart_cleanup_tombstones t WHERE t.upload_id=u.upload_id)
        ORDER BY j.id,at.id,u.upload_id LIMIT $2 FOR UPDATE OF j SKIP LOCKED
    ), inserted AS (
        INSERT INTO multipart_cleanup_tombstones(upload_id) SELECT upload_id FROM eligible
        ON CONFLICT(upload_id) DO NOTHING RETURNING *
    ) SELECT t.upload_id::text,u.object_key,m.initialization_id::text,COALESCE(t.backend_upload_id,''),
        t.retention_seconds,t.inactive_at,t.expires_at,t.created_at
      FROM inserted t JOIN artifact_uploads u USING(upload_id) JOIN artifact_multipart_uploads m USING(upload_id)
      ORDER BY t.upload_id`, projectID, limit)
	if err != nil {
		return nil, err
	}
	tombstones := []MultipartCleanupTombstone{}
	for rows.Next() {
		var t MultipartCleanupTombstone
		if err := rows.Scan(&t.UploadID, &t.ObjectKey, &t.InitializationID, &t.BackendUploadID, &t.RetentionSeconds, &t.InactiveAt, &t.ExpiresAt, &t.CreatedAt); err != nil {
			rows.Close()
			return nil, err
		}
		// Cleanup authority keeps the same instants regardless of the decoder zone.
		t.InactiveAt, t.ExpiresAt, t.CreatedAt = t.InactiveAt.UTC(), t.ExpiresAt.UTC(), t.CreatedAt.UTC()
		tombstones = append(tombstones, t)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return tombstones, nil
}
