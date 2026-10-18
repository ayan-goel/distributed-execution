package store

import (
	"context"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type OrphanUploadTombstone struct {
	UploadID, ObjectKey, ProtectedVersion string
	RetentionSeconds                      int64
	InactiveAt, ExpiresAt, CreatedAt      time.Time
}

func (OrphanUploadTombstone) String() string { return "orphan upload cleanup identity (redacted)" }

type OrphanVersionTombstone struct {
	UploadID, ObjectKey, Version string
	CreatedAt                    time.Time
}

func (OrphanVersionTombstone) String() string { return "orphan version cleanup identity (redacted)" }

// TombstoneOrphanUploads freezes inactive ownership and its verified-version
// exclusion. Storage inventory cannot establish either of these decisions.
func TombstoneOrphanUploads(ctx context.Context, pool *pgxpool.Pool, projectID string, limit int) ([]OrphanUploadTombstone, error) {
	// Bound lifecycle locks and durable eligibility decisions per maintenance pass.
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
	// The insertion trigger rechecks clocks, policy, and publication under locks.
	// A live replacement has another key and does not extend the old upload's use.
	rows, err := tx.Query(ctx, `WITH eligible AS (
        SELECT u.upload_id FROM artifact_uploads u JOIN attempts at ON at.id=u.attempt_id
        JOIN jobs j ON j.id=u.job_id JOIN projects p ON p.id=u.project_id
        WHERE p.id=$1 AND at.state IN ('SUCCEEDED','FAILED','LOST','CANCELLED') AND isfinite(at.finished_at)
          AND at.finished_at + GREATEST(p.orphan_retention_seconds,120) * interval '1 second' <= clock_timestamp()
          AND NOT EXISTS (SELECT 1 FROM orphan_upload_tombstones t WHERE t.upload_id=u.upload_id)
        ORDER BY j.id,at.id,u.upload_id LIMIT $2 FOR UPDATE OF j SKIP LOCKED
    ), inserted AS (
        INSERT INTO orphan_upload_tombstones(upload_id) SELECT upload_id FROM eligible
        ON CONFLICT(upload_id) DO NOTHING RETURNING *
    ) SELECT t.upload_id::text,u.object_key,COALESCE(t.protected_version,''),t.retention_seconds,t.inactive_at,t.expires_at,t.created_at
      FROM inserted t JOIN artifact_uploads u USING(upload_id) ORDER BY t.upload_id`, projectID, limit)
	if err != nil {
		return nil, err
	}
	tombstones := []OrphanUploadTombstone{}
	for rows.Next() {
		var t OrphanUploadTombstone
		if err := rows.Scan(&t.UploadID, &t.ObjectKey, &t.ProtectedVersion, &t.RetentionSeconds, &t.InactiveAt, &t.ExpiresAt, &t.CreatedAt); err != nil {
			rows.Close()
			return nil, err
		}
		// Retain the database instants while removing decoder-dependent local zones.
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

// TombstoneOrphanVersions persists discovered exact-version targets before any
// storage deletion. Verified versions are excluded by frozen database evidence.
func TombstoneOrphanVersions(ctx context.Context, pool *pgxpool.Pool, uploadID string, versions []string) ([]OrphanVersionTombstone, error) {
	if !canonicalUUID(uploadID) || len(versions) < 1 || len(versions) > MaxRetentionBatch {
		return nil, ErrInvalid
	}
	for _, version := range versions {
		if version == "" || version == "null" || len(version) > 1024 || strings.IndexFunc(version, func(r rune) bool { return r < 33 || r > 126 }) != -1 {
			return nil, ErrInvalid
		}
	}
	tx, err := beginTransition(ctx, pool)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	var exists bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM orphan_upload_tombstones WHERE upload_id=$1)", uploadID).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, ErrNotFound
	}
	rows, err := tx.Query(ctx, `WITH inserted AS (
        INSERT INTO orphan_version_tombstones(upload_id,object_version)
        SELECT DISTINCT t.upload_id,v.version FROM orphan_upload_tombstones t CROSS JOIN unnest($2::text[]) AS v(version)
        WHERE t.upload_id=$1 AND t.protected_version IS DISTINCT FROM v.version
        ORDER BY v.version ON CONFLICT(upload_id,object_version) DO NOTHING RETURNING *
    ) SELECT t.upload_id::text,u.object_key,t.object_version,t.created_at FROM inserted t
      JOIN artifact_uploads u USING(upload_id) ORDER BY t.object_version`, uploadID, versions)
	if err != nil {
		return nil, err
	}
	tombstones := []OrphanVersionTombstone{}
	for rows.Next() {
		var t OrphanVersionTombstone
		if err := rows.Scan(&t.UploadID, &t.ObjectKey, &t.Version, &t.CreatedAt); err != nil {
			rows.Close()
			return nil, err
		}
		t.CreatedAt = t.CreatedAt.UTC()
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
