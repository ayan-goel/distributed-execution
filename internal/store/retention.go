package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Ten years bounds interval arithmetic and implausible configuration values.
const MaxRetentionSeconds int64 = 10 * 365 * 24 * 60 * 60
const MaxRetentionBatch = 100

type RetentionPolicy struct {
	JobSeconds                int64 `json:"jobSeconds"`
	SuccessfulArtifactSeconds int64 `json:"successfulArtifactSeconds"`
	FailedArtifactSeconds     int64 `json:"failedArtifactSeconds"`
	OrphanUploadSeconds       int64 `json:"orphanUploadSeconds"`
}

func DefaultRetentionPolicy() RetentionPolicy {
	return RetentionPolicy{90 * 86400, 30 * 86400, 7 * 86400, 86400}
}

func (p RetentionPolicy) valid() bool {
	for _, seconds := range []int64{p.JobSeconds, p.SuccessfulArtifactSeconds, p.FailedArtifactSeconds, p.OrphanUploadSeconds} {
		if seconds < 1 || seconds > MaxRetentionSeconds {
			return false
		}
	}
	return true
}

func GetRetentionPolicy(ctx context.Context, pool *pgxpool.Pool, projectID string) (RetentionPolicy, error) {
	if !canonicalUUID(projectID) {
		return RetentionPolicy{}, ErrInvalid
	}
	var policy RetentionPolicy
	err := pool.QueryRow(ctx, `SELECT job_retention_seconds,success_retention_seconds,failure_retention_seconds,orphan_retention_seconds FROM projects WHERE id=$1`, projectID).Scan(
		&policy.JobSeconds, &policy.SuccessfulArtifactSeconds, &policy.FailedArtifactSeconds, &policy.OrphanUploadSeconds)
	if errors.Is(err, pgx.ErrNoRows) {
		return RetentionPolicy{}, ErrNotFound
	}
	return policy, err
}

// SetRetentionPolicy is a trusted operator store action, not a worker capability.
// Policy updates serialize with eligibility decisions; existing tombstones stand.
func SetRetentionPolicy(ctx context.Context, pool *pgxpool.Pool, projectID string, policy RetentionPolicy) error {
	if !canonicalUUID(projectID) || !policy.valid() {
		return ErrInvalid
	}
	tx, err := beginTransition(ctx, pool)
	if err != nil {
		return err
	}
	defer rollback(tx)
	result, err := tx.Exec(ctx, `UPDATE projects SET job_retention_seconds=$2,success_retention_seconds=$3,failure_retention_seconds=$4,orphan_retention_seconds=$5 WHERE id=$1`,
		projectID, policy.JobSeconds, policy.SuccessfulArtifactSeconds, policy.FailedArtifactSeconds, policy.OrphanUploadSeconds)
	if err != nil {
		return err
	}
	if result.RowsAffected() == 0 {
		return ErrNotFound
	}
	if _, err := tx.Exec(ctx, "INSERT INTO audit_events(project_id,action) VALUES($1,'RETENTION_POLICY_UPDATED')", projectID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

type ArtifactTombstone struct {
	ArtifactID       string
	Object           ArtifactObject
	RetentionSeconds int64
	ExpiresAt        time.Time
	CreatedAt        time.Time
}

// TombstoneExpiredArtifacts seals metadata decisions only; storage I/O belongs
// after commit. Registered datasets use a separate catalog and cannot enter here.
func TombstoneExpiredArtifacts(ctx context.Context, pool *pgxpool.Pool, projectID string, limit int) ([]ArtifactTombstone, error) {
	// Bound the number of job locks and durable records per scheduler transaction.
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
	// Recheck eligibility in the insertion trigger after job/attempt locks. The
	// prefilter alone cannot authorize deletion across concurrent lifecycle writes.
	rows, err := tx.Query(ctx, `WITH eligible AS (
        SELECT a.id FROM artifacts a JOIN artifact_uploads u ON u.upload_id=a.upload_id
        JOIN attempts at ON at.id=u.attempt_id JOIN jobs j ON j.id=u.job_id JOIN projects p ON p.id=j.project_id
        WHERE p.id=$1 AND j.state IN ('SUCCEEDED','FAILED','CANCELLED')
          AND at.state IN ('SUCCEEDED','FAILED','LOST','CANCELLED') AND isfinite(at.finished_at)
          AND at.finished_at + (CASE WHEN at.state='SUCCEEDED' THEN p.success_retention_seconds ELSE p.failure_retention_seconds END) * interval '1 second' <= clock_timestamp()
          AND NOT EXISTS (SELECT 1 FROM artifact_tombstones t WHERE t.artifact_id=a.id)
        ORDER BY j.id,a.id LIMIT $2 FOR UPDATE OF j SKIP LOCKED
    ), inserted AS (
        INSERT INTO artifact_tombstones(artifact_id) SELECT id FROM eligible
        ON CONFLICT(artifact_id) DO NOTHING RETURNING *
    ) SELECT t.artifact_id::text,u.object_key,a.object_version,u.size_bytes,u.sha256,t.retention_seconds,t.expires_at,t.created_at
      FROM inserted t JOIN artifacts a ON a.id=t.artifact_id JOIN artifact_uploads u ON u.upload_id=a.upload_id
      ORDER BY t.artifact_id`, projectID, limit)
	if err != nil {
		return nil, err
	}
	tombstones := []ArtifactTombstone{}
	for rows.Next() {
		var t ArtifactTombstone
		if err := rows.Scan(&t.ArtifactID, &t.Object.Key, &t.Object.Version, &t.Object.SizeBytes, &t.Object.SHA256, &t.RetentionSeconds, &t.ExpiresAt, &t.CreatedAt); err != nil {
			rows.Close()
			return nil, err
		}
		// Database decoding can attach a local zone; expose UTC without changing
		// the instants used to authorize later exact-version cleanup.
		t.ExpiresAt, t.CreatedAt = t.ExpiresAt.UTC(), t.CreatedAt.UTC()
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
