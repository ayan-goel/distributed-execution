package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrDatasetUploadExpired = errors.New("dataset upload retention has expired")

type DatasetOrphanUploadTombstone struct {
	UploadID, ObjectKey, ProtectedVersion          string
	RetentionSeconds                               int64
	InactiveAt, ExpiresAt, CreatedAt, CleanupAfter time.Time
}

func (DatasetOrphanUploadTombstone) String() string {
	return "dataset upload cleanup identity (redacted)"
}

func TombstoneDatasetOrphanUploads(ctx context.Context, pool *pgxpool.Pool, projectID string, limit int) ([]DatasetOrphanUploadTombstone, error) {
	if !canonicalUUID(projectID) || limit < 1 || limit > MaxRetentionBatch {
		return nil, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='10s'"); err != nil {
		return nil, err
	}
	var policy int64
	// Lock policy before declarations to match registration and avoid reversing
	// ownership order. Disabled projects still retain cleanup responsibilities.
	if err := tx.QueryRow(ctx, "SELECT orphan_retention_seconds FROM projects WHERE id=$1 FOR SHARE", projectID).Scan(&policy); errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	} else if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `WITH eligible AS (
        SELECT u.id FROM dataset_uploads u WHERE u.project_id=$1 AND isfinite(u.created_at)
          AND u.created_at<=clock_timestamp()-GREATEST($2::bigint,120)*interval '1 second'
          AND NOT EXISTS(SELECT 1 FROM dataset_orphan_upload_tombstones t WHERE t.upload_id=u.id)
        ORDER BY u.id LIMIT $3 FOR UPDATE OF u SKIP LOCKED
    ), inserted AS (
        INSERT INTO dataset_orphan_upload_tombstones(upload_id) SELECT id FROM eligible ORDER BY id
        ON CONFLICT DO NOTHING RETURNING *
    ) SELECT t.upload_id::text,u.object_key,COALESCE(t.protected_version,''),t.retention_seconds,
        t.inactive_at,t.expires_at,t.created_at,t.cleanup_after
      FROM inserted t JOIN dataset_uploads u ON u.id=t.upload_id ORDER BY t.upload_id`, projectID, policy, limit)
	if err != nil {
		return nil, err
	}
	tombstones := []DatasetOrphanUploadTombstone{}
	for rows.Next() {
		var t DatasetOrphanUploadTombstone
		if err := rows.Scan(&t.UploadID, &t.ObjectKey, &t.ProtectedVersion, &t.RetentionSeconds, &t.InactiveAt, &t.ExpiresAt, &t.CreatedAt, &t.CleanupAfter); err != nil {
			rows.Close()
			return nil, err
		}
		// Normalize representation without changing the frozen eligibility or grace.
		t.InactiveAt, t.ExpiresAt = t.InactiveAt.UTC(), t.ExpiresAt.UTC()
		t.CreatedAt, t.CleanupAfter = t.CreatedAt.UTC(), t.CleanupAfter.UTC()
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

// Registered completion replays issue no write grant. Their frozen exclusion
// preserves bytes, so only an unregistered sealed declaration expires here.
func checkDatasetRegistrationAvailable(ctx context.Context, db rowQuerier, project, upload string) error {
	return checkDatasetDeclarationAvailable(ctx, db, project, upload, false)
}

func checkDatasetDeclarationAvailable(ctx context.Context, db rowQuerier, project, upload string, writing bool) error {
	var removed, sealed bool
	if err := db.QueryRow(ctx, `SELECT
        EXISTS(SELECT 1 FROM datasets d JOIN dataset_tombstones t ON t.dataset_id=d.id WHERE d.project_id=$1 AND d.upload_id=$2),
        EXISTS(SELECT 1 FROM dataset_uploads u JOIN dataset_orphan_upload_tombstones t ON t.upload_id=u.id
            WHERE u.project_id=$1 AND u.id=$2 AND ($3 OR t.protected_version IS NULL))`, project, upload, writing).Scan(&removed, &sealed); err != nil {
		return err
	}
	if removed {
		return ErrDatasetRemoved
	}
	if sealed {
		return ErrDatasetUploadExpired
	}
	return nil
}

func datasetUploadSealed(err error) bool {
	var databaseError *pgconn.PgError
	return errors.As(err, &databaseError) && databaseError.ConstraintName == "dataset_upload_open"
}
