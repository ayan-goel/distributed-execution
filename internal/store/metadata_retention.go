package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrMetadataExpired = errors.New("job metadata retention has expired")

// Submission identities remain retained indefinitely. Payloads have at least
// this terminal retry horizon, even when the project configures a shorter period.
const MetadataRetryHorizonSeconds int64 = 86400

type MetadataRetentionSeal struct {
	ScopeID          string
	ScopeKind        string
	ProjectID        string
	JobID            *string
	SweepID          *string
	RetentionSeconds int64
	ExpiresAt        time.Time
	CreatedAt        time.Time
}

// SealJobMetadataExpiry freezes one standalone job or its entire sweep. It does
// not reclaim payloads yet; a durable seal fences new retries before compaction.
// The caller must be a trusted maintenance/operator action for projectID.
func SealJobMetadataExpiry(ctx context.Context, pool *pgxpool.Pool, projectID, jobID string) (MetadataRetentionSeal, error) {
	if !canonicalUUID(projectID) || !canonicalUUID(jobID) {
		return MetadataRetentionSeal{}, ErrInvalid
	}
	tx, err := beginTransition(ctx, pool)
	if err != nil {
		return MetadataRetentionSeal{}, err
	}
	defer rollback(tx)
	var scope string
	var sweep *string
	err = tx.QueryRow(ctx, "SELECT coalesce(sweep_id,id)::text,sweep_id::text FROM jobs WHERE id=$1 AND project_id=$2", jobID, projectID).Scan(&scope, &sweep)
	if errors.Is(err, pgx.ErrNoRows) {
		return MetadataRetentionSeal{}, ErrNotFound
	}
	if err != nil {
		return MetadataRetentionSeal{}, err
	}
	var result MetadataRetentionSeal
	kind := "JOB"
	if sweep != nil {
		kind = "SWEEP"
	}
	const readSeal = `SELECT scope_id::text,scope_kind,project_id::text,job_id::text,sweep_id::text,retention_seconds,expires_at,created_at
		FROM metadata_retention_tombstones WHERE scope_id=$1 AND project_id=$2 AND scope_kind=$3`
	scan := func(row pgx.Row) error {
		if err := row.Scan(&result.ScopeID, &result.ScopeKind, &result.ProjectID, &result.JobID, &result.SweepID, &result.RetentionSeconds, &result.ExpiresAt, &result.CreatedAt); err != nil {
			return err
		}
		// Fresh and replayed seals expose the same UTC clocks without rewriting history.
		result.ExpiresAt, result.CreatedAt = result.ExpiresAt.UTC(), result.CreatedAt.UTC()
		return nil
	}
	if err := scan(tx.QueryRow(ctx, readSeal, scope, projectID, kind)); err == nil {
		return result, nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return MetadataRetentionSeal{}, err
	}
	var standalone *string
	if sweep == nil {
		standalone = &jobID
	}
	// The insertion trigger rechecks terminal age, the locked project policy,
	// full sweep membership, and completed artifact obligations using database time.
	if _, err := tx.Exec(ctx, `INSERT INTO metadata_retention_tombstones(scope_id,project_id,job_id,sweep_id)
		VALUES($1,$2,$3,$4)`, scope, projectID, standalone, sweep); err != nil {
		return MetadataRetentionSeal{}, metadataSealError(err)
	}
	if err := scan(tx.QueryRow(ctx, readSeal, scope, projectID, kind)); err != nil {
		return MetadataRetentionSeal{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return MetadataRetentionSeal{}, err
	}
	return result, nil
}

func metadataSealError(err error) error {
	var databaseError *pgconn.PgError
	if errors.As(err, &databaseError) && databaseError.Code == "23514" {
		return ErrConflict
	}
	return err
}
