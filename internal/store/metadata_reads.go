package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Use the typed job/sweep references rather than an unqualified UUID. Both
// namespaces can contain the same identity without sharing expiry authority.
const metadataExpiredJobSQL = `EXISTS(SELECT 1 FROM metadata_retention_tombstones mt WHERE mt.job_id=j.id OR mt.sweep_id=j.sweep_id)`

func checkMetadataRead(row pgx.Row) error {
	var expired bool
	if err := row.Scan(&expired); errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	} else if err != nil {
		return err
	}
	if expired {
		return ErrMetadataExpired
	}
	return nil
}

func checkJobMetadata(ctx context.Context, q rowQuerier, projectID, jobID string) error {
	// Project ownership precedes the expiry response, including empty histories.
	return checkMetadataRead(q.QueryRow(ctx, `SELECT `+metadataExpiredJobSQL+`
		FROM jobs j WHERE j.id=$1 AND j.project_id=$2`, jobID, projectID))
}

func checkAttemptMetadata(ctx context.Context, q rowQuerier, projectID, attemptID string) error {
	return checkMetadataRead(q.QueryRow(ctx, `SELECT `+metadataExpiredJobSQL+`
		FROM attempts a JOIN jobs j ON j.id=a.job_id WHERE a.id=$1 AND j.project_id=$2`, attemptID, projectID))
}

// CheckJobMetadataAvailability is repeated after download signing, which can
// wait on external I/O. It suppresses grants if expiry committed during that wait.
func CheckJobMetadataAvailability(ctx context.Context, pool *pgxpool.Pool, projectID, jobID string) error {
	if !canonicalUUID(projectID) || !canonicalUUID(jobID) {
		return ErrInvalid
	}
	return checkJobMetadata(ctx, pool, projectID, jobID)
}

func CheckAttemptMetadataAvailability(ctx context.Context, pool *pgxpool.Pool, projectID, attemptID string) error {
	if !canonicalUUID(projectID) || !canonicalUUID(attemptID) {
		return ErrInvalid
	}
	return checkAttemptMetadata(ctx, pool, projectID, attemptID)
}
