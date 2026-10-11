package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrArtifactExpired = errors.New("artifact retention has expired")

// CheckArtifactAvailability gates grants using durable tombstones, including
// pending deletion. It must be repeated after signing, which can wait on I/O.
func CheckArtifactAvailability(ctx context.Context, pool *pgxpool.Pool, projectID string, artifactIDs []string) error {
	// Bound each check to one public response page to keep database work bounded.
	if !canonicalUUID(projectID) || len(artifactIDs) > MaxLogPageSize {
		return ErrInvalid
	}
	seen := make(map[string]bool, len(artifactIDs))
	for _, id := range artifactIDs {
		if !canonicalUUID(id) || seen[id] {
			return ErrInvalid
		}
		seen[id] = true
	}
	if len(artifactIDs) == 0 {
		return nil
	}
	var found, expired int
	err := pool.QueryRow(ctx, `SELECT count(*),count(t.artifact_id)
		FROM artifacts a JOIN artifact_uploads u ON u.upload_id=a.upload_id
		LEFT JOIN artifact_tombstones t ON t.artifact_id=a.id
		WHERE u.project_id=$1 AND a.id=ANY($2::uuid[])`, projectID, artifactIDs).Scan(&found, &expired)
	if err != nil {
		return err
	}
	// Check ownership first so mixed requests cannot disclose foreign expiration.
	if found != len(artifactIDs) {
		return ErrNotFound
	}
	if expired > 0 {
		return ErrArtifactExpired
	}
	return nil
}
