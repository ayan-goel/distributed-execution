package store

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ListRetentionProjects includes disabled projects: disabling admission must not
// strand previously committed cleanup work. The caller wraps this stable cursor.
func ListRetentionProjects(ctx context.Context, pool *pgxpool.Pool, after string, limit int) ([]string, error) {
	if after != "" && !canonicalUUID(after) || limit < 1 || limit > MaxRetentionBatch {
		return nil, ErrInvalid
	}
	var cursor any
	if after != "" {
		cursor = after
	}
	rows, err := pool.Query(ctx, `SELECT id::text FROM projects
		WHERE id > COALESCE($1::uuid,'00000000-0000-0000-0000-000000000000'::uuid)
		ORDER BY id LIMIT $2`, cursor, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	projects := make([]string, 0, limit)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		projects = append(projects, id)
	}
	return projects, rows.Err()
}
