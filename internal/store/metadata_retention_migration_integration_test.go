//go:build integration

package store

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
)

func rollbackMetadataRetentionSeals(t *testing.T, ctx context.Context, tx pgx.Tx) {
	t.Helper()
	rollbackMetadataCompaction(t, ctx, tx)
	down, err := os.ReadFile("../../migrations/0033_metadata_retention_seals.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM schema_migrations WHERE name='0033_metadata_retention_seals.up.sql'"); err != nil {
		t.Fatal(err)
	}
}
