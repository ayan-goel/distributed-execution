//go:build integration

package store

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
)

func rollbackDatasetRemoval(t *testing.T, ctx context.Context, tx pgx.Tx) {
	t.Helper()
	rollbackDatasetOrphanRetention(t, ctx, tx)
	down, err := os.ReadFile("../../migrations/0029_dataset_removal.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM schema_migrations WHERE name='0029_dataset_removal.up.sql'"); err != nil {
		t.Fatal(err)
	}
}

func TestDatasetRemovalMigrationPreservesRegistrationAndRefusesEvidenceLoss(t *testing.T) {
	pool, p, dataset, _, _ := datasetRemovalFixture(t)
	ctx := context.Background()
	snapshot := func() string {
		t.Helper()
		var value string
		if err := pool.QueryRow(ctx, `SELECT jsonb_build_object('dataset',to_jsonb(d),'upload',to_jsonb(u))::text
            FROM datasets d JOIN dataset_uploads u ON u.id=d.upload_id WHERE d.id=$1`, dataset.ID).Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	before := snapshot()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	rollbackDatasetRemoval(t, ctx, tx)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, pool); err != nil || snapshot() != before {
		t.Fatal("migration changed immutable registration", err)
	}
	if _, err := RequestDatasetRemoval(ctx, pool, p, dataset.ID); err != nil {
		t.Fatal(err)
	}
	down, err := os.ReadFile("../../migrations/0029_dataset_removal.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(down)); err == nil {
		t.Fatal("downgrade lost explicit removal and cleanup identity")
	}
	for _, query := range []string{"DELETE FROM dataset_tombstones", "UPDATE dataset_tombstones SET removed_at=clock_timestamp()", "UPDATE dataset_tombstones SET deleted_at='infinity'"} {
		if _, err := pool.Exec(ctx, query); err == nil {
			t.Fatal("invalid removal mutation accepted", query)
		}
	}
	if snapshot() != before {
		t.Fatal("removal changed immutable dataset identity")
	}
}
