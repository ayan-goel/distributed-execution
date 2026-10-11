//go:build integration

package store

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
)

func rollbackDatasetOrphanRetention(t *testing.T, ctx context.Context, tx pgx.Tx) {
	t.Helper()
	rollbackDatasetOrphanCleanup(t, ctx, tx)
	down, err := os.ReadFile("../../migrations/0030_dataset_orphan_retention.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM schema_migrations WHERE name='0030_dataset_orphan_retention.up.sql'"); err != nil {
		t.Fatal(err)
	}
}

func TestDatasetOrphanRetentionMigrationPreservesRegistrationsAndFrozenEvidence(t *testing.T) {
	pool, p, dataset, _, _ := datasetRemovalFixture(t)
	ctx := context.Background()
	ageDatasetUploadFixture(t, pool)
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
	rollbackDatasetOrphanRetention(t, ctx, tx)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, pool); err != nil || snapshot() != before {
		t.Fatal("upgrade changed immutable dataset identity", err)
	}
	sealed, err := TombstoneDatasetOrphanUploads(ctx, pool, p.ProjectID, 1)
	if err != nil || len(sealed) != 1 || sealed[0].ProtectedVersion != dataset.Object.Version {
		t.Fatal("upgrade did not preserve registered exclusion", sealed, err)
	}
	down, err := os.ReadFile("../../migrations/0030_dataset_orphan_retention.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(down)); err == nil {
		t.Fatal("downgrade erased frozen exclusion")
	}
	for _, query := range []string{"DELETE FROM dataset_orphan_upload_tombstones", "UPDATE dataset_orphan_upload_tombstones SET protected_version='changed'", "UPDATE dataset_orphan_upload_tombstones SET cleanup_after=created_at"} {
		if _, err := pool.Exec(ctx, query); err == nil {
			t.Fatal("sealed cleanup authority changed", query)
		}
	}
	if snapshot() != before {
		t.Fatal("sealing changed registered dataset bytes or identity")
	}
}
