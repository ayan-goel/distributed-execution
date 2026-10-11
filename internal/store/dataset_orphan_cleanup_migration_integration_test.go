//go:build integration

package store

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
)

func rollbackDatasetOrphanCleanup(t *testing.T, ctx context.Context, tx pgx.Tx) {
	t.Helper()
	rollbackJobTerminalClock(t, ctx, tx)
	down, err := os.ReadFile("../../migrations/0031_dataset_orphan_cleanup.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM schema_migrations WHERE name='0031_dataset_orphan_cleanup.up.sql'"); err != nil {
		t.Fatal(err)
	}
}

func TestDatasetOrphanCleanupMigrationPreservesSealsAndRefusesProgressLoss(t *testing.T) {
	pool, dataset, sealed := datasetOrphanCleanupFixture(t)
	ctx := context.Background()
	var before string
	if err := pool.QueryRow(ctx, "SELECT to_jsonb(t)::text FROM dataset_orphan_upload_tombstones t").Scan(&before); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	rollbackDatasetOrphanCleanup(t, ctx, tx)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var after string
	if err := pool.QueryRow(ctx, "SELECT to_jsonb(t)::text FROM dataset_orphan_upload_tombstones t").Scan(&after); err != nil || before != after {
		t.Fatal("upgrade changed frozen exclusion/grace", err)
	}
	insert := "INSERT INTO dataset_orphan_version_tombstones(upload_id,object_version) VALUES($1,$2)"
	if _, err := pool.Exec(ctx, insert, sealed.UploadID, "before-grace"); err == nil {
		t.Fatal("direct writer bypassed post-seal grace")
	}
	ageDatasetOrphanCleanupFixture(t, pool)
	if _, err := pool.Exec(ctx, insert, sealed.UploadID, dataset.Object.Version); err == nil {
		t.Fatal("direct writer targeted frozen registered version")
	}
	if _, err := pool.Exec(ctx, insert, sealed.UploadID, "pending"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO dataset_orphan_cleanup_scans(upload_id) VALUES($1)", sealed.UploadID); err != nil {
		t.Fatal(err)
	}
	down, err := os.ReadFile("../../migrations/0031_dataset_orphan_cleanup.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(down)); err == nil {
		t.Fatal("downgrade erased dataset discovery/deletion authority")
	}
	for _, query := range []string{"DELETE FROM dataset_orphan_cleanup_scans", "UPDATE dataset_orphan_cleanup_scans SET revision=-1", "UPDATE dataset_orphan_cleanup_scans SET next_scan_at='infinity'", "DELETE FROM dataset_orphan_version_tombstones", "UPDATE dataset_orphan_version_tombstones SET object_version='changed'", "UPDATE dataset_orphan_version_tombstones SET deleted_at='infinity'"} {
		if _, err := pool.Exec(ctx, query); err == nil {
			t.Fatal("invalid dataset progress mutation accepted", query)
		}
	}
}
