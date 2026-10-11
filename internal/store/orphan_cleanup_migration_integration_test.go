//go:build integration

package store

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
)

func rollbackOrphanCleanup(t *testing.T, ctx context.Context, tx pgx.Tx) {
	t.Helper()
	rollbackDatasetRemoval(t, ctx, tx)
	down, err := os.ReadFile("../../migrations/0028_orphan_cleanup.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM schema_migrations WHERE name='0028_orphan_cleanup.up.sql'"); err != nil {
		t.Fatal(err)
	}
}

func TestOrphanCleanupMigrationPreservesAuthorityAndRefusesProgressLoss(t *testing.T) {
	pool, request, sealed := orphanCleanupFixture(t, true)
	ctx := context.Background()
	if _, err := TombstoneOrphanVersions(ctx, pool, request.UploadID, []string{"pending-before-upgrade"}); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	rollbackOrphanCleanup(t, ctx, tx)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if err := seedOrphanCleanup(ctx, pool, request.UploadID); err != nil {
		t.Fatal(err)
	}
	down, err := os.ReadFile("../../migrations/0028_orphan_cleanup.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, string(down)); err == nil {
		rollback(tx)
		t.Fatal("downgrade erased durable discovery")
	}
	rollback(tx)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var protected, version string
	if err := pool.QueryRow(ctx, `SELECT t.protected_version,v.object_version FROM orphan_upload_tombstones t
        JOIN orphan_version_tombstones v USING(upload_id) WHERE t.upload_id=$1`, request.UploadID).Scan(&protected, &version); err != nil || protected != sealed.ProtectedVersion || version != "pending-before-upgrade" {
		t.Fatal("migration lost version authority", protected, version, err)
	}
	for _, query := range []string{"DELETE FROM orphan_cleanup_scans", "UPDATE orphan_cleanup_scans SET revision=-1", "UPDATE orphan_cleanup_scans SET next_scan_at='infinity'"} {
		if _, err := pool.Exec(ctx, query); err == nil {
			t.Fatal("invalid progress mutation accepted", query)
		}
	}
}
