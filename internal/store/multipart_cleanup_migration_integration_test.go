//go:build integration

package store

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
)

func rollbackMultipartCleanup(t *testing.T, ctx context.Context, tx pgx.Tx) {
	t.Helper()
	rollbackOrphanRetention(t, ctx, tx)
	down, err := os.ReadFile("../../migrations/0026_multipart_cleanup.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM schema_migrations WHERE name='0026_multipart_cleanup.up.sql'"); err != nil {
		t.Fatal(err)
	}
}

func TestMultipartCleanupMigrationPreservesTombstoneAndRefusesProgressLoss(t *testing.T) {
	pool, id, request, upload := multipartRetentionFixture(t, true)
	ctx := context.Background()
	finishMultipartRetentionAttempt(t, pool, id, request, "OUTPUT_INVALID", "25 hours")
	if _, err := TombstoneAbandonedMultipartUploads(ctx, pool, upload.ProjectID, 1); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	rollbackMultipartCleanup(t, ctx, tx)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if err := seedMultipartCleanup(ctx, pool, upload.UploadID, upload.BackendUploadID); err != nil {
		t.Fatal(err)
	}
	down, err := os.ReadFile("../../migrations/0026_multipart_cleanup.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, string(down)); err == nil {
		rollback(tx)
		t.Fatal("downgrade erased pending progress")
	}
	rollback(tx)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var bound string
	if err := pool.QueryRow(ctx, "SELECT backend_upload_id FROM multipart_cleanup_aborts WHERE upload_id=$1", upload.UploadID).Scan(&bound); err != nil || bound != upload.BackendUploadID {
		t.Fatal("migration lost exact pending identity", bound, err)
	}
}
