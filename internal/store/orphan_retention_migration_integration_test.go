//go:build integration

package store

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
)

func rollbackOrphanRetention(t *testing.T, ctx context.Context, tx pgx.Tx) {
	t.Helper()
	rollbackOrphanCleanup(t, ctx, tx)
	down, err := os.ReadFile("../../migrations/0027_orphan_retention.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM schema_migrations WHERE name='0027_orphan_retention.up.sql'"); err != nil {
		t.Fatal(err)
	}
}

func TestOrphanRetentionMigrationPreservesLiveAuthorityAndSealedVersions(t *testing.T) {
	pool, id, request := uploadFixture(t)
	ctx := context.Background()
	before, err := CreateUpload(ctx, pool, id, request)
	if err != nil || before.Upload == nil {
		t.Fatal(before, err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	rollbackOrphanRetention(t, ctx, tx)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	after, err := CreateUpload(ctx, pool, id, request)
	if err != nil || after.Upload == nil || *after.Upload != *before.Upload || !after.LeaseExpiresAt.Equal(before.LeaseExpiresAt) || !after.PhaseDeadline.Equal(before.PhaseDeadline) {
		t.Fatal("migration changed live upload authority", after, err)
	}
	finishMultipartRetentionAttempt(t, pool, id, request, "OUTPUT_INVALID", "25 hours")
	sealed, err := TombstoneOrphanUploads(ctx, pool, before.Upload.ProjectID, 1)
	if err != nil || len(sealed) != 1 {
		t.Fatal(sealed, err)
	}
	versions, err := TombstoneOrphanVersions(ctx, pool, before.Upload.UploadID, []string{"durable-version"})
	if err != nil || len(versions) != 1 {
		t.Fatal(versions, err)
	}
	down, err := os.ReadFile("../../migrations/0027_orphan_retention.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, string(down)); err == nil {
		rollback(tx)
		t.Fatal("downgrade erased exact cleanup authority")
	}
	rollback(tx)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var saved OrphanUploadTombstone
	if err := pool.QueryRow(ctx, `SELECT t.upload_id::text,u.object_key,COALESCE(t.protected_version,''),t.retention_seconds,t.inactive_at,t.expires_at,t.created_at
        FROM orphan_upload_tombstones t JOIN artifact_uploads u USING(upload_id)`).Scan(&saved.UploadID, &saved.ObjectKey, &saved.ProtectedVersion, &saved.RetentionSeconds, &saved.InactiveAt, &saved.ExpiresAt, &saved.CreatedAt); err != nil {
		t.Fatal(err)
	}
	// Migration preserves instants independently of raw decoder zones. The store
	// response's UTC representation is verified by the dedicated timestamp gate.
	want := sealed[0]
	if saved.UploadID != want.UploadID || saved.ObjectKey != want.ObjectKey || saved.ProtectedVersion != want.ProtectedVersion || saved.RetentionSeconds != want.RetentionSeconds || !saved.InactiveAt.Equal(want.InactiveAt) || !saved.ExpiresAt.Equal(want.ExpiresAt) || !saved.CreatedAt.Equal(want.CreatedAt) {
		t.Fatal("migration replay lost sealed authority", saved, err)
	}
	var version string
	if err := pool.QueryRow(ctx, "SELECT object_version FROM orphan_version_tombstones").Scan(&version); err != nil || version != "durable-version" {
		t.Fatal("migration replay lost exact version", version, err)
	}
}
