//go:build integration

package store

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
)

func rollbackMultipartRetention(t *testing.T, ctx context.Context, tx pgx.Tx) {
	t.Helper()
	rollbackMultipartCleanup(t, ctx, tx)
	down, err := os.ReadFile("../../migrations/0025_multipart_retention.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM schema_migrations WHERE name='0025_multipart_retention.up.sql'"); err != nil {
		t.Fatal(err)
	}
}

func TestMultipartRetentionMigrationPreservesActiveBindingAndAuthority(t *testing.T) {
	pool, id, request, before := multipartRetentionFixture(t, true)
	ctx := context.Background()
	initial, err := CreateUpload(ctx, pool, id, request)
	if err != nil || initial.Upload == nil {
		t.Fatal(initial, err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	rollbackMultipartRetention(t, ctx, tx)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	after, err := CreateUpload(ctx, pool, id, request)
	if err != nil || after.Upload == nil || *after.Upload != before || !after.LeaseExpiresAt.Equal(initial.LeaseExpiresAt) || !after.PhaseDeadline.Equal(initial.PhaseDeadline) {
		t.Fatal("upgrade changed multipart identity or live authority", after, err)
	}
	finishMultipartRetentionAttempt(t, pool, id, request, "OUTPUT_INVALID", "25 hours")
	created, err := TombstoneAbandonedMultipartUploads(ctx, pool, before.ProjectID, 1)
	if err != nil || len(created) != 1 {
		t.Fatal(created, err)
	}
	down, err := os.ReadFile("../../migrations/0025_multipart_retention.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, string(down)); err == nil {
		rollback(tx)
		t.Fatal("downgrade erased durable multipart cleanup")
	}
	rollback(tx)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var retained MultipartCleanupTombstone
	if err := pool.QueryRow(ctx, `SELECT t.upload_id::text,u.object_key,m.initialization_id::text,COALESCE(t.backend_upload_id,''),
        t.retention_seconds,t.inactive_at,t.expires_at,t.created_at
        FROM multipart_cleanup_tombstones t JOIN artifact_uploads u USING(upload_id)
        JOIN artifact_multipart_uploads m USING(upload_id)`).Scan(&retained.UploadID, &retained.ObjectKey, &retained.InitializationID, &retained.BackendUploadID,
		&retained.RetentionSeconds, &retained.InactiveAt, &retained.ExpiresAt, &retained.CreatedAt); err != nil {
		t.Fatal(err)
	}
	// Raw database decoding may use a local zone; migration preserves instants,
	// while the public store response separately guarantees UTC representation.
	want := created[0]
	if retained.UploadID != want.UploadID || retained.ObjectKey != want.ObjectKey || retained.InitializationID != want.InitializationID || retained.BackendUploadID != want.BackendUploadID || retained.RetentionSeconds != want.RetentionSeconds || !retained.InactiveAt.Equal(want.InactiveAt) || !retained.ExpiresAt.Equal(want.ExpiresAt) || !retained.CreatedAt.Equal(want.CreatedAt) {
		t.Fatal("cleanup identity changed across migration replay", retained, err)
	}
}
