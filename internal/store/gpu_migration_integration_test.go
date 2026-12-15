//go:build integration

package store

import (
	"context"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// rollbackGPUs is the newest link in the migration rollback chain. Older
// rollback helpers call it first so the history never has a gap.
func rollbackGPUs(t *testing.T, ctx context.Context, tx pgx.Tx) {
	t.Helper()
	down, err := os.ReadFile("../../migrations/0036_gpus.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM schema_migrations WHERE name='0036_gpus.up.sql'"); err != nil {
		t.Fatal(err)
	}
}

func TestGPUMigrationUpgradePreservesCPUAuthority(t *testing.T) {
	pool, worker, registration := readyAcquisitionWorker(t)
	ctx := context.Background()
	queueAcquisitionJob(t, pool, nil)
	acquisition := AcquisitionRequest{SessionID: registration.SessionID, RequestID: uuid.NewString()}
	active, err := AcquireWork(ctx, pool, worker, acquisition, AcquisitionPolicy{})
	if err != nil || active.Assignment == nil {
		t.Fatal(active, err)
	}
	const snapshot = `SELECT jsonb_build_object('jobs',(SELECT jsonb_agg(to_jsonb(j) ORDER BY id) FROM jobs j),
        'attempts',(SELECT jsonb_agg(to_jsonb(a) ORDER BY id) FROM attempts a),
        'reservations',(SELECT jsonb_agg(to_jsonb(r) ORDER BY attempt_id) FROM reservations r),
        'workers',(SELECT jsonb_agg(to_jsonb(w) ORDER BY id) FROM workers w))`
	var before, after []byte
	if err := pool.QueryRow(ctx, snapshot).Scan(&before); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	rollbackGPUs(t, ctx, tx)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var exists bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass('reservation_gpus') IS NOT NULL").Scan(&exists); err != nil || exists {
		t.Fatal("downgrade retained GPU tables", exists, err)
	}
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, snapshot).Scan(&after); err != nil || string(before) != string(after) {
		t.Fatal("GPU upgrade changed CPU execution evidence", err)
	}
	// The CPU assignment replays unchanged and still carries no devices.
	replay, err := AcquireWork(ctx, pool, worker, acquisition, AcquisitionPolicy{})
	if err != nil || replay.Assignment == nil || replay.Assignment.Authority != active.Assignment.Authority || replay.Assignment.GPUDeviceUUIDs != nil {
		t.Fatal("upgrade changed active CPU replay", replay, err)
	}
}
