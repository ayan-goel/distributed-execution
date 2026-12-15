//go:build integration

package store

import (
	"context"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func rollbackLifecycleCounters(t *testing.T, ctx context.Context, tx pgx.Tx) {
	t.Helper()
	rollbackGPUs(t, ctx, tx)
	down, err := os.ReadFile("../../migrations/0035_lifecycle_counters.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM schema_migrations WHERE name='0035_lifecycle_counters.up.sql'"); err != nil {
		t.Fatal(err)
	}
}

func TestLifecycleCounterUpgradePreservesLiveAndTerminalAuthority(t *testing.T) {
	pool, worker, request := completedOutputFixture(t)
	ctx := context.Background()
	if _, err := CompleteAttempt(ctx, pool, worker, request); err != nil {
		t.Fatal(err)
	}
	queueAcquisitionJob(t, pool, nil)
	acquisition := AcquisitionRequest{SessionID: request.Authority.SessionID, RequestID: uuid.NewString()}
	active, err := AcquireWork(ctx, pool, worker, acquisition, AcquisitionPolicy{})
	if err != nil || active.Assignment == nil {
		t.Fatal(active, err)
	}
	const snapshot = `SELECT jsonb_build_object('jobs',(SELECT jsonb_agg(to_jsonb(j) ORDER BY id) FROM jobs j),
        'attempts',(SELECT jsonb_agg(to_jsonb(a) ORDER BY id) FROM attempts a),
        'completions',(SELECT jsonb_agg(to_jsonb(c) ORDER BY attempt_id) FROM attempt_completions c),
        'reservations',(SELECT jsonb_agg(to_jsonb(r) ORDER BY attempt_id) FROM reservations r))`
	var before, after []byte
	if err := pool.QueryRow(ctx, snapshot).Scan(&before); err != nil {
		t.Fatal(err)
	}
	epoch := lifecycleCounts(t, pool).LifecycleSince
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	rollbackLifecycleCounters(t, ctx, tx)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, snapshot).Scan(&after); err != nil || string(before) != string(after) {
		t.Fatal("upgrade changed execution evidence", err)
	}
	s := lifecycleCounts(t, pool)
	if len(s.Finished)+len(s.Retries)+len(s.LeaseExpirations) != 0 || !s.LifecycleSince.After(epoch) {
		t.Fatal("upgrade claimed historical counts or retained old epoch", s)
	}
	if replay, err := CompleteAttempt(ctx, pool, worker, request); err != nil || replay.Decision != "ACCEPTED" {
		t.Fatal(replay, err)
	}
	if replay, err := AcquireWork(ctx, pool, worker, acquisition, AcquisitionPolicy{}); err != nil || replay.Assignment == nil || replay.Assignment.Authority != active.Assignment.Authority {
		t.Fatal("upgrade lost active replay", replay, err)
	}
	if after := lifecycleCounts(t, pool); len(after.Finished) != 0 {
		t.Fatal("historical replay backfilled counters", after)
	}
}

func TestLifecycleCounterStorageBoundsAndUncommittedSnapshot(t *testing.T) {
	pool, _, _ := readyAcquisitionWorker(t)
	ctx := context.Background()
	for _, args := range [][]any{
		{"private-project", "WORKER_LOST", 1}, {"attempt_finished", "private-reason", 1},
		{"retry_scheduled", "NONE", 1}, {"lease_expired", "TRANSFER_FAILED", 1},
		{"attempt_finished", "NONE", -1},
	} {
		if _, err := pool.Exec(ctx, "INSERT INTO platform_lifecycle_counters(kind,reason,value) VALUES($1,$2,$3)", args...); err == nil {
			t.Fatal("unbounded/invalid counter accepted", args)
		}
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "INSERT INTO platform_lifecycle_counters VALUES('attempt_finished','NONE',1)"); err != nil {
		t.Fatal(err)
	}
	if s := lifecycleCounts(t, pool); len(s.Finished) != 0 {
		t.Fatal("scrape exposed uncommitted counter", s)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if s := lifecycleCounts(t, pool); s.Finished["NONE"] != 1 {
		t.Fatal("committed counter missing", s)
	}
}
