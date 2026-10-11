//go:build integration

package store

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func rollbackJobTerminalClock(t *testing.T, ctx context.Context, tx pgx.Tx) {
	t.Helper()
	rollbackMetadataRetentionSeals(t, ctx, tx)
	down, err := os.ReadFile("../../migrations/0032_job_terminal_clock.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM schema_migrations WHERE name='0032_job_terminal_clock.up.sql'"); err != nil {
		t.Fatal(err)
	}
}

func TestJobTerminalClockMigrationProtectsAmbiguousHistoryAndPreservesLiveAuthority(t *testing.T) {
	pool, id, r := completedOutputFixture(t)
	ctx := context.Background()
	var before string
	const authority = `SELECT jsonb_build_object('job',to_jsonb(j)-'terminal_at','attempt',to_jsonb(a),'reservation',to_jsonb(r))::text
     FROM jobs j JOIN attempts a ON a.id=j.current_attempt_id JOIN reservations r ON r.attempt_id=a.id WHERE j.id=$1`
	if err := pool.QueryRow(ctx, authority, r.Authority.JobID).Scan(&before); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	rollbackJobTerminalClock(t, ctx, tx)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	// Simulate a legacy direct terminal write without a matching terminal
	// event. Old admission evidence cannot prove its actual completion time.
	job, hash := admittedExample(t)
	terminal, err := SubmitJob(ctx, pool, uuid.NewString(), hash, job)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE jobs SET state='CANCELLED',cancel_requested=true,created_at=clock_timestamp()-interval '200 days' WHERE id=$1`, terminal.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM job_events WHERE job_id=$1", terminal.ID); err != nil {
		t.Fatal(err)
	}
	future, err := SubmitJob(ctx, pool, uuid.NewString(), hash, job)
	if err != nil {
		t.Fatal(err)
	}
	var futureEvidence time.Time
	if err := pool.QueryRow(ctx, "UPDATE jobs SET state='CANCELLED',cancel_requested=true,created_at=clock_timestamp()+interval '1 day' WHERE id=$1 RETURNING created_at", future.ID).Scan(&futureEvidence); err != nil {
		t.Fatal(err)
	}
	var upgradeStart time.Time
	if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&upgradeStart); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	finished := jobTerminalClock(t, pool, terminal.ID)
	if finished == nil || finished.Before(upgradeStart) {
		t.Fatal("ambiguous legacy job expired from admission age", finished)
	}
	futureClock := jobTerminalClock(t, pool, future.ID)
	if futureClock == nil || futureClock.Before(futureEvidence) {
		t.Fatal("migration discarded later evidence", futureClock)
	}
	var after string
	if err := pool.QueryRow(ctx, authority, r.Authority.JobID).Scan(&after); err != nil || after != before {
		t.Fatal("upgrade changed live authority", err)
	}
	if jobTerminalClock(t, pool, r.Authority.JobID) != nil {
		t.Fatal("upgrade terminalized active job")
	}
	if _, err := CompleteAttempt(ctx, pool, id, r); err != nil {
		t.Fatal(err)
	}
	if jobTerminalClock(t, pool, r.Authority.JobID) == nil {
		t.Fatal("upgraded active job missed successful terminal clock")
	}
}
