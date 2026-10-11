//go:build integration

package store

import (
	"context"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func rollbackMetadataCompaction(t *testing.T, ctx context.Context, tx pgx.Tx) {
	t.Helper()
	rollbackLifecycleCounters(t, ctx, tx)
	down, err := os.ReadFile("../../migrations/0034_metadata_compaction.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM schema_migrations WHERE name='0034_metadata_compaction.up.sql'"); err != nil {
		t.Fatal(err)
	}
}

func TestMetadataCompactionUpgradePreservesLiveAuthorityAndTerminalEvidence(t *testing.T) {
	pool, worker, session, source := failedSweepFixture(t)
	ctx := context.Background()
	queued := queueAcquisitionJob(t, pool, nil)
	request := AcquisitionRequest{SessionID: session.SessionID, RequestID: uuid.NewString()}
	acquired, err := AcquireWork(ctx, pool, worker, request, AcquisitionPolicy{})
	if err != nil || acquired.Assignment == nil || acquired.Assignment.Authority.JobID != queued.ID {
		t.Fatal("fixture did not establish live authority", acquired, err)
	}
	const snapshot = `SELECT jsonb_build_object('jobs',(SELECT jsonb_agg(to_jsonb(j) ORDER BY id) FROM jobs j),
		'attempts',(SELECT jsonb_agg(to_jsonb(a) ORDER BY id) FROM attempts a),
		'completions',(SELECT jsonb_agg(to_jsonb(c) ORDER BY attempt_id) FROM attempt_completions c),
		'inputs',(SELECT jsonb_agg(to_jsonb(i) ORDER BY job_id,position) FROM job_inputs i),
		'reservations',(SELECT jsonb_agg(to_jsonb(r) ORDER BY attempt_id) FROM reservations r))`
	var before, after []byte
	if err := pool.QueryRow(ctx, snapshot).Scan(&before); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	rollbackMetadataCompaction(t, ctx, tx)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal("populated schema-33 upgrade failed", err)
	}
	if err := pool.QueryRow(ctx, snapshot).Scan(&after); err != nil || string(before) != string(after) {
		t.Fatal("upgrade changed execution, inputs, or terminal evidence", err)
	}
	if replay, err := AcquireWork(ctx, pool, worker, request, AcquisitionPolicy{}); err != nil || replay.Assignment == nil || replay.Assignment.Authority != acquired.Assignment.Authority {
		t.Fatal("upgraded active assignment could not recover", replay, err)
	}
	if page, err := GetSweep(ctx, pool, source.ProjectID, source.ID, -1, 100); err != nil || len(page.Children) != 4 {
		t.Fatal("upgrade hid unexpired terminal results", page, err)
	}
}

func TestMetadataCompactionDowngradeRefusesPartialClearingWithoutReceipt(t *testing.T) {
	pool, _, completion, project := metadataCompactionFixture(t, 0)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, "UPDATE jobs SET spec='{}' WHERE id=$1", completion.Authority.JobID); err != nil {
		t.Fatal(err)
	}
	var receipts int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM metadata_compacted_jobs").Scan(&receipts); err != nil || receipts != 0 {
		t.Fatal("fixture did not establish partial direct clearing", receipts, err)
	}
	down, err := os.ReadFile("../../migrations/0034_metadata_compaction.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(down)); err == nil {
		t.Fatal("downgrade forgot partial reclamation without a receipt")
	}
	if result, err := CompactJobMetadata(ctx, pool, project, completion.Authority.JobID); err != nil || !result.ScopeDone {
		t.Fatal("partial direct clearing could not finish safely", result, err)
	}
	for _, sql := range []string{
		"DELETE FROM metadata_compacted_jobs",
		"UPDATE metadata_compacted_jobs SET created_at=clock_timestamp()",
		"DELETE FROM metadata_compactions",
		"UPDATE metadata_compactions SET created_at=clock_timestamp()",
	} {
		if _, err := pool.Exec(ctx, sql); err == nil {
			t.Fatal("compaction receipt was mutable", sql)
		}
	}
}
