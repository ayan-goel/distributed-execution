//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func seedServerMetadataJob(t *testing.T, pool *pgxpool.Pool, terminal bool) store.JobRecord {
	t.Helper()
	file, err := os.Open("../../schema/examples/job.yaml")
	if err != nil {
		t.Fatal(err)
	}
	job, err := spec.DecodeJob(file)
	_ = file.Close()
	if err != nil {
		t.Fatal(err)
	}
	job.Spec.Inputs = nil
	job.Spec.Image = "example.org/test@sha256:" + strings.Repeat("a", 64)
	_, hash, err := job.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	record, err := store.SubmitJob(context.Background(), pool, uuid.NewString(), hash, job)
	if err != nil {
		t.Fatal(err)
	}
	if terminal {
		if _, err := store.RequestCancellation(context.Background(), pool, record.ProjectID, record.ID); err != nil {
			t.Fatal(err)
		}
		ageServerMetadataJobs(t, pool, []string{record.ID})
	}
	return record
}

func ageServerMetadataJobs(t *testing.T, pool *pgxpool.Pool, ids []string) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	// Advance only disposable terminal clocks; production clocks stay immutable.
	if _, err := tx.Exec(ctx, "SET CONSTRAINTS ALL IMMEDIATE; ALTER TABLE jobs DISABLE TRIGGER protect_job_terminal_clock"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE jobs SET terminal_at=clock_timestamp()-interval '91 days' WHERE id=ANY($1::uuid[])", ids); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "ALTER TABLE jobs ENABLE TRIGGER protect_job_terminal_clock"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func metadataRetentionBackend(t *testing.T) []string {
	t.Helper()
	t.Setenv("DISPATCH_S3_ACCESS_KEY", "fixture-access")
	t.Setenv("DISPATCH_S3_SECRET_KEY", "fixture-secret")
	t.Setenv("DISPATCH_S3_SESSION_TOKEN", "")
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("versioning") {
			_, _ = fmt.Fprint(w, `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(backend.Close)
	return []string{"--object-endpoint", backend.URL, "--object-region", "us-east-1", "--object-bucket", "dispatch-test", "--object-dev-loopback"}
}

func TestServerMetadataRetentionDisabledUnconfiguredAndRestartResumes(t *testing.T) {
	configureServerTestDatabase(t)
	ctx := context.Background()
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	old := seedServerMetadataJob(t, pool, true)
	live := seedServerMetadataJob(t, pool, false)
	if _, err := pool.Exec(ctx, `INSERT INTO job_events(job_id,sequence,type,payload)
		SELECT $1,5000+n,'HISTORY','{"private":"payload"}' FROM generate_series(1,250) n`, old.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE projects SET enabled=false WHERE id=$1", old.ProjectID); err != nil {
		t.Fatal(err)
	}
	args := metadataRetentionBackend(t)
	for _, mode := range [][]string{nil, append(append([]string{}, args...), "--retention-interval", "0s")} {
		_, stop := startRetentionServer(t, mode...)
		// Observe a full configured tick in modes that must preserve all payloads.
		time.Sleep(1200 * time.Millisecond)
		stop()
		var count int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM metadata_retention_tombstones").Scan(&count); err != nil || count != 0 {
			t.Fatal("disabled maintenance sealed metadata", count, err)
		}
	}
	logs, stop := startRetentionServer(t, args...)
	waitForRetention(t, func() bool {
		var count int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM job_events WHERE job_id=$1", old.ID).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count > 0 && count < 250
	})
	stop()
	var complete bool
	if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM metadata_compactions)").Scan(&complete); err != nil || complete {
		t.Fatal("fixture did not stop between payload batches", complete, err)
	}
	_, stopRestarted := startRetentionServer(t, args...)
	defer stopRestarted()
	waitForRetention(t, func() bool {
		if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM metadata_compactions WHERE scope_id=$1 AND scope_kind='JOB')", old.ID).Scan(&complete); err != nil {
			t.Fatal(err)
		}
		return complete
	})
	stopRestarted()
	if _, err := store.GetJob(ctx, pool, old.ProjectID, old.ID); !errors.Is(err, store.ErrMetadataExpired) {
		t.Fatal("automatic expiry did not preserve read contract", err)
	}
	if job, err := store.GetJob(ctx, pool, live.ProjectID, live.ID); err != nil || job.State != "QUEUED" {
		t.Fatal("automatic cleanup changed live work", job, err)
	}
	var empty bool
	if err := pool.QueryRow(ctx, `SELECT spec='{}' AND NOT EXISTS(SELECT 1 FROM job_events WHERE job_id=$1) FROM jobs WHERE id=$1`, old.ID).Scan(&empty); err != nil || !empty {
		t.Fatal("receipt retained payloads", empty, err)
	}
	for _, private := range []string{old.ID, old.ProjectID, "private", "fixture-secret"} {
		if strings.Contains(logs.String(), private) {
			t.Fatal("metadata maintenance leaked private context", private)
		}
	}
}

func TestServerMetadataRetentionPassAdvancesPastFailureAndCancelsLockWait(t *testing.T) {
	configureServerTestDatabase(t)
	ctx := context.Background()
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	var ids []string
	for range 3 {
		ids = append(ids, seedServerMetadataJob(t, pool, true).ID)
	}
	sort.Strings(ids)
	if _, err := pool.Exec(ctx, `CREATE FUNCTION reject_metadata_fixture() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
		IF NEW.job_id='`+ids[0]+`'::uuid THEN RAISE EXCEPTION 'private-database-diagnostic'; END IF; RETURN NEW; END $$;
		CREATE TRIGGER reject_metadata_fixture BEFORE INSERT ON metadata_retention_tombstones FOR EACH ROW EXECUTE FUNCTION reject_metadata_fixture()`); err != nil {
		t.Fatal(err)
	}
	logs := &lockedBuffer{}
	logger := slog.New(slog.NewJSONHandler(logs, nil))
	var cursor metadataRetentionCursor
	for range 4 {
		runMetadataRetentionPass(ctx, pool, &cursor, 1, logger)
	}
	var receipts int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM metadata_compactions").Scan(&receipts); err != nil || receipts != 2 || cursor.seal != "" || cursor.compact != "" {
		t.Fatal("failed first job starved later work or prevented wrap", receipts, cursor, err)
	}
	if !strings.Contains(logs.String(), "metadata_retention_failed") || strings.Contains(logs.String(), "private-database-diagnostic") {
		t.Fatal("failure was missing or unredacted", logs.String())
	}
	lock, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(ctx)
	if _, err := lock.Exec(ctx, "SELECT pg_advisory_xact_lock(1146310734)"); err != nil {
		t.Fatal(err)
	}
	blocked, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() { runMetadataRetentionPass(blocked, pool, &cursor, 100, logger); close(done) }()
	waitForRetention(t, func() bool {
		var waiting bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE wait_event='advisory' AND query='SELECT pg_advisory_xact_lock(1146310734)')`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		return waiting
	})
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("metadata maintenance ignored cancellation during confirmed lock wait")
	}
}

func TestServerMetadataRetentionSealsWholeSweepAndPreservesAdmittedRetry(t *testing.T) {
	configureServerTestDatabase(t)
	ctx := context.Background()
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	template := seedServerMetadataJob(t, pool, false)
	var job spec.Job
	if err := json.Unmarshal(template.Spec, &job); err != nil {
		t.Fatal(err)
	}
	sweep := spec.Sweep{APIVersion: spec.APIVersion, Kind: "Sweep", Metadata: job.Metadata,
		Spec: spec.SweepSpec{JobTemplate: job, Matrix: map[string][]string{"SEED": {"1", "2"}}, MaxConcurrent: 2}}
	_, hash, err := sweep.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	source, err := store.SubmitSweepResolved(ctx, pool, uuid.NewString(), hash, sweep, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range source.ChildIDs {
		if _, err := store.RequestCancellation(ctx, pool, source.ProjectID, id); err != nil {
			t.Fatal(err)
		}
	}
	retryKey := uuid.NewString()
	retry, err := store.RetrySweep(ctx, pool, source.ProjectID, source.ID, retryKey)
	if err != nil {
		t.Fatal(err)
	}
	ageServerMetadataJobs(t, pool, source.ChildIDs[:1])
	_, stop := startRetentionServer(t, metadataRetentionBackend(t)...)
	defer stop()
	// An old representative must not expire its younger terminal sibling.
	time.Sleep(1200 * time.Millisecond)
	var sealed bool
	if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM metadata_retention_tombstones WHERE sweep_id=$1)", source.ID).Scan(&sealed); err != nil || sealed {
		t.Fatal("automatic expiry split a sweep", sealed, err)
	}
	ageServerMetadataJobs(t, pool, source.ChildIDs[1:])
	waitForRetention(t, func() bool {
		var done bool
		if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM metadata_compactions WHERE scope_kind='SWEEP' AND scope_id=$1)", source.ID).Scan(&done); err != nil {
			t.Fatal(err)
		}
		return done
	})
	stop()
	if replay, err := store.RetrySweep(ctx, pool, source.ProjectID, source.ID, retryKey); err != nil || replay.ID != retry.ID {
		t.Fatal("source cleanup changed admitted retry replay", replay, err)
	}
	if _, err := store.RetrySweep(ctx, pool, source.ProjectID, source.ID, uuid.NewString()); !errors.Is(err, store.ErrMetadataExpired) {
		t.Fatal("automatic expiry admitted a new retry", err)
	}
	if result, err := store.GetSweep(ctx, pool, retry.ProjectID, retry.ID, -1, 100); err != nil || len(result.Children) != 2 {
		t.Fatal("source cleanup hid the live retry", result, err)
	}
	var receipts int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM metadata_compacted_jobs WHERE scope_kind='SWEEP' AND scope_id=$1", source.ID).Scan(&receipts); err != nil || receipts != 2 {
		t.Fatal("whole-sweep receipt omitted a child", receipts, err)
	}
}
