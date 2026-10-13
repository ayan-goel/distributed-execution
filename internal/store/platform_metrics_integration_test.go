//go:build integration

package store

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestPlatformSnapshotTracksQueuePhasesAndQuarantine(t *testing.T) {
	pool, worker, session := readyAcquisitionWorker(t)
	ctx := context.Background()
	read := func() PlatformSnapshot {
		t.Helper()
		s, err := ReadPlatformSnapshot(ctx, pool)
		if err != nil || s.AsOf.IsZero() {
			t.Fatal(s, err)
		}
		return s
	}
	initial := read()
	if len(initial.Queue) != 0 || len(initial.Attempts) != 0 || initial.Workers["READY"] != 1 || initial.Reserved != (WorkerCapacity{}) {
		t.Fatal("incorrect empty platform", initial)
	}
	job := queueAcquisitionJob(t, pool, func(j *spec.Job) {
		j.Spec.Retry.MaxAttempts = 2
		j.Spec.Retry.On = []string{"WORKER_LOST"}
	})
	cancelled := queueAcquisitionJob(t, pool, nil)
	if _, err := RequestCancellation(ctx, pool, cancelled.ProjectID, cancelled.ID); err != nil {
		t.Fatal(err)
	}
	if s := read(); s.Queue["QUEUED"] != 1 {
		t.Fatal("terminal job counted in queue", s)
	}
	assigned, err := AcquireWork(ctx, pool, worker, AcquisitionRequest{SessionID: session.SessionID, RequestID: uuid.NewString()}, AcquisitionPolicy{})
	if err != nil || assigned.Assignment == nil || assigned.Assignment.Authority.JobID != job.ID {
		t.Fatal(assigned, err)
	}
	a := assigned.Assignment
	if s := read(); s.Queue["QUEUED"] != 0 || s.Attempts["ASSIGNED"] != 1 || s.Reserved.Slots != 1 || s.Reserved.CPUMillis != a.Job.Spec.Resources.CPUMillis {
		t.Fatal("assignment not reflected", s)
	}
	container := strings.Repeat("a", 64)
	code := int32(0)
	for _, phase := range []string{"STARTING", "RUNNING", "FINALIZING"} {
		r := PhaseReport{Authority: a.Authority, EventID: uuid.NewString(), Phase: phase}
		if phase != "STARTING" {
			r.ContainerID = container
		}
		if phase == "FINALIZING" {
			r.ExitCode = &code
		}
		if result, err := ReportPhase(ctx, pool, worker, r); err != nil || result.Decision != "ACCEPTED" {
			t.Fatal(result, err)
		}
		if s := read(); s.Attempts[phase] != 1 || len(s.Attempts) != 1 {
			t.Fatal("phase was duplicated", s)
		}
	}
	if _, err := pool.Exec(ctx, "UPDATE attempts SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", a.Authority.AttemptID); err != nil {
		t.Fatal(err)
	}
	if s := read(); s.ExpiredLeases != 1 {
		t.Fatal("expired lease not visible before reap", s)
	}
	if n, err := ReapExpiredAttempts(ctx, pool, 64); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	s := read()
	if s.Queue["RETRY_WAIT"] != 1 || len(s.Attempts) != 0 || s.ExpiredLeases != 0 || s.CleanupPending != 1 || s.Reserved.Slots != 1 || s.Workers["REGISTERING"] != 1 || s.ReconciliationPending != 1 {
		t.Fatal("quarantine falsely appeared reusable", s)
	}
	if _, err := pool.Exec(ctx, "UPDATE workers SET cpu_millis=1"); err != nil {
		t.Fatal(err)
	}
	if s := read(); s.Capacity.CPUMillis != 1 || s.Reserved.CPUMillis != a.Job.Spec.Resources.CPUMillis {
		t.Fatal("capacity reduction hid existing reservations", s)
	}
	if _, err := pool.Exec(ctx, "UPDATE reservations SET state='released'; UPDATE attempts SET cleanup_pending=false; UPDATE projects SET enabled=false"); err != nil {
		t.Fatal(err)
	}
	if s := read(); s.Reserved != (WorkerCapacity{}) || s.CleanupPending != 0 || s.Queue["RETRY_WAIT"] != 1 {
		t.Fatal("released capacity or disabled-project backlog incorrect", s)
	}
}

func TestPlatformSnapshotEmptyDatabaseAndUncommittedWorkerChanges(t *testing.T) {
	ctx := context.Background()
	empty := testPool(t)
	if err := Migrate(ctx, empty); err != nil {
		t.Fatal(err)
	}
	s, err := ReadPlatformSnapshot(ctx, empty)
	if err != nil || len(s.Queue)+len(s.Attempts)+len(s.Workers) != 0 || s.Capacity != (WorkerCapacity{}) || s.Reserved != (WorkerCapacity{}) || s.AsOf.IsZero() {
		t.Fatal("empty database did not emit a complete zero snapshot", s, err)
	}
	if len(s.StorageCleanup) != 5 || len(s.CleanupInventory) != 3 || s.MetadataCompactionsPending != 0 {
		t.Fatal("empty database lost fixed cleanup classes", s)
	}
	for _, counts := range []map[string]int64{s.StorageCleanup, s.CleanupInventory} {
		for _, count := range counts {
			if count != 0 {
				t.Fatal("empty database reported cleanup work", s)
			}
		}
	}
	pool, _, _, _ := leaseFixture(t)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "UPDATE workers SET state='OFFLINE',cpu_millis=1; UPDATE reservations SET state='quarantined'"); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	s, err = ReadPlatformSnapshot(short, pool)
	if err != nil || s.Workers["READY"] != 1 || s.Capacity.CPUMillis != 4000 || s.Reserved.Slots != 1 || s.Attempts["ASSIGNED"] != 1 {
		t.Fatal("snapshot waited on worker locks or exposed uncommitted state", s, err)
	}
}

func TestPlatformSnapshotCountsHostOnceAcrossMembershipsAndHealthFlags(t *testing.T) {
	pool, worker, _ := readyAcquisitionWorker(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `WITH other AS (INSERT INTO projects(name,cpu_quota,memory_quota_mib,concurrency_quota) VALUES('other',1,1,1) RETURNING id)
		INSERT INTO worker_projects(worker_id,project_id) SELECT $1,id FROM other`, worker.WorkerID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE workers SET state='DRAINING',drain_requested=true,runtime_healthy=false,disk_pressure=true,reconciliation_complete=false"); err != nil {
		t.Fatal(err)
	}
	s, err := ReadPlatformSnapshot(ctx, pool)
	if err != nil || s.Workers["DRAINING"] != 1 || s.Workers["READY"] != 0 || s.Capacity.Slots != 4 || s.RuntimeUnhealthy != 1 || s.DiskPressure != 1 || s.DrainRequested != 1 || s.ReconciliationPending != 1 {
		t.Fatal("host membership duplicated metrics or health flags lost", s, err)
	}
}

func TestPlatformSnapshotBoundsDatabaseWaitAndReturnsNoPartialState(t *testing.T) {
	pool, _, _ := readyAcquisitionWorker(t)
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "LOCK TABLE jobs IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	s, err := ReadPlatformSnapshot(ctx, pool)
	if err == nil || !s.AsOf.IsZero() || time.Since(started) > 3*time.Second {
		t.Fatal("blocked scrape escaped deadline or returned partial state", s, err)
	}
	var databaseError *pgconn.PgError
	if !errors.As(err, &databaseError) || databaseError.Code != "57014" {
		t.Fatal("database did not enforce its own query timeout", err)
	}
	short, cancel := context.WithCancel(ctx)
	cancel()
	if s, err := ReadPlatformSnapshot(short, pool); err == nil || !s.AsOf.IsZero() {
		t.Fatal("cancelled scrape succeeded", s, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadPlatformSnapshot(ctx, pool); err != nil {
		t.Fatal("scrape cancellation poisoned pool", err)
	}
	config := pool.Config()
	config.MaxConns = 1
	limited, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer limited.Close()
	held, err := limited.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release()
	started = time.Now()
	if s, err := ReadPlatformSnapshot(ctx, limited); !errors.Is(err, context.DeadlineExceeded) || !s.AsOf.IsZero() || time.Since(started) > 3*time.Second {
		t.Fatal("pool acquisition escaped snapshot deadline", s, err)
	}
}
