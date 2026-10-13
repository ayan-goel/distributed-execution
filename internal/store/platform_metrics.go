package store

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PlatformSnapshot struct {
	AsOf                                                                  time.Time
	Queue, Attempts, Workers                                              map[string]int64
	Capacity, Reserved                                                    WorkerCapacity
	RuntimeUnhealthy, ReconciliationPending, DiskPressure, DrainRequested int64
	ExpiredLeases, CleanupPending                                         int64
	LifecycleSince                                                        time.Time
	Finished, Retries, LeaseExpirations                                   map[string]int64
	StorageCleanup, CleanupInventory                                      map[string]int64
	MetadataCompactionsPending                                            int64
	Logs                                                                  LogSnapshot
}

func ReadPlatformSnapshot(ctx context.Context, pool *pgxpool.Pool) (PlatformSnapshot, error) {
	// Bound pool acquisition and SQL together below the metrics response timeout.
	// One aggregate statement observes one MVCC snapshot without scheduler locks.
	ctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return PlatformSnapshot{}, err
	}
	// Rollback shares the remaining scrape budget; a slow connection must not
	// keep collection occupied after query cancellation.
	defer tx.Rollback(ctx)
	// The server-side limit stops SQL even if client cancellation cannot be delivered.
	// Leave part of the outer deadline for transaction setup and result decoding.
	if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout='1250ms'"); err != nil {
		return PlatformSnapshot{}, err
	}
	var s PlatformSnapshot
	err = tx.QueryRow(ctx, `WITH
	q AS (SELECT state,count(*) n FROM jobs WHERE state IN ('QUEUED','RETRY_WAIT') GROUP BY state),
	a AS MATERIALIZED (SELECT state,lease_expires_at,cleanup_pending FROM attempts
		WHERE state IN ('ASSIGNED','STARTING','RUNNING','FINALIZING') OR cleanup_pending),
	ap AS (SELECT state,count(*) n FROM a WHERE state IN ('ASSIGNED','STARTING','RUNNING','FINALIZING') GROUP BY state),
	w AS MATERIALIZED (SELECT state,cpu_millis,memory_mib,scratch_mib,slots,
		runtime_healthy,reconciliation_complete,disk_pressure,drain_requested FROM workers),
	ws AS (SELECT state,count(*) n FROM w GROUP BY state),
	r AS (SELECT coalesce(sum(cpu_millis),0) cpu,coalesce(sum(memory_mib),0) memory,
		coalesce(sum(scratch_mib),0) scratch,count(*) slots FROM reservations WHERE state IN ('active','quarantined'))
	SELECT statement_timestamp(),
		coalesce((SELECT jsonb_object_agg(state,n) FROM q),'{}'::jsonb),
		coalesce((SELECT jsonb_object_agg(state,n) FROM ap),'{}'::jsonb),
		coalesce((SELECT jsonb_object_agg(state,n) FROM ws),'{}'::jsonb),
		coalesce(sum(w.cpu_millis),0),coalesce(sum(w.memory_mib),0),coalesce(sum(w.scratch_mib),0),coalesce(sum(w.slots),0),
		(SELECT cpu FROM r),(SELECT memory FROM r),(SELECT scratch FROM r),(SELECT slots FROM r),
		count(*) FILTER (WHERE NOT w.runtime_healthy),count(*) FILTER (WHERE NOT w.reconciliation_complete),
		count(*) FILTER (WHERE w.disk_pressure),count(*) FILTER (WHERE w.drain_requested),
		(SELECT count(*) FROM a WHERE state IN ('ASSIGNED','STARTING','RUNNING','FINALIZING') AND lease_expires_at<=statement_timestamp()),
		(SELECT count(*) FROM a WHERE cleanup_pending),
		(SELECT applied_at FROM schema_migrations WHERE name='0035_lifecycle_counters.up.sql'),
		coalesce((SELECT jsonb_object_agg(reason,value) FROM platform_lifecycle_counters WHERE kind='attempt_finished'),'{}'::jsonb),
		coalesce((SELECT jsonb_object_agg(reason,value) FROM platform_lifecycle_counters WHERE kind='retry_scheduled'),'{}'::jsonb),
		coalesce((SELECT jsonb_object_agg(reason,value) FROM platform_lifecycle_counters WHERE kind='lease_expired'),'{}'::jsonb)`+cleanupSnapshotColumns+logSnapshotColumn+`
	FROM w`).Scan(&s.AsOf, &s.Queue, &s.Attempts, &s.Workers,
		&s.Capacity.CPUMillis, &s.Capacity.MemoryMiB, &s.Capacity.ScratchMiB, &s.Capacity.Slots,
		&s.Reserved.CPUMillis, &s.Reserved.MemoryMiB, &s.Reserved.ScratchMiB, &s.Reserved.Slots,
		&s.RuntimeUnhealthy, &s.ReconciliationPending, &s.DiskPressure, &s.DrainRequested,
		&s.ExpiredLeases, &s.CleanupPending, &s.LifecycleSince, &s.Finished, &s.Retries, &s.LeaseExpirations,
		&s.StorageCleanup, &s.CleanupInventory, &s.MetadataCompactionsPending, &s.Logs)
	if err != nil {
		// Partial counts would look like available capacity. Failed scrapes must not
		// publish either partial state or the preceding successful snapshot.
		return PlatformSnapshot{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return PlatformSnapshot{}, err
	}
	s.AsOf = s.AsOf.UTC()
	s.LifecycleSince = s.LifecycleSince.UTC()
	return s, nil
}
