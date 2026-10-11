//go:build integration

package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func datasetRemovalRunner(t *testing.T, ctx context.Context, pool *pgxpool.Pool) (*pgxpool.Pool, func()) {
	t.Helper()
	cfg := pool.Config()
	cfg.MaxConns = 1
	name := uuid.NewString()
	cfg.ConnConfig.RuntimeParams["application_name"] = name
	runner, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runner.Close)
	wait := func() {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for {
			var blocked bool
			if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity
                WHERE application_name=$1 AND wait_event_type='Lock')`, name).Scan(&blocked); err != nil {
				t.Fatal(err)
			}
			if blocked {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("runner never reached dataset lock")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	return runner, wait
}

func TestDatasetRemovalRejectsStaleSnapshotDependencyWrites(t *testing.T) {
	for _, removalFirst := range []bool{false, true} {
		name := "removal-misses-reference"
		if removalFirst {
			name = "input-misses-removal"
		}
		t.Run(name, func(t *testing.T) {
			pool, p, dataset, _, _ := datasetRemovalFixture(t)
			ctx := context.Background()
			job, hash := admittedExample(t)
			job.Metadata.Project = p.Project
			queued, err := SubmitJob(ctx, pool, uuid.NewString(), hash, job)
			if err != nil {
				t.Fatal(err)
			}
			tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
			if err != nil {
				t.Fatal(err)
			}
			defer rollback(tx)
			// Establish an old snapshot before the other dependency commits.
			if _, err := tx.Exec(ctx, "SELECT count(*) FROM dataset_tombstones"); err != nil {
				t.Fatal(err)
			}
			inputSQL := `INSERT INTO job_inputs(job_id,project_id,position,dataset_id,mount_path)
                VALUES($1,$2,0,$3,'/inputs/data')`
			if removalFirst {
				if _, err := RequestDatasetRemoval(ctx, pool, p, dataset.ID); err != nil {
					t.Fatal(err)
				}
				if _, err := tx.Exec(ctx, inputSQL, queued.ID, p.ProjectID, dataset.ID); err == nil {
					t.Fatal("stale snapshot bypassed dataset removal")
				}
			} else {
				if _, err := pool.Exec(ctx, inputSQL, queued.ID, p.ProjectID, dataset.ID); err != nil {
					t.Fatal(err)
				}
				if _, err := tx.Exec(ctx, "INSERT INTO dataset_tombstones(dataset_id) VALUES($1)", dataset.ID); err == nil {
					t.Fatal("stale snapshot removed a referenced dataset")
				}
			}
		})
	}
}

func TestDatasetRemovalSerializesBothInputCommitOrders(t *testing.T) {
	for _, removalFirst := range []bool{false, true} {
		name := "input-first"
		if removalFirst {
			name = "removal-first"
		}
		t.Run(name, func(t *testing.T) {
			pool, p, dataset, _, _ := datasetRemovalFixture(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			bindings, err := ResolveDatasetNames(ctx, pool, p.ProjectID, []string{dataset.Name})
			if err != nil {
				t.Fatal(err)
			}
			job, hash := admittedExample(t)
			job.Metadata.Project = p.Project
			runner, wait := datasetRemovalRunner(t, ctx, pool)
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer rollback(tx)
			done := make(chan error, 1)
			if removalFirst {
				if _, err := tx.Exec(ctx, "INSERT INTO dataset_tombstones(dataset_id) VALUES($1)", dataset.ID); err != nil {
					t.Fatal(err)
				}
				job.Spec.Inputs = []spec.Input{{Dataset: dataset.Name, MountPath: "/inputs/data"}}
				go func() { _, err := SubmitJobResolved(ctx, runner, uuid.NewString(), hash, job, bindings); done <- err }()
			} else {
				queued, err := SubmitJob(ctx, pool, uuid.NewString(), hash, job)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := tx.Exec(ctx, `INSERT INTO job_inputs(job_id,project_id,position,dataset_id,mount_path)
                    VALUES($1,$2,0,$3,'/inputs/data')`, queued.ID, p.ProjectID, dataset.ID); err != nil {
					t.Fatal(err)
				}
				go func() { _, err := RequestDatasetRemoval(ctx, runner, p, dataset.ID); done <- err }()
			}
			// Confirm an actual database wait before releasing the winning commit;
			// a sleep alone would not prove either transaction observed the race.
			wait()
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			want := ErrDatasetInUse
			if removalFirst {
				want = ErrDatasetRemoved
			}
			if err := <-done; !errors.Is(err, want) {
				t.Fatal("losing transaction crossed reference/removal boundary", err, want)
			}
			var inputs, removed int
			if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM job_inputs),
                (SELECT count(*) FROM dataset_tombstones)`).Scan(&inputs, &removed); err != nil || inputs+removed != 1 {
				t.Fatal("removal and new reference both committed", inputs, removed, err)
			}
		})
	}
}
