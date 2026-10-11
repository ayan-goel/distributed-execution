//go:build integration

package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const insertRaceDataset = `INSERT INTO datasets(project_id,name,upload_id,object_version,manifest)
    SELECT project_id,name,id,'race-version','{}'::jsonb FROM dataset_uploads WHERE id=$1`

func TestDatasetOrphanRetentionSerializesBothRegistrationCommitOrders(t *testing.T) {
	for _, sealingFirst := range []bool{false, true} {
		name := "registration-first"
		if sealingFirst {
			name = "sealing-first"
		}
		t.Run(name, func(t *testing.T) {
			pool, p, _, upload, registration := datasetRemovalFixture(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			upload.RequestID, upload.Name = uuid.NewString(), "race-input"
			u, err := CreateDatasetUpload(ctx, pool, upload)
			if err != nil {
				t.Fatal(err)
			}
			ageDatasetUploadFixture(t, pool)
			runner, wait := datasetRemovalRunner(t, ctx, pool)
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer rollback(tx)
			done := make(chan error, 1)
			if sealingFirst {
				if _, err := tx.Exec(ctx, "INSERT INTO dataset_orphan_upload_tombstones(upload_id) VALUES($1)", u.ID); err != nil {
					t.Fatal(err)
				}
				registration.UploadID = u.ID
				go func() {
					_, err := RegisterDataset(ctx, runner, registration, func(context.Context, objectstore.Object) error { return nil })
					done <- err
				}()
			} else {
				if _, err := tx.Exec(ctx, insertRaceDataset, u.ID); err != nil {
					t.Fatal(err)
				}
				go func() {
					_, err := runner.Exec(ctx, "INSERT INTO dataset_orphan_upload_tombstones(upload_id) VALUES($1)", u.ID)
					done <- err
				}()
			}
			// Observe the database ownership wait before committing the winner;
			// timing alone would not prove that the losing check sees its result.
			wait()
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			err = <-done
			if sealingFirst && !errors.Is(err, ErrDatasetUploadExpired) || !sealingFirst && err != nil {
				t.Fatal("registration/sealing race crossed authority", err)
			}
			var protected *string
			var count int
			if err := pool.QueryRow(ctx, `SELECT protected_version,(SELECT count(*) FROM datasets WHERE upload_id=$1)
                FROM dataset_orphan_upload_tombstones WHERE upload_id=$1`, u.ID).Scan(&protected, &count); err != nil {
				t.Fatal(err)
			}
			if sealingFirst && (protected != nil || count != 0) || !sealingFirst && (protected == nil || *protected != "race-version" || count != 1) {
				t.Fatal("committed registration lost its frozen exclusion", protected, count, p.ProjectID)
			}
		})
	}
}

func TestDatasetOrphanRetentionRejectsStaleSnapshotWriters(t *testing.T) {
	for _, sealingFirst := range []bool{false, true} {
		pool, _, _, upload, _ := datasetRemovalFixture(t)
		ctx := context.Background()
		upload.RequestID, upload.Name = uuid.NewString(), "snapshot-input"
		u, err := CreateDatasetUpload(ctx, pool, upload)
		if err != nil {
			t.Fatal(err)
		}
		ageDatasetUploadFixture(t, pool)
		tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, "SELECT count(*) FROM dataset_orphan_upload_tombstones"); err != nil {
			t.Fatal(err)
		}
		seal := "INSERT INTO dataset_orphan_upload_tombstones(upload_id) VALUES($1)"
		first, second := insertRaceDataset, seal
		if sealingFirst {
			first, second = seal, insertRaceDataset
		}
		if _, err := pool.Exec(ctx, first, u.ID); err != nil {
			t.Fatal(err)
		}
		_, err = tx.Exec(ctx, second, u.ID)
		rollback(tx)
		var databaseError *pgconn.PgError
		if !errors.As(err, &databaseError) || databaseError.Code != "25001" {
			t.Fatal("unsupported stale snapshot did not fail closed", sealingFirst, err)
		}
	}
}
