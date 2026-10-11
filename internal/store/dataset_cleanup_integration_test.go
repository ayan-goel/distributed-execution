//go:build integration

package store

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func ageDatasetRemovalFixture(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	// Advance only disposable fixture timestamps to exercise the grant grace
	// without waiting two minutes; restore production protection immediately.
	if _, err := pool.Exec(context.Background(), `ALTER TABLE dataset_tombstones DISABLE TRIGGER protect_dataset_tombstone;
        UPDATE dataset_tombstones SET removed_at=clock_timestamp()-interval '3 minutes';
        ALTER TABLE dataset_tombstones ENABLE TRIGGER protect_dataset_tombstone`); err != nil {
		t.Fatal(err)
	}
}

func addDatasetCleanupFixture(t *testing.T, pool *pgxpool.Pool, upload DatasetUploadRequest, registration DatasetRegistrationRequest, name string) DatasetRecord {
	t.Helper()
	upload.RequestID, upload.Name = uuid.NewString(), name
	declared, err := CreateDatasetUpload(context.Background(), pool, upload)
	if err != nil {
		t.Fatal(err)
	}
	registration.UploadID = declared.ID
	record, err := RegisterDataset(context.Background(), pool, registration, func(context.Context, objectstore.Object) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	return record
}

func TestDatasetCleanupGraceExactIdentityAndRestartReplay(t *testing.T) {
	pool, p, dataset, _, _ := datasetRemovalFixture(t)
	ctx := context.Background()
	if _, err := RequestDatasetRemoval(ctx, pool, p, dataset.ID); err != nil {
		t.Fatal(err)
	}
	calls := 0
	fail := true
	deleter := deletionFunc(func(ctx context.Context, key, version string) error {
		calls++
		if key != dataset.Object.Key || version != dataset.Object.Version {
			t.Fatal("cleanup changed registered identity", key, version)
		}
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 5*time.Second {
			t.Fatal("unbounded storage deletion")
		}
		if fail {
			return errors.New("uncertain storage reply")
		}
		return nil
	})
	if batch, err := DeleteRemovedDatasets(ctx, pool, deleter, "", 1); err != nil || batch.Attempted != 0 || calls != 0 {
		t.Fatal("cleanup bypassed grant grace", batch, err)
	}
	ageDatasetRemovalFixture(t, pool)
	batch, err := DeleteRemovedDatasets(ctx, pool, deleter, "", 1)
	if err != nil || batch.Attempted != 1 || batch.Failed != 1 || batch.Deleted != 0 || batch.After != dataset.ID {
		t.Fatal("uncertain deletion lost pending work", batch, err)
	}
	if replay, err := RequestDatasetRemoval(ctx, pool, p, dataset.ID); err != nil || replay.DeletedAt != nil {
		t.Fatal("uncertain storage reply acknowledged", replay, err)
	}
	if end, err := DeleteRemovedDatasets(ctx, pool, deleter, batch.After, 1); err != nil || end.After != "" || calls != 1 {
		t.Fatal("cleanup did not wrap cursor", end, err)
	}
	fail = false
	if batch, err := DeleteRemovedDatasets(ctx, pool, deleter, "", 1); err != nil || batch.Deleted != 1 || calls != 2 {
		t.Fatal("restarted executor did not replay pending deletion", batch, err)
	}
	replay, err := RequestDatasetRemoval(ctx, pool, p, dataset.ID)
	if err != nil || replay.DeletedAt == nil || replay.DeletedAt.Before(replay.RemovedAt) || !replay.Replayed {
		t.Fatal("confirmed deletion absent from operator replay", replay, err)
	}
	if batch, err := DeleteRemovedDatasets(ctx, pool, deleter, "", 1); err != nil || batch.Attempted != 0 || calls != 2 {
		t.Fatal("confirmed deletion repeated", batch, err)
	}
}

func TestDatasetCleanupFailureRotationAndDisabledProject(t *testing.T) {
	pool, p, first, upload, registration := datasetRemovalFixture(t)
	second := addDatasetCleanupFixture(t, pool, upload, registration, "second")
	retained := addDatasetCleanupFixture(t, pool, upload, registration, "retained")
	ctx := context.Background()
	for _, d := range []DatasetRecord{first, second} {
		if _, err := RequestDatasetRemoval(ctx, pool, p, d.ID); err != nil {
			t.Fatal(err)
		}
	}
	ageDatasetRemovalFixture(t, pool)
	if _, err := pool.Exec(ctx, "UPDATE projects SET enabled=false WHERE id=$1", p.ProjectID); err != nil {
		t.Fatal(err)
	}
	if first.ID > second.ID {
		first, second = second, first
	}
	deleter := deletionFunc(func(_ context.Context, key, _ string) error {
		if key == retained.Object.Key {
			t.Fatal("unremoved registration targeted")
		}
		if key == first.Object.Key {
			return errors.New("locked object")
		}
		return nil
	})
	batch, err := DeleteRemovedDatasets(ctx, pool, deleter, "", 1)
	if err != nil || batch.Failed != 1 || batch.After != first.ID {
		t.Fatal("failed target lost scan progress", batch, err)
	}
	batch, err = DeleteRemovedDatasets(ctx, pool, deleter, batch.After, 1)
	if err != nil || batch.Deleted != 1 || batch.After != second.ID {
		t.Fatal("failure starved later disabled-project target", batch, err)
	}
}

func TestDatasetCleanupConcurrentReplayReleasesConnectionAndSurvivesCancellation(t *testing.T) {
	pool, p, dataset, _, _ := datasetRemovalFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := RequestDatasetRemoval(ctx, pool, p, dataset.ID); err != nil {
		t.Fatal(err)
	}
	ageDatasetRemovalFixture(t, pool)
	cfg := pool.Config()
	cfg.MaxConns = 1
	single, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer single.Close()
	started, release := make(chan struct{}, 4), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	errs := make(chan error, 4)
	for range 4 {
		go func() {
			_, err := DeleteRemovedDatasets(ctx, single, deletionFunc(func(ctx context.Context, _, _ string) error {
				started <- struct{}{}
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}), "", 1)
			errs <- err
		}()
	}
	for range 4 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("storage call held the only database connection")
		}
	}
	once.Do(func() { close(release) })
	for range 4 {
		if err := <-errs; err != nil {
			t.Fatal("concurrent acknowledgement failed", err)
		}
	}
	other, op, target, _, _ := datasetRemovalFixture(t)
	if _, err := RequestDatasetRemoval(ctx, other, op, target.ID); err != nil {
		t.Fatal(err)
	}
	ageDatasetRemovalFixture(t, other)
	short, stop := context.WithCancel(ctx)
	batch, err := DeleteRemovedDatasets(short, other, deletionFunc(func(context.Context, string, string) error {
		// Lose acknowledgement after confirmed deletion; restart must retry.
		stop()
		return nil
	}), "", 1)
	if err == nil || batch.Deleted != 0 {
		t.Fatal("cancelled acknowledgement reported durable deletion", batch, err)
	}
	if batch, err := DeleteRemovedDatasets(ctx, other, deletionFunc(func(context.Context, string, string) error { return nil }), "", 1); err != nil || batch.Deleted != 1 {
		t.Fatal("lost acknowledgement forgot pending identity", batch, err)
	}
	for _, invalid := range []struct {
		after string
		limit int
	}{{"bad", 1}, {"", 0}, {"", MaxRetentionBatch + 1}} {
		if _, err := DeleteRemovedDatasets(ctx, nil, deletionFunc(func(context.Context, string, string) error { return nil }), invalid.after, invalid.limit); !errors.Is(err, ErrInvalid) {
			t.Fatal("invalid cleanup arguments reached database", err)
		}
	}
	if _, err := DeleteRemovedDatasets(ctx, nil, nil, "", 1); !errors.Is(err, ErrInvalid) {
		t.Fatal("missing deleter accepted", err)
	}
}
