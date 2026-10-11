//go:build integration

package store

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type deletionFunc func(context.Context, string, string) error

func (f deletionFunc) DeleteVersion(ctx context.Context, key, version string) error {
	return f(ctx, key, version)
}

func cleanupFixture(t *testing.T, withLog ...bool) (*pgxpool.Pool, ArtifactTombstone) {
	t.Helper()
	pool, worker, completion := completedOutputFixture(t)
	ctx := context.Background()
	count := 1
	if len(withLog) > 0 && withLog[0] {
		log := uploadRequest()
		log.Authority, log.Kind, log.LogicalName = completion.Authority, "LOG", "stdout"
		upload, err := CreateUpload(ctx, pool, worker, log)
		if err != nil || upload.Upload == nil {
			t.Fatal(upload, err)
		}
		verified, err := FinalizeUpload(ctx, pool, worker, FinalizeUploadRequest{Authority: log.Authority, RequestID: uuid.NewString(), UploadID: upload.Upload.UploadID,
			Object: ArtifactObject{Key: upload.Upload.ObjectKey, Version: "log-version", SizeBytes: log.SizeBytes, SHA256: log.SHA256}}, verifiedFixtureObject)
		if err != nil || verified.Artifact == nil {
			t.Fatal(verified, err)
		}
		if result, err := RegisterLogSegment(ctx, pool, worker, LogSegmentRequest{Authority: log.Authority, RequestID: uuid.NewString(), ArtifactID: verified.Artifact.ArtifactID, Stream: "STDOUT", FirstSequence: 1, LastSequence: 1}); err != nil || result.Decision != "ACCEPTED" {
			t.Fatal(result, err)
		}
		count++
	}
	if result, err := CompleteAttempt(ctx, pool, worker, completion); err != nil || result.State != "SUCCEEDED" {
		t.Fatal(result, err)
	}
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs").Scan(&project); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '31 days'"); err != nil {
		t.Fatal(err)
	}
	tombstones, err := TombstoneExpiredArtifacts(ctx, pool, project, 10)
	if err != nil || len(tombstones) != count {
		t.Fatal(tombstones, err)
	}
	return pool, tombstones[0]
}

func TestArtifactCleanupFailureDoesNotStarveLaterIdentity(t *testing.T) {
	pool, first := cleanupFixture(t, true)
	ageCleanupFixture(t, pool)
	batch, err := DeleteTombstonedArtifacts(context.Background(), pool, deletionFunc(func(_ context.Context, key, _ string) error {
		if key == first.Object.Key {
			return errors.New("locked version")
		}
		return nil
	}), "", 10)
	if err != nil || batch.Attempted != 2 || batch.Deleted != 1 || batch.Failed != 1 || batch.After != "" {
		t.Fatal("failed first identity blocked its successor", batch, err)
	}
}

func TestArtifactCleanupConcurrentReplayAndCancellation(t *testing.T) {
	pool, _ := cleanupFixture(t)
	ageCleanupFixture(t, pool)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	started, release := make(chan struct{}, 8), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	errs := make(chan error, 8)
	for range 8 {
		go func() {
			_, err := DeleteTombstonedArtifacts(ctx, pool, deletionFunc(func(ctx context.Context, _, _ string) error {
				started <- struct{}{}
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}), "", 10)
			errs <- err
		}()
	}
	for range 8 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("storage I/O held a database lock or connection")
		}
	}
	once.Do(func() { close(release) })
	for range 8 {
		if err := <-errs; err != nil {
			t.Fatal("concurrent acknowledgement was not idempotent", err)
		}
	}
	for _, bad := range []struct {
		after string
		limit int
	}{{"bad", 1}, {"", 0}, {"", MaxRetentionBatch + 1}} {
		if _, err := DeleteTombstonedArtifacts(ctx, nil, deletionFunc(func(context.Context, string, string) error { return nil }), bad.after, bad.limit); !errors.Is(err, ErrInvalid) {
			t.Fatal("invalid cleanup reached database", err)
		}
	}
	if _, err := DeleteTombstonedArtifacts(ctx, nil, nil, "", 1); !errors.Is(err, ErrInvalid) {
		t.Fatal("missing deleter accepted", err)
	}
	other, _ := cleanupFixture(t)
	ageCleanupFixture(t, other)
	short, stop := context.WithCancel(ctx)
	defer stop()
	if batch, err := DeleteTombstonedArtifacts(short, other, deletionFunc(func(ctx context.Context, _, _ string) error { stop(); <-ctx.Done(); return ctx.Err() }), "", 10); !errors.Is(err, context.Canceled) || batch.Deleted != 0 {
		t.Fatal("cleanup ignored cancellation", batch, err)
	}
}

func ageCleanupFixture(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	// Advance only this disposable schema's fixture timestamps without waiting
	// two minutes. Production identity protection remains enabled after setup.
	if _, err := pool.Exec(context.Background(), `ALTER TABLE artifact_tombstones DISABLE TRIGGER protect_artifact_tombstone;
		UPDATE artifact_tombstones SET created_at=clock_timestamp()-interval '3 minutes';
		ALTER TABLE artifact_tombstones ENABLE TRIGGER protect_artifact_tombstone`); err != nil {
		t.Fatal(err)
	}
}

func TestArtifactCleanupGraceFailureAndRestartReplay(t *testing.T) {
	pool, target := cleanupFixture(t)
	ctx := context.Background()
	calls := 0
	fail := true
	deleter := deletionFunc(func(ctx context.Context, key, version string) error {
		calls++
		if key != target.Object.Key || version != target.Object.Version {
			t.Fatal("cleanup changed exact identity")
		}
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("unbounded deletion")
		}
		if fail {
			return errors.New("private backend failure")
		}
		return nil
	})
	if batch, err := DeleteTombstonedArtifacts(ctx, pool, deleter, "", 1); err != nil || calls != 0 || batch.Attempted != 0 {
		t.Fatal("fresh tombstone bypassed grant grace", batch, err)
	}
	ageCleanupFixture(t, pool)
	batch, err := DeleteTombstonedArtifacts(ctx, pool, deleter, "", 1)
	if err != nil || batch.Attempted != 1 || batch.Deleted != 0 || batch.Failed != 1 || batch.After != target.ArtifactID {
		t.Fatal("failed deletion lost retry progress", batch, err)
	}
	if next, err := DeleteTombstonedArtifacts(ctx, pool, deleter, batch.After, 1); err != nil || next.After != "" || calls != 1 {
		t.Fatal("cursor did not finish and wrap", next, err)
	}
	fail = false
	if batch, err := DeleteTombstonedArtifacts(ctx, pool, deleter, "", 1); err != nil || batch.Deleted != 1 || batch.Failed != 0 || calls != 2 {
		t.Fatal("restarted cleanup did not acknowledge exact replay", batch, err)
	}
	var deleted bool
	if err := pool.QueryRow(ctx, "SELECT deleted_at IS NOT NULL FROM artifact_tombstones").Scan(&deleted); err != nil || !deleted {
		t.Fatal("confirmed deletion not durable", deleted, err)
	}
	if batch, err := DeleteTombstonedArtifacts(ctx, pool, deleter, "", 1); err != nil || batch.Attempted != 0 || calls != 2 {
		t.Fatal("acknowledged deletion repeated", batch, err)
	}
}

func TestArtifactCleanupLostAcknowledgementStaysReplayable(t *testing.T) {
	pool, _ := cleanupFixture(t)
	ageCleanupFixture(t, pool)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	batch, err := DeleteTombstonedArtifacts(ctx, pool, deletionFunc(func(context.Context, string, string) error {
		// Lose the database acknowledgement after storage has confirmed absence.
		cancel()
		return nil
	}), "", 10)
	if err == nil || batch.Deleted != 0 {
		t.Fatal("lost acknowledgement reported durable success", batch, err)
	}
	if batch, err := DeleteTombstonedArtifacts(context.Background(), pool, deletionFunc(func(context.Context, string, string) error { return nil }), "", 10); err != nil || batch.Deleted != 1 {
		t.Fatal("restart forgot uncertain deletion", batch, err)
	}
}
