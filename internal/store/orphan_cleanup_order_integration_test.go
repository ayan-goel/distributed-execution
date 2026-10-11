//go:build integration

package store

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestOrphanCleanupSeedAndInventoryUseSameInsertOrder(t *testing.T) {
	pool, worker, request := artifactFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, version := range []string{"a", "b"} {
		r := request
		r.RequestID, r.Object.Version = uuid.NewString(), version
		if _, err := FinalizeUpload(ctx, pool, worker, r, func(context.Context, ArtifactObject) error { return errors.New("fixture verification failure") }); err == nil {
			t.Fatal("fixture unexpectedly verified")
		}
	}
	finishMultipartRetentionAttempt(t, pool, worker, UploadRequest{Authority: request.Authority}, "OUTPUT_INVALID", "25 hours")
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs").Scan(&project); err != nil {
		t.Fatal(err)
	}
	sealed, err := TombstoneOrphanUploads(ctx, pool, project, 1)
	if err != nil || len(sealed) != 1 {
		t.Fatal(sealed, err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO orphan_cleanup_scans(upload_id) VALUES($1)", request.UploadID); err != nil {
		t.Fatal(err)
	}
	newRunner := func() (*pgxpool.Pool, string) {
		t.Helper()
		cfg := pool.Config()
		cfg.MaxConns = 1
		name := uuid.NewString()
		cfg.ConnConfig.RuntimeParams["application_name"] = name
		runner, err := pgxpool.NewWithConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		return runner, name
	}
	seed, seedName := newRunner()
	defer seed.Close()
	page, pageName := newRunner()
	defer page.Close()
	gate, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer gate.Release()
	const lockID = 7183901
	if _, err := gate.Exec(ctx, "SELECT pg_advisory_lock($1)", lockID); err != nil {
		t.Fatal(err)
	}
	defer gate.Exec(context.Background(), "SELECT pg_advisory_unlock($1)", lockID)
	// Pause before the seed inserts b while it holds a's unique key. AFTER ROW
	// triggers run at statement end and would miss the conflicting insert window.
	if _, err := pool.Exec(ctx, fmt.Sprintf(`CREATE FUNCTION pause_orphan_seed() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN IF current_setting('application_name')='%s' AND NEW.object_version='b' THEN
            PERFORM pg_advisory_xact_lock(%d); END IF; RETURN NEW; END $$;
        CREATE TRIGGER pause_orphan_seed BEFORE INSERT ON orphan_version_tombstones
        FOR EACH ROW EXECUTE FUNCTION pause_orphan_seed()`, seedName, lockID)); err != nil {
		t.Fatal(err)
	}
	waitForLock := func(name string, advisory bool) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for {
			var waiting bool
			if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity
                WHERE application_name=$1 AND wait_event_type='Lock' AND (NOT $2 OR wait_event='advisory'))`, name, advisory).Scan(&waiting); err != nil {
				t.Fatal(err)
			}
			if waiting {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("runner did not reach lock barrier", name)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	done := make(chan error, 2)
	go func() { done <- seedOrphanCleanup(ctx, seed, request.UploadID) }()
	waitForLock(seedName, true)
	go func() {
		done <- saveOrphanCleanupPage(ctx, page, request.UploadID, sealed[0].ObjectKey, 0, objectstore.VersionInventoryCursor{}, objectstore.VersionInventoryPage{
			Versions: []objectstore.ObjectVersion{{Key: sealed[0].ObjectKey, Version: "b"}, {Key: sealed[0].ObjectKey, Version: "a"}},
		})
	}()
	waitForLock(pageName, false)
	if _, err := gate.Exec(ctx, "SELECT pg_advisory_unlock($1)", lockID); err != nil {
		t.Fatal(err)
	}
	first, second := <-done, <-done
	if first != nil || second != nil {
		t.Fatal("overlapping discovery deadlocked", first, second)
	}
	var count, revision int
	if err := pool.QueryRow(ctx, `SELECT revision,(SELECT count(*) FROM orphan_version_tombstones)
        FROM orphan_cleanup_scans WHERE upload_id=$1`, request.UploadID).Scan(&revision, &count); err != nil || count != 2 || revision != 1 {
		t.Fatal("concurrent discovery lost targets or progress", count, revision, err)
	}
}
