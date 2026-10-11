//go:build integration

package store

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestOrphanRetentionRejectsLateVerifierPublication(t *testing.T) {
	pool, id, request := artifactFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	type outcome struct {
		result FinalizeUploadResult
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		result, err := FinalizeUpload(ctx, pool, id, request, func(ctx context.Context, _ ArtifactObject) error {
			close(started)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		done <- outcome{result, err}
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("verifier never started")
	}
	finishMultipartRetentionAttempt(t, pool, id, UploadRequest{Authority: request.Authority}, "OUTPUT_INVALID", "25 hours")
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs").Scan(&project); err != nil {
		t.Fatal(err)
	}
	sealed, err := TombstoneOrphanUploads(ctx, pool, project, 1)
	if err != nil || len(sealed) != 1 || sealed[0].ProtectedVersion != "" {
		t.Fatal("pending verification was protected as verified", sealed, err)
	}
	if versions, err := TombstoneOrphanVersions(ctx, pool, request.UploadID, []string{request.Object.Version}); err != nil || len(versions) != 1 {
		t.Fatal(versions, err)
	}
	once.Do(func() { close(release) })
	result := <-done
	if result.err != nil || result.result.Decision != "ALREADY_TERMINAL" || result.result.Artifact != nil {
		t.Fatal("late verification changed publication behavior", result)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO artifacts(id,upload_id,finalization_id,object_version)
        SELECT $1,upload_id,id,object_version FROM artifact_finalizations WHERE upload_id=$2`, uuid.NewString(), request.UploadID); err == nil {
		t.Fatal("SQL bypassed publication seal")
	}
}

func TestOrphanRetentionSerializesPublicationAndSeal(t *testing.T) {
	for range 6 {
		pool, id, request := artifactFixture(t)
		ctx := context.Background()
		if _, err := FinalizeUpload(ctx, pool, id, request, func(context.Context, ArtifactObject) error { return errors.New("fixture verification failure") }); err == nil {
			t.Fatal("fixture unexpectedly verified")
		}
		finishMultipartRetentionAttempt(t, pool, id, UploadRequest{Authority: request.Authority}, "OUTPUT_INVALID", "25 hours")
		var project string
		if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs").Scan(&project); err != nil {
			t.Fatal(err)
		}
		start, done := make(chan struct{}), make(chan error, 1)
		go func() {
			<-start
			_, err := pool.Exec(ctx, `INSERT INTO artifacts(id,upload_id,finalization_id,object_version)
            SELECT $1,upload_id,id,object_version FROM artifact_finalizations WHERE upload_id=$2`, uuid.NewString(), request.UploadID)
			done <- err
		}()
		close(start)
		sealed, err := TombstoneOrphanUploads(ctx, pool, project, 1)
		publicationErr := <-done
		// SKIP LOCKED may defer this key while publication holds its job lock.
		// Revisit after that writer finishes before inspecting the frozen outcome.
		if err == nil && len(sealed) == 0 {
			sealed, err = TombstoneOrphanUploads(ctx, pool, project, 1)
		}
		if err != nil || len(sealed) != 1 {
			t.Fatal(sealed, err)
		}
		var protected string
		if err := pool.QueryRow(ctx, "SELECT COALESCE((SELECT object_version FROM artifacts WHERE upload_id=$1),'')", request.UploadID).Scan(&protected); err != nil {
			t.Fatal(err)
		}
		// Publication wins before sealing and is protected, or sealing wins and
		// blocks publication. Cleanup must never observe a third outcome.
		if sealed[0].ProtectedVersion != protected || publicationErr == nil && protected != request.Object.Version || publicationErr != nil && protected != "" {
			t.Fatal("publication escaped frozen exclusion", sealed, publicationErr)
		}
		versions, err := TombstoneOrphanVersions(ctx, pool, request.UploadID, []string{request.Object.Version})
		want := 0
		if publicationErr != nil {
			want = 1
		}
		if err != nil || len(versions) != want {
			t.Fatal("candidate ignored serialized publication", versions, err)
		}
	}
}

func TestOrphanRetentionShortPolicyAndInvalidClocks(t *testing.T) {
	pool, id, request := artifactFixture(t)
	ctx := context.Background()
	finishMultipartRetentionAttempt(t, pool, id, UploadRequest{Authority: request.Authority}, "OUTPUT_INVALID", "90 seconds")
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs").Scan(&project); err != nil {
		t.Fatal(err)
	}
	policy := DefaultRetentionPolicy()
	policy.OrphanUploadSeconds = 1
	if err := SetRetentionPolicy(ctx, pool, project, policy); err != nil {
		t.Fatal(err)
	}
	for _, clock := range []string{"clock_timestamp()-interval '90 seconds'", "NULL", "'infinity'::timestamptz", "'-infinity'::timestamptz"} {
		// Fixed fixture literals exercise corrupt clock evidence and the grant
		// delivery floor; no missing/nonfinite time can authorize cleanup.
		if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at="+clock); err != nil {
			t.Fatal(err)
		}
		if sealed, err := TombstoneOrphanUploads(ctx, pool, project, 1); err != nil || len(sealed) != 0 {
			t.Fatal("unsafe clock admitted cleanup", sealed, err)
		}
		if _, err := pool.Exec(ctx, "INSERT INTO orphan_upload_tombstones(upload_id) VALUES($1)", request.UploadID); err == nil {
			t.Fatal("SQL bypassed clock eligibility")
		}
	}
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '3 minutes'"); err != nil {
		t.Fatal(err)
	}
	sealed, err := TombstoneOrphanUploads(ctx, pool, project, 1)
	if err != nil || len(sealed) != 1 || sealed[0].RetentionSeconds != 1 || !sealed[0].ExpiresAt.Equal(sealed[0].InactiveAt.Add(2*time.Minute)) {
		t.Fatal("short policy floor", sealed, err)
	}
}

func TestOrphanRetentionSerializesPolicyExtension(t *testing.T) {
	pool, id, request := artifactFixture(t)
	ctx := context.Background()
	finishMultipartRetentionAttempt(t, pool, id, UploadRequest{Authority: request.Authority}, "OUTPUT_INVALID", "25 hours")
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs").Scan(&project); err != nil {
		t.Fatal(err)
	}
	policy := DefaultRetentionPolicy()
	policy.OrphanUploadSeconds = 48 * 3600
	start, done := make(chan struct{}), make(chan error, 1)
	go func() { <-start; done <- SetRetentionPolicy(ctx, pool, project, policy) }()
	close(start)
	sealed, err := TombstoneOrphanUploads(ctx, pool, project, 1)
	if policyErr := <-done; err != nil || policyErr != nil || len(sealed) > 1 || len(sealed) == 1 && sealed[0].RetentionSeconds != 86400 {
		t.Fatal("policy eligibility did not serialize", sealed, err, policyErr)
	}
	if again, err := TombstoneOrphanUploads(ctx, pool, project, 1); err != nil || len(again) != 0 {
		t.Fatal("extended policy admitted fresh cleanup", again, err)
	}
}
