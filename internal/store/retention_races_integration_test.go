//go:build integration

package store

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"github.com/google/uuid"
)

func TestRetentionPreservesRetryingWorkAndRegisteredDatasets(t *testing.T) {
	pool, id, r := completedOutputFixture(t)
	ctx := context.Background()
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs").Scan(&project); err != nil {
		t.Fatal(err)
	}
	declaration, err := CreateDatasetUpload(ctx, pool, DatasetUploadRequest{ProjectID: project,
		RequestID: uuid.NewString(), Name: "retained-data", SizeBytes: 10240, SHA256: strings.Repeat("a", 64)})
	if err != nil {
		t.Fatal(err)
	}
	dataset, err := RegisterDataset(ctx, pool, DatasetRegistrationRequest{ProjectID: project, UploadID: declaration.ID, Version: "dataset-version",
		Manifest: DatasetManifest{Format: "tar.v1", Files: []DatasetFile{{Path: "data.txt", SizeBytes: 3, SHA256: strings.Repeat("b", 64)}}}},
		func(context.Context, objectstore.Object) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	r.Reason = "TRANSFER_FAILED"
	signCompletion(t, &r)
	if result, err := CompleteAttempt(ctx, pool, id, r); err != nil || result.State != "FAILED" {
		t.Fatal(result, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE attempts SET finished_at=clock_timestamp()-interval '100 days';
        UPDATE jobs SET next_eligible_at=clock_timestamp()-interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	if tombstones, err := TombstoneExpiredArtifacts(ctx, pool, project, 100); err != nil || len(tombstones) != 0 {
		t.Fatal("retry-wait job lost historical artifacts", tombstones, err)
	}
	next, err := AcquireWork(ctx, pool, id, AcquisitionRequest{SessionID: r.Authority.SessionID, RequestID: uuid.NewString()}, AcquisitionPolicy{})
	if err != nil || next.Assignment == nil {
		t.Fatal(next, err)
	}
	if tombstones, err := TombstoneExpiredArtifacts(ctx, pool, project, 100); err != nil || len(tombstones) != 0 {
		t.Fatal("live replacement lost historical artifacts", tombstones, err)
	}
	var version string
	if err := pool.QueryRow(ctx, "SELECT object_version FROM datasets WHERE id=$1", dataset.ID).Scan(&version); err != nil || version != dataset.Object.Version {
		t.Fatal("registered dataset changed during retention", version, err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO artifact_tombstones(artifact_id) VALUES($1)", dataset.ID); err == nil {
		t.Fatal("dataset entered the attempt-artifact cleanup catalog")
	}
}

func TestRetentionSerializesPolicyExtensionWithTombstoning(t *testing.T) {
	pool, id, r := completedOutputFixture(t)
	ctx := context.Background()
	if _, err := CompleteAttempt(ctx, pool, id, r); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '31 days'"); err != nil {
		t.Fatal(err)
	}
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs").Scan(&project); err != nil {
		t.Fatal(err)
	}
	policy := DefaultRetentionPolicy()
	policy.SuccessfulArtifactSeconds = 60 * 86400
	start := make(chan struct{})
	updated := make(chan error, 1)
	go func() { <-start; updated <- SetRetentionPolicy(ctx, pool, project, policy) }()
	close(start)
	tombstones, err := TombstoneExpiredArtifacts(ctx, pool, project, 10)
	if updateErr := <-updated; err != nil || updateErr != nil || len(tombstones) > 1 {
		t.Fatal("policy and eligibility did not serialize", err, updateErr)
	}
	if len(tombstones) == 1 && tombstones[0].RetentionSeconds != 30*86400 {
		t.Fatal("cleanup used the extended unexpired policy", tombstones)
	}
	if after, err := TombstoneExpiredArtifacts(ctx, pool, project, 10); err != nil || len(after) != 0 {
		t.Fatal("extended retention admitted fresh cleanup", after, err)
	}
}

func TestRetentionCannotTombstoneLateVerificationAfterTerminalCompletion(t *testing.T) {
	pool, id, upload := artifactFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	started, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	type outcome struct {
		result FinalizeUploadResult
		err    error
	}
	finished := make(chan outcome, 1)
	go func() {
		result, err := FinalizeUpload(ctx, pool, id, upload, func(ctx context.Context, _ ArtifactObject) error {
			close(started)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		finished <- outcome{result, err}
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("verification never released database locks")
	}
	r := completionRequest()
	r.Authority, r.Reason, r.Outputs = upload.Authority, "OUTPUT_INVALID", nil
	signCompletion(t, &r)
	if result, err := CompleteAttempt(ctx, pool, id, r); err != nil || result.State != "FAILED" {
		t.Fatal(result, err)
	}
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs").Scan(&project); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '8 days'"); err != nil {
		t.Fatal(err)
	}
	if tombstones, err := TombstoneExpiredArtifacts(ctx, pool, project, 10); err != nil || len(tombstones) != 0 {
		t.Fatal("pending verification became a verified cleanup target", tombstones, err)
	}
	// Release the blocking verifier only after cleanup has observed the
	// terminal attempt. Its second transaction must still reject publication.
	releaseOnce.Do(func() { close(release) })
	result := <-finished
	if result.err != nil || result.result.Decision != "ALREADY_TERMINAL" || result.result.Artifact != nil {
		t.Fatal("late verifier published after terminal cleanup decision", result)
	}
	var records int
	if err := pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM artifacts)+(SELECT count(*) FROM artifact_tombstones)").Scan(&records); err != nil || records != 0 {
		t.Fatal("late verification left an unsafe cleanup identity", records, err)
	}
}
