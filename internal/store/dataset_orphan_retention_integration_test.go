//go:build integration

package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func ageDatasetUploadFixture(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	// Age only disposable upload declarations. Restore immutable-record
	// protection before testing eligibility or racing registration.
	if _, err := pool.Exec(context.Background(), `ALTER TABLE dataset_uploads DISABLE TRIGGER protect_dataset_upload;
        UPDATE dataset_uploads SET created_at=clock_timestamp()-interval '25 hours';
        ALTER TABLE dataset_uploads ENABLE TRIGGER protect_dataset_upload`); err != nil {
		t.Fatal(err)
	}
}

func TestDatasetOrphanRetentionSealsOldKeysAndPreservesRegisteredContent(t *testing.T) {
	pool, p, registered, upload, registration := datasetRemovalFixture(t)
	ctx := context.Background()
	unregisteredRequest := upload
	unregisteredRequest.RequestID, unregisteredRequest.Name = uuid.NewString(), "abandoned"
	unregistered, err := CreateDatasetUpload(ctx, pool, unregisteredRequest)
	if err != nil {
		t.Fatal(err)
	}
	ageDatasetUploadFixture(t, pool)
	freshRequest := upload
	freshRequest.RequestID, freshRequest.Name = uuid.NewString(), "fresh"
	fresh, err := CreateDatasetUpload(ctx, pool, freshRequest)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := TombstoneDatasetOrphanUploads(ctx, pool, p.ProjectID, 10)
	if err != nil || len(sealed) != 2 {
		t.Fatal("old declarations were not sealed", sealed, err)
	}
	for _, s := range sealed {
		if s.RetentionSeconds != 86400 || s.ExpiresAt.After(s.CreatedAt) || !s.CleanupAfter.Equal(s.CreatedAt.Add(ArtifactDeletionGrace)) {
			t.Fatal("incorrect policy or post-seal grant grace", s)
		}
		switch s.UploadID {
		case registered.UploadID:
			if s.ProtectedVersion != registered.Object.Version {
				t.Fatal("registered content not frozen as excluded", s)
			}
		case unregistered.ID:
			if s.ProtectedVersion != "" {
				t.Fatal("unregistered declaration acquired protected bytes", s)
			}
		default:
			t.Fatal("fresh declaration sealed", s)
		}
	}
	if replay, err := TombstoneDatasetOrphanUploads(ctx, pool, p.ProjectID, 10); err != nil || len(replay) != 0 {
		t.Fatal("sealed declaration repeated", replay, err)
	}
	for _, r := range []DatasetUploadRequest{upload, unregisteredRequest} {
		if _, err := CreateDatasetUpload(ctx, pool, r); !errors.Is(err, ErrDatasetUploadExpired) {
			t.Fatal("sealed key received new write authority", err)
		}
	}
	if _, err := CreateDatasetUpload(ctx, pool, freshRequest); err != nil {
		t.Fatal("fresh upload replay blocked", fresh.ID, err)
	}
	if replay, err := RegisterDataset(ctx, pool, registration, func(context.Context, objectstore.Object) error {
		t.Fatal("registered replay performed storage I/O")
		return nil
	}); err != nil || !replay.Replayed || replay.ID != registered.ID {
		t.Fatal("sealing changed registered replay", replay, err)
	}
	if bindings, err := ResolveDatasetNames(ctx, pool, p.ProjectID, []string{registered.Name}); err != nil || len(bindings) != 1 || bindings[0].Object.Version != registered.Object.Version {
		t.Fatal("sealing removed usable registered input", bindings, err)
	}
	registration.UploadID = unregistered.ID
	if _, err := RegisterDataset(ctx, pool, registration, func(context.Context, objectstore.Object) error {
		t.Fatal("sealed unregistered upload reverified")
		return nil
	}); !errors.Is(err, ErrDatasetUploadExpired) {
		t.Fatal("late registration resurrected cleanup bytes", err)
	}
}

func TestDatasetOrphanRetentionBlocksVerificationRaceAndUsesProjectPolicy(t *testing.T) {
	pool, p, _, upload, registration := datasetRemovalFixture(t)
	ctx := context.Background()
	upload.RequestID, upload.Name = uuid.NewString(), "verification-race"
	u, err := CreateDatasetUpload(ctx, pool, upload)
	if err != nil {
		t.Fatal(err)
	}
	ageDatasetUploadFixture(t, pool)
	policy := DefaultRetentionPolicy()
	policy.OrphanUploadSeconds = 1
	if err := SetRetentionPolicy(ctx, pool, p.ProjectID, policy); err != nil {
		t.Fatal(err)
	}
	registration.UploadID = u.ID
	if _, err := RegisterDataset(ctx, pool, registration, func(context.Context, objectstore.Object) error {
		sealed, err := TombstoneDatasetOrphanUploads(ctx, pool, p.ProjectID, 10)
		if err != nil || len(sealed) != 2 {
			t.Fatal("verification held storage/database ownership", sealed, err)
		}
		return nil
	}); !errors.Is(err, ErrDatasetUploadExpired) {
		t.Fatal("verification raced past committed seal", err)
	}
	var retention int64
	var cleanup, created time.Time
	if err := pool.QueryRow(ctx, "SELECT retention_seconds,cleanup_after,created_at FROM dataset_orphan_upload_tombstones WHERE upload_id=$1", u.ID).Scan(&retention, &cleanup, &created); err != nil || retention != 1 || cleanup.Sub(created) != 2*time.Minute {
		t.Fatal("short policy shortened post-seal capability grace", retention, cleanup, created, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE projects SET enabled=false WHERE id=$1", p.ProjectID); err != nil {
		t.Fatal(err)
	}
	if _, err := TombstoneDatasetOrphanUploads(ctx, pool, p.ProjectID, 1); err != nil {
		t.Fatal("disabled project stranded cleanup", err)
	}
	for _, invalid := range []struct {
		project string
		limit   int
	}{{"bad", 1}, {p.ProjectID, 0}, {p.ProjectID, MaxRetentionBatch + 1}} {
		if _, err := TombstoneDatasetOrphanUploads(ctx, nil, invalid.project, invalid.limit); !errors.Is(err, ErrInvalid) {
			t.Fatal("invalid eligibility request reached database", err)
		}
	}
	if _, err := TombstoneDatasetOrphanUploads(ctx, pool, uuid.NewString(), 1); !errors.Is(err, ErrNotFound) {
		t.Fatal("unknown project accepted", err)
	}
}

func TestDatasetOrphanRetentionRejectsFreshAndInvalidClocks(t *testing.T) {
	pool, p, dataset, _, _ := datasetRemovalFixture(t)
	ctx := context.Background()
	policy := DefaultRetentionPolicy()
	policy.OrphanUploadSeconds = 1
	if err := SetRetentionPolicy(ctx, pool, p.ProjectID, policy); err != nil {
		t.Fatal(err)
	}
	for _, clock := range []string{"clock_timestamp()", "clock_timestamp()+interval '1 day'", "'infinity'::timestamptz"} {
		// Alter only this disposable clock fixture; direct inserts below must
		// still be checked by the production eligibility trigger.
		if _, err := pool.Exec(ctx, `ALTER TABLE dataset_uploads DISABLE TRIGGER protect_dataset_upload;
            UPDATE dataset_uploads SET created_at=`+clock+`;
            ALTER TABLE dataset_uploads ENABLE TRIGGER protect_dataset_upload`); err != nil {
			t.Fatal(err)
		}
		if targets, err := TombstoneDatasetOrphanUploads(ctx, pool, p.ProjectID, 1); err != nil || len(targets) != 0 {
			t.Fatal("short policy admitted fresh/future/nonfinite clock", clock, targets, err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO dataset_orphan_upload_tombstones(upload_id,protected_version,expires_at,created_at,cleanup_after)
            VALUES($1,'forged-version',clock_timestamp()-interval '1 day',clock_timestamp()-interval '1 day',clock_timestamp())`, dataset.UploadID); err == nil {
			t.Fatal("caller-forged timestamps bypassed eligibility", clock)
		}
	}
}

func TestDatasetOrphanRetentionConcurrentBoundedBatches(t *testing.T) {
	pool, p, _, upload, registration := datasetRemovalFixture(t)
	for _, name := range []string{"input-two", "input-three", "input-four", "input-five"} {
		addDatasetCleanupFixture(t, pool, upload, registration, name)
	}
	ageDatasetUploadFixture(t, pool)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	results := make(chan []DatasetOrphanUploadTombstone, 4)
	errs := make(chan error, 4)
	for range 4 {
		go func() {
			sealed, err := TombstoneDatasetOrphanUploads(ctx, pool, p.ProjectID, 2)
			results <- sealed
			errs <- err
		}()
	}
	seen := map[string]bool{}
	for range 4 {
		sealed := <-results
		if err := <-errs; err != nil || len(sealed) > 2 {
			t.Fatal("concurrent batch exceeded bound or failed", len(sealed), err)
		}
		for _, s := range sealed {
			if seen[s.UploadID] {
				t.Fatal("concurrent batches duplicated committed authority")
			}
			seen[s.UploadID] = true
		}
	}
	if len(seen) != 5 {
		t.Fatal("bounded concurrent batches skipped eligible declarations", len(seen))
	}
}
