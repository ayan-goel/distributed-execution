//go:build integration

package store

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"dispatch.local/dispatch/internal/objectstore"
	"github.com/google/uuid"
)

func TestOrphanRetentionBoundsConcurrentBatchesAndProtectsReplacementAndDatasets(t *testing.T) {
	pool, id, request := uploadFixture(t)
	ctx := context.Background()
	old := make(map[string]bool)
	var project string
	for range 3 {
		r := request
		r.RequestID = uuid.NewString()
		created, err := CreateUpload(ctx, pool, id, r)
		if err != nil || created.Upload == nil {
			t.Fatal(created, err)
		}
		old[created.Upload.UploadID] = true
		project = created.Upload.ProjectID
	}
	finishMultipartRetentionAttempt(t, pool, id, request, "TRANSFER_FAILED", "25 hours")
	if _, err := pool.Exec(ctx, "UPDATE jobs SET next_eligible_at=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	acquired, err := AcquireWork(ctx, pool, id, AcquisitionRequest{SessionID: request.Authority.SessionID, RequestID: uuid.NewString()}, AcquisitionPolicy{})
	if err != nil || acquired.Assignment == nil {
		t.Fatal(acquired, err)
	}
	finalizeUploadFixture(t, pool, id, acquired.Assignment.Authority)
	r := request
	r.Authority, r.RequestID = acquired.Assignment.Authority, uuid.NewString()
	active, err := CreateUpload(ctx, pool, id, r)
	if err != nil || active.Upload == nil {
		t.Fatal(active, err)
	}
	declaration, err := CreateDatasetUpload(ctx, pool, DatasetUploadRequest{ProjectID: project, RequestID: uuid.NewString(), Name: "retained-data", SizeBytes: 10240, SHA256: strings.Repeat("a", 64)})
	if err != nil {
		t.Fatal(err)
	}
	dataset, err := RegisterDataset(ctx, pool, DatasetRegistrationRequest{ProjectID: project, UploadID: declaration.ID, Version: "dataset-version",
		Manifest: DatasetManifest{Format: "tar.v1", Files: []DatasetFile{{Path: "data.txt", SizeBytes: 3, SHA256: strings.Repeat("b", 64)}}}}, func(context.Context, objectstore.Object) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	var foreign string
	if err := pool.QueryRow(ctx, "INSERT INTO projects(name,cpu_quota,memory_quota_mib,concurrency_quota) VALUES('foreign',1000,1024,1) RETURNING id::text").Scan(&foreign); err != nil {
		t.Fatal(err)
	}
	if sealed, err := TombstoneOrphanUploads(ctx, pool, foreign, 100); err != nil || len(sealed) != 0 {
		t.Fatal("seal crossed project scope", sealed, err)
	}
	if _, err := TombstoneOrphanUploads(ctx, pool, uuid.NewString(), 1); !errors.Is(err, ErrNotFound) {
		t.Fatal("unknown project response", err)
	}
	if _, err := pool.Exec(ctx, "UPDATE projects SET enabled=false WHERE id=$1", project); err != nil {
		t.Fatal(err)
	}
	type result struct {
		sealed []OrphanUploadTombstone
		err    error
	}
	done := make(chan result, 8)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sealed, err := TombstoneOrphanUploads(ctx, pool, project, 1)
			done <- result{sealed, err}
		}()
	}
	wg.Wait()
	close(done)
	seen := make(map[string]bool)
	for got := range done {
		if got.err != nil || len(got.sealed) > 1 {
			t.Fatal("bounded concurrent seal", got)
		}
		for _, sealed := range got.sealed {
			if !old[sealed.UploadID] || seen[sealed.UploadID] {
				t.Fatal("duplicate or live replacement seal", sealed)
			}
			seen[sealed.UploadID] = true
		}
	}
	if len(seen) != 3 {
		t.Fatal("lost terminal upload decisions", seen)
	}
	for _, upload := range []string{active.Upload.UploadID, declaration.ID} {
		if _, err := pool.Exec(ctx, "INSERT INTO orphan_upload_tombstones(upload_id) VALUES($1)", upload); err == nil {
			t.Fatal("live work or dataset entered cleanup")
		}
		if _, err := TombstoneOrphanVersions(ctx, pool, upload, []string{"dataset-version"}); !errors.Is(err, ErrNotFound) {
			t.Fatal("unsealed key acquired deletion authority", err)
		}
	}
	var version string
	if err := pool.QueryRow(ctx, "SELECT object_version FROM datasets WHERE id=$1", dataset.ID).Scan(&version); err != nil || version != dataset.Object.Version {
		t.Fatal("registered dataset changed", version, err)
	}
}
