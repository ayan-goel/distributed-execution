//go:build integration

package store

import (
	"context"
	"errors"
	"testing"
)

func TestMetadataMaintenanceDiscoveryPagesLiveRecentExpiredAndDisabledJobs(t *testing.T) {
	pool, _, completion, project := metadataCompactionFixture(t, 250)
	ctx := context.Background()
	live := queueAcquisitionJob(t, pool, nil)
	recent := queueAcquisitionJob(t, pool, nil)
	old := queueAcquisitionJob(t, pool, nil)
	for _, id := range []string{recent.ID, old.ID} {
		if _, err := RequestCancellation(ctx, pool, project, id); err != nil {
			t.Fatal(err)
		}
	}
	if err := SetRetentionPolicy(ctx, pool, project, RetentionPolicy{1, 1, 1, 1}); err != nil {
		t.Fatal(err)
	}
	ageMetadataJobs(t, pool, []string{recent.ID}, "23 hours")
	ageMetadataJobs(t, pool, []string{old.ID}, "25 hours")
	if _, err := pool.Exec(ctx, "UPDATE projects SET enabled=false WHERE id=$1", project); err != nil {
		t.Fatal(err)
	}
	seen := map[string]MetadataMaintenanceJob{}
	var after string
	for range 5 {
		page, err := ListMetadataMaintenanceJobs(ctx, pool, after, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		if len(page) != 1 || page[0].JobID <= after || page[0].ProjectID != project {
			t.Fatal("metadata discovery lost its stable bounded cursor", page)
		}
		after = page[0].JobID
		seen[after] = page[0]
	}
	if len(seen) != 4 || seen[live.ID].MaySeal || seen[recent.ID].MaySeal || !seen[old.ID].MaySeal ||
		seen[completion.Authority.JobID].MaySeal || !seen[completion.Authority.JobID].PendingCompaction {
		t.Fatal("discovery lost live protection, retry floor, disabled work, or committed progress", seen)
	}
	for range 4 {
		result, err := CompactJobMetadata(ctx, pool, project, completion.Authority.JobID)
		if err != nil {
			t.Fatal(err)
		}
		if result.ScopeDone {
			break
		}
	}
	page, err := ListMetadataMaintenanceJobs(ctx, pool, "", 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, job := range page {
		if job.JobID == completion.Authority.JobID && job.PendingCompaction {
			t.Fatal("finished scope remained pending", job)
		}
	}
	for _, tc := range []struct {
		after string
		limit int
	}{{"bad", 1}, {"", 0}, {"", 101}} {
		if _, err := ListMetadataMaintenanceJobs(ctx, pool, tc.after, tc.limit); !errors.Is(err, ErrInvalid) {
			t.Fatal("invalid maintenance bounds were accepted", tc, err)
		}
	}
}

func TestMetadataMaintenanceDiscoveryProposesOnlySweepRootAndRechecksPolicy(t *testing.T) {
	pool, _, _, sweep := failedSweepFixture(t)
	ctx := context.Background()
	ageMetadataJobs(t, pool, sweep.ChildIDs, "25 hours")
	page, err := ListMetadataMaintenanceJobs(ctx, pool, "", 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, job := range page {
		if job.MaySeal || job.PendingCompaction {
			t.Fatal("default policy expired a recent sweep", job)
		}
	}
	if err := SetRetentionPolicy(ctx, pool, sweep.ProjectID, RetentionPolicy{1, 1, 1, 1}); err != nil {
		t.Fatal(err)
	}
	page, err = ListMetadataMaintenanceJobs(ctx, pool, "", 100)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, job := range page {
		if job.MaySeal {
			count++
			if job.JobID != sweep.ChildIDs[0] {
				t.Fatal("non-root child proposed duplicate scope sealing", job)
			}
		}
	}
	if count != 1 {
		t.Fatal("sweep eligibility was not proposed once", count)
	}
	// Discovery is advisory: a policy extension between scan and seal must win.
	if err := SetRetentionPolicy(ctx, pool, sweep.ProjectID, RetentionPolicy{90 * 86400, 1, 1, 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := SealJobMetadataExpiry(ctx, pool, sweep.ProjectID, sweep.ChildIDs[0]); !errors.Is(err, ErrConflict) {
		t.Fatal("stale discovery bypassed current policy", err)
	}
}
