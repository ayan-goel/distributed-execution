//go:build integration

package main

import (
	"context"
	"fmt"
	"testing"
)

func TestServerDatasetOrphanRetentionProjectCursorIncludesDisabledProjects(t *testing.T) {
	configureServerTestDatabase(t)
	ctx := context.Background()
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	p, _ := seedServerRetentionDataset(t, pool, nil, "old-input")
	ageServerDatasetUploadFixture(t, pool)
	if _, err := pool.Exec(ctx, "UPDATE projects SET enabled=false WHERE id=$1", p.ProjectID); err != nil {
		t.Fatal(err)
	}
	for i := range 12 {
		if _, err := pool.Exec(ctx, "INSERT INTO projects(name,cpu_quota,memory_quota_mib,concurrency_quota) VALUES($1,1000,1024,1)", fmt.Sprintf("orphan-retention-%02d", i)); err != nil {
			t.Fatal(err)
		}
	}
	var after string
	total, err := tombstoneDatasetOrphanRetentionProjects(ctx, pool, &after, 1)
	if err != nil || after == "" {
		t.Fatal("project cursor did not preserve a bounded page", after, err)
	}
	second, err := tombstoneDatasetOrphanRetentionProjects(ctx, pool, &after, 1)
	if err != nil || after != "" || total+second != 1 {
		t.Fatal("cursor lost disabled-project eligibility or failed to wrap", total, second, after, err)
	}
	if again, err := tombstoneDatasetOrphanRetentionProjects(ctx, pool, &after, 1); err != nil || again != 0 {
		t.Fatal("project revisit duplicated eligibility", again, err)
	}
}
