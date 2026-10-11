//go:build integration

package store

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/google/uuid"
)

func TestRetentionPolicyDefaultsBoundsAndProjectIsolation(t *testing.T) {
	pool, _, r := completedOutputFixture(t)
	ctx := context.Background()
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs WHERE id=$1", r.Authority.JobID).Scan(&project); err != nil {
		t.Fatal(err)
	}
	defaults := DefaultRetentionPolicy()
	if policy, err := GetRetentionPolicy(ctx, pool, project); err != nil || policy != defaults {
		t.Fatal("specification retention defaults missing", policy, err)
	}
	for _, bad := range []RetentionPolicy{
		{}, {JobSeconds: -1, SuccessfulArtifactSeconds: 1, FailedArtifactSeconds: 1, OrphanUploadSeconds: 1},
		{JobSeconds: 1, SuccessfulArtifactSeconds: MaxRetentionSeconds + 1, FailedArtifactSeconds: 1, OrphanUploadSeconds: 1},
	} {
		if err := SetRetentionPolicy(ctx, pool, project, bad); !errors.Is(err, ErrInvalid) {
			t.Fatal("invalid retention policy accepted", err)
		}
	}
	custom := RetentionPolicy{JobSeconds: 3600, SuccessfulArtifactSeconds: 1200, FailedArtifactSeconds: 600, OrphanUploadSeconds: 60}
	if err := SetRetentionPolicy(ctx, pool, project, custom); err != nil {
		t.Fatal(err)
	}
	if policy, err := GetRetentionPolicy(ctx, pool, project); err != nil || policy != custom {
		t.Fatal("project retention update lost", policy, err)
	}
	if _, err := GetRetentionPolicy(ctx, pool, uuid.NewString()); !errors.Is(err, ErrNotFound) {
		t.Fatal("unknown project inherited another policy", err)
	}
	var foreign string
	if err := pool.QueryRow(ctx, `INSERT INTO projects(name,cpu_quota,memory_quota_mib,concurrency_quota)
        VALUES('retention-foreign',1000,1024,1) RETURNING id::text`).Scan(&foreign); err != nil {
		t.Fatal(err)
	}
	if policy, err := GetRetentionPolicy(ctx, pool, foreign); err != nil || policy != defaults {
		t.Fatal("policy update leaked into another project", policy, err)
	}
	if targets, err := TombstoneExpiredArtifacts(ctx, pool, foreign, 10); err != nil || len(targets) != 0 {
		t.Fatal("retention crossed its project boundary", targets, err)
	}
	for _, limit := range []int{0, MaxRetentionBatch + 1} {
		if _, err := TombstoneExpiredArtifacts(ctx, pool, project, limit); !errors.Is(err, ErrInvalid) {
			t.Fatal("unbounded retention batch accepted", limit, err)
		}
	}
	var audits int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM audit_events WHERE project_id=$1 AND action='RETENTION_POLICY_UPDATED'", project).Scan(&audits); err != nil || audits != 1 {
		t.Fatal("policy update was not audited", audits, err)
	}
}

func TestRetentionTombstonesRequireExpiredTerminalArtifacts(t *testing.T) {
	for _, tc := range []struct {
		name, reason, age  string
		terminal, eligible bool
	}{
		{"active", "", "100 days", false, false},
		{"success-young", "", "29 days", true, false},
		{"success-expired", "", "31 days", true, true},
		{"failed-young", "OUTPUT_INVALID", "6 days", true, false},
		{"failed-expired", "OUTPUT_INVALID", "8 days", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool, id, r := completedOutputFixture(t)
			ctx := context.Background()
			var project string
			if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs WHERE id=$1", r.Authority.JobID).Scan(&project); err != nil {
				t.Fatal(err)
			}
			if tc.terminal {
				r.Reason = tc.reason
				signCompletion(t, &r)
				if result, err := CompleteAttempt(ctx, pool, id, r); err != nil || result.Decision != "ACCEPTED" {
					t.Fatal(result, err)
				}
			}
			if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-$1::interval WHERE id=$2", tc.age, r.Authority.AttemptID); err != nil {
				t.Fatal(err)
			}
			tombstones, err := TombstoneExpiredArtifacts(ctx, pool, project, 10)
			if err != nil || (len(tombstones) == 1) != tc.eligible || len(tombstones) > 1 {
				t.Fatal("unsafe retention eligibility", tombstones, err)
			}
			if tc.eligible {
				if tombstones[0].ArtifactID != r.Outputs[0].ArtifactID || tombstones[0].Object.Version != "version-one" || tombstones[0].Object.Key == "" {
					t.Fatal("tombstone lost immutable identity", tombstones)
				}
				if again, err := TombstoneExpiredArtifacts(ctx, pool, project, 10); err != nil || len(again) != 0 {
					t.Fatal("retention duplicated a tombstone", again, err)
				}
			} else if _, err := pool.Exec(ctx, "INSERT INTO artifact_tombstones(artifact_id) VALUES($1)", r.Outputs[0].ArtifactID); err == nil {
				t.Fatal("direct SQL bypassed retention eligibility")
			}
		})
	}
}

func TestRetentionConcurrentTombstoningCreatesOneImmutableIdentity(t *testing.T) {
	pool, id, r := completedOutputFixture(t)
	ctx := context.Background()
	if result, err := CompleteAttempt(ctx, pool, id, r); err != nil || result.State != "SUCCEEDED" {
		t.Fatal(result, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '31 days'"); err != nil {
		t.Fatal(err)
	}
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs").Scan(&project); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	failures := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := TombstoneExpiredArtifacts(ctx, pool, project, 1)
			failures <- err
		}()
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		if err != nil {
			t.Fatal(err)
		}
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM artifact_tombstones").Scan(&count); err != nil || count != 1 {
		t.Fatal("concurrent retention duplicated identity", count, err)
	}
	for _, sql := range []string{
		"UPDATE artifact_tombstones SET expires_at=expires_at-interval '1 day'",
		"DELETE FROM artifact_tombstones",
	} {
		if _, err := pool.Exec(ctx, sql); err == nil {
			t.Fatal("durable cleanup history changed", sql)
		}
	}
}
