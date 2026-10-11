//go:build integration

package store

import (
	"context"
	"errors"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func ageMetadataJobs(t *testing.T, pool *pgxpool.Pool, ids []string, age string) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, "SET CONSTRAINTS ALL IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	// Only the disposable fixture bypasses the immutable clock, avoiding a
	// day-long test while leaving production eligibility checks intact.
	if _, err := tx.Exec(ctx, "ALTER TABLE jobs DISABLE TRIGGER protect_job_terminal_clock"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE jobs SET terminal_at=clock_timestamp()-$1::interval WHERE id=ANY($2::uuid[]) AND terminal_at IS NOT NULL", age, ids); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "ALTER TABLE jobs ENABLE TRIGGER protect_job_terminal_clock"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestMetadataRetentionDoesNotAliasJobAndSweepUUIDs(t *testing.T) {
	pool, _, _ := readyAcquisitionWorker(t)
	ctx := context.Background()
	job, hash := admittedExample(t)
	sweep := spec.Sweep{APIVersion: spec.APIVersion, Kind: "Sweep", Metadata: job.Metadata,
		Spec: spec.SweepSpec{JobTemplate: job, Matrix: map[string][]string{"SEED": {"1", "2"}}, MaxConcurrent: 2}}
	source, err := SubmitSweepResolved(ctx, pool, "collision-sweep", hash, sweep, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Job IDs and sweep IDs have separate database namespaces. Deliberately
	// share one UUID so random generation cannot conceal an untyped scope lookup.
	if _, err := pool.Exec(ctx, `INSERT INTO jobs(id,project_id,spec,spec_hash,cpu_millis,memory_mib,scratch_mib,state,cancel_requested)
		SELECT $1,project_id,spec,spec_hash,cpu_millis,memory_mib,scratch_mib,'CANCELLED',true FROM jobs WHERE id=$2`, source.ID, source.ChildIDs[0]); err != nil {
		t.Fatal(err)
	}
	ageMetadataJobs(t, pool, []string{source.ID}, "91 days")
	standalone, err := SealJobMetadataExpiry(ctx, pool, source.ProjectID, source.ID)
	if err != nil {
		t.Fatal(err)
	}
	if compacted, err := CompactJobMetadata(ctx, pool, source.ProjectID, source.ID); err != nil || !compacted.ScopeDone || compacted.ScopeKind != "JOB" {
		t.Fatal("standalone compaction confused a sweep with the same UUID", compacted, err)
	}
	if _, err := GetSweep(ctx, pool, source.ProjectID, source.ID, -1, 100); err != nil {
		t.Fatal("standalone seal falsely expired sweep reads", err)
	}
	if _, err := GetJob(ctx, pool, source.ProjectID, source.ChildIDs[0]); err != nil {
		t.Fatal("standalone seal falsely expired child reads", err)
	}
	if _, err := GetJob(ctx, pool, source.ProjectID, source.ID); !errors.Is(err, ErrMetadataExpired) {
		t.Fatal("standalone seal did not expire its own reads", err)
	}
	if _, err := SealJobMetadataExpiry(ctx, pool, source.ProjectID, source.ChildIDs[0]); !errors.Is(err, ErrConflict) {
		t.Fatal("standalone seal bypassed live sweep eligibility", err)
	}
	if _, err := RetrySweep(ctx, pool, source.ProjectID, source.ID, "still-live"); !errors.Is(err, ErrConflict) {
		t.Fatal("standalone seal falsely expired the live sweep", err)
	}
	// Membership and parent fences must also distinguish the same UUID. Roll
	// these direct-writer probes back so the admitted sweep retains its child count.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	if _, err := tx.Exec(ctx, `INSERT INTO jobs(project_id,spec,spec_hash,cpu_millis,memory_mib,scratch_mib,sweep_id,sweep_index,parent_job_id)
		SELECT project_id,spec,spec_hash,cpu_millis,memory_mib,scratch_mib,sweep_id,999,id FROM jobs WHERE id=$1`, source.ChildIDs[0]); err != nil {
		t.Fatal("standalone seal falsely fenced live sweep membership/parent", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO sweeps(project_id,parent_sweep_id,name,spec,spec_hash,child_count,max_concurrent,fail_fast,cancel_running_on_failure)
		SELECT project_id,id,name,spec,spec_hash,child_count,max_concurrent,fail_fast,cancel_running_on_failure FROM sweeps WHERE id=$1`, source.ID); err != nil {
		t.Fatal("standalone seal falsely fenced a sweep parent", err)
	}
	rollback(tx)
	for _, id := range source.ChildIDs {
		if _, err := RequestCancellation(ctx, pool, source.ProjectID, id); err != nil {
			t.Fatal(err)
		}
	}
	ageMetadataJobs(t, pool, source.ChildIDs, "91 days")
	sealedSweep, err := SealJobMetadataExpiry(ctx, pool, source.ProjectID, source.ChildIDs[0])
	if err != nil || sealedSweep.SweepID == nil || *sealedSweep.SweepID != source.ID || sealedSweep.JobID != nil {
		t.Fatal("same UUID prevented an independent sweep seal", sealedSweep, err)
	}
	if replay, err := SealJobMetadataExpiry(ctx, pool, source.ProjectID, source.ID); err != nil || !reflect.DeepEqual(standalone, replay) {
		t.Fatal("sweep seal changed standalone replay", replay, err)
	}
	if _, err := RetrySweep(ctx, pool, source.ProjectID, source.ID, "now-expired"); !errors.Is(err, ErrMetadataExpired) {
		t.Fatal("sweep's own seal did not fence retries", err)
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM metadata_retention_tombstones WHERE scope_id=$1", source.ID).Scan(&count); err != nil || count != 2 {
		t.Fatal("job and sweep did not retain separate expiry authority", count, err)
	}
}

func TestMetadataRetentionRejectsStaleDependencySnapshots(t *testing.T) {
	pool, _, _, source := failedSweepFixture(t)
	ctx := context.Background()
	if err := SetRetentionPolicy(ctx, pool, source.ProjectID, RetentionPolicy{1, 1, 1, 1}); err != nil {
		t.Fatal(err)
	}
	ageMetadataJobs(t, pool, source.ChildIDs, "25 hours")
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '25 hours' WHERE job_id=ANY($1::uuid[])", source.ChildIDs); err != nil {
		t.Fatal(err)
	}
	if _, err := TombstoneExpiredArtifacts(ctx, pool, source.ProjectID, 100); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE artifact_tombstones SET deleted_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	var snapshots []pgx.Tx
	for range 4 {
		tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
		if err != nil {
			t.Fatal(err)
		}
		defer rollback(tx)
		// Pin each snapshot before a different connection commits the seal. Locking
		// an unchanged parent afterward cannot make this snapshot see the decision.
		var count int
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM metadata_retention_tombstones").Scan(&count); err != nil || count != 0 {
			t.Fatal("fixture did not pin the pre-seal snapshot", count, err)
		}
		snapshots = append(snapshots, tx)
	}
	if _, err := SealJobMetadataExpiry(ctx, pool, source.ProjectID, source.ChildIDs[0]); err != nil {
		t.Fatal(err)
	}
	for index, query := range []string{
		`INSERT INTO jobs(project_id,parent_job_id,spec,spec_hash,cpu_millis,memory_mib,scratch_mib)
		 SELECT project_id,id,spec,spec_hash,cpu_millis,memory_mib,scratch_mib FROM jobs WHERE sweep_id=$1 LIMIT 1`,
		`INSERT INTO sweeps(project_id,parent_sweep_id,name,spec,spec_hash,child_count,max_concurrent,fail_fast,cancel_running_on_failure)
		 SELECT project_id,id,name,spec,spec_hash,child_count,max_concurrent,fail_fast,cancel_running_on_failure FROM sweeps WHERE id=$1`,
		`INSERT INTO jobs(project_id,spec,spec_hash,cpu_millis,memory_mib,scratch_mib,sweep_id,sweep_index)
		 SELECT project_id,spec,spec_hash,cpu_millis,memory_mib,scratch_mib,sweep_id,999 FROM jobs WHERE sweep_id=$1 LIMIT 1`,
		`INSERT INTO metadata_retention_tombstones(scope_id,project_id,sweep_id)
		 SELECT id,project_id,id FROM sweeps WHERE id=$1`,
	} {
		_, err := snapshots[index].Exec(ctx, query, source.ID)
		var databaseError *pgconn.PgError
		if !errors.As(err, &databaseError) || databaseError.Code != "25001" {
			t.Fatal("stale dependency snapshot did not fail closed", index, err)
		}
		rollback(snapshots[index])
	}
}

func TestMetadataRetentionEligibilityFreezesPolicyAndProtectsRetryHorizon(t *testing.T) {
	pool, _, _ := readyAcquisitionWorker(t)
	ctx := context.Background()
	job, hash := admittedExample(t)
	created, err := SubmitJob(ctx, pool, "metadata-source", hash, job)
	if err != nil {
		t.Fatal(err)
	}
	if err := SetRetentionPolicy(ctx, pool, created.ProjectID, RetentionPolicy{1, 1, 1, 1}); err != nil {
		t.Fatal(err)
	}
	seal := func() error {
		_, err := pool.Exec(ctx, `INSERT INTO metadata_retention_tombstones(scope_id,project_id,job_id,retention_seconds,expires_at,created_at)
			VALUES($1,$2,$1,1,'-infinity','-infinity')`, created.ID, created.ProjectID)
		return err
	}
	if err := seal(); err == nil {
		t.Fatal("live job admitted metadata expiration")
	}
	if _, err := RequestCancellation(ctx, pool, created.ProjectID, created.ID); err != nil {
		t.Fatal(err)
	}
	ageMetadataJobs(t, pool, []string{created.ID}, "23 hours")
	if err := seal(); err == nil {
		t.Fatal("short project policy consumed the documented retry horizon")
	}
	ageMetadataJobs(t, pool, []string{created.ID}, "25 hours")
	var before time.Time
	if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&before); err != nil {
		t.Fatal(err)
	}
	if err := seal(); err != nil {
		t.Fatal(err)
	}
	var seconds int64
	var expires, sealed time.Time
	if err := pool.QueryRow(ctx, "SELECT retention_seconds,expires_at,created_at FROM metadata_retention_tombstones WHERE scope_id=$1", created.ID).Scan(&seconds, &expires, &sealed); err != nil || seconds != 86400 || sealed.Before(before) || expires.After(sealed) {
		t.Fatal("database did not freeze trusted eligibility", seconds, expires, sealed, err)
	}
	if err := SetRetentionPolicy(ctx, pool, created.ProjectID, DefaultRetentionPolicy()); err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{
		"UPDATE metadata_retention_tombstones SET retention_seconds=1 WHERE scope_id=$1",
		"UPDATE metadata_retention_tombstones SET created_at=clock_timestamp() WHERE scope_id=$1",
		"DELETE FROM metadata_retention_tombstones WHERE scope_id=$1",
	} {
		if _, err := pool.Exec(ctx, query, created.ID); err == nil {
			t.Fatal("expiry authority could be rewritten or forgotten", query)
		}
	}
	if _, err := pool.Exec(ctx, `INSERT INTO jobs(project_id,parent_job_id,spec,spec_hash,cpu_millis,memory_mib,scratch_mib)
		SELECT project_id,id,spec,spec_hash,cpu_millis,memory_mib,scratch_mib FROM jobs WHERE id=$1`, created.ID); err == nil {
		t.Fatal("expired parent admitted a direct retry")
	}
	// Retained keys report expiry rather than recreating submitted work. Hash
	// comparison still precedes expiry, so a changed request remains a conflict.
	if _, err := SubmitJob(ctx, pool, "metadata-source", hash, job); !errors.Is(err, ErrMetadataExpired) {
		t.Fatal("sealed submission did not return metadata expiry", err)
	}
}

func TestMetadataRetentionSweepRequiresEveryChildAndPreservesAdmittedRetries(t *testing.T) {
	pool, _, _, source := failedSweepFixture(t)
	ctx := context.Background()
	if err := SetRetentionPolicy(ctx, pool, source.ProjectID, RetentionPolicy{1, 1, 1, 1}); err != nil {
		t.Fatal(err)
	}
	seal := func() error {
		_, err := pool.Exec(ctx, "INSERT INTO metadata_retention_tombstones(scope_id,project_id,sweep_id) VALUES($1,$2,$1)", source.ID, source.ProjectID)
		return err
	}
	ageMetadataJobs(t, pool, source.ChildIDs[:3], "25 hours")
	if err := seal(); err == nil {
		t.Fatal("sweep expiration ignored its youngest child")
	}
	ageMetadataJobs(t, pool, source.ChildIDs, "25 hours")
	if err := seal(); err == nil {
		t.Fatal("metadata expiration ignored retained artifact obligations")
	}
	// Exact object cleanup remains authoritative. The fixture acknowledges
	// deletion only after creating the same artifact tombstones used in production.
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '25 hours' WHERE job_id=ANY($1::uuid[])", source.ChildIDs); err != nil {
		t.Fatal(err)
	}
	if _, err := TombstoneExpiredArtifacts(ctx, pool, source.ProjectID, 100); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE artifact_tombstones SET deleted_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	retry, err := RetrySweep(ctx, pool, source.ProjectID, source.ID, "before-expiry")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := SealJobMetadataExpiry(ctx, pool, source.ProjectID, retry.Children[0].ID); !errors.Is(err, ErrConflict) {
		t.Fatal("queued retry sweep admitted metadata expiry", err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO metadata_retention_tombstones(scope_id,project_id,job_id) VALUES($1,$2,$1)", source.ChildIDs[1], source.ProjectID); err == nil {
		t.Fatal("one sweep child expired independently")
	}
	if err := seal(); err != nil {
		t.Fatal(err)
	}
	if replay, err := RetrySweep(ctx, pool, source.ProjectID, source.ID, "before-expiry"); err != nil || !replay.Replayed || replay.ID != retry.ID {
		t.Fatal("source expiry broke an already admitted retry", replay, err)
	}
	if _, err := RetrySweep(ctx, pool, source.ProjectID, source.ID, "after-expiry"); !errors.Is(err, ErrMetadataExpired) {
		t.Fatal("expired source returned the wrong retry error", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO sweeps(project_id,parent_sweep_id,name,spec,spec_hash,child_count,max_concurrent,fail_fast,cancel_running_on_failure)
		SELECT project_id,id,name,spec,spec_hash,child_count,max_concurrent,fail_fast,cancel_running_on_failure FROM sweeps WHERE id=$1`, source.ID); err == nil {
		t.Fatal("expired sweep admitted a direct retry")
	}
	if _, err := pool.Exec(ctx, `INSERT INTO jobs(project_id,spec,spec_hash,cpu_millis,memory_mib,scratch_mib,sweep_id,sweep_index)
		SELECT project_id,spec,spec_hash,cpu_millis,memory_mib,scratch_mib,sweep_id,999 FROM jobs WHERE id=$1`, source.ChildIDs[0]); err == nil {
		t.Fatal("expired sweep admitted late membership")
	}
	if _, err := pool.Exec(ctx, "INSERT INTO metadata_retention_tombstones(scope_id,project_id,job_id) VALUES($1,$2,$1)", source.ChildIDs[0], uuid.NewString()); err == nil {
		t.Fatal("foreign project acquired expiration authority")
	}
}

func TestMetadataRetentionSealConcurrentReplayAndDowngradeProtection(t *testing.T) {
	pool, _, _ := readyAcquisitionWorker(t)
	ctx := context.Background()
	job, hash := admittedExample(t)
	created, err := SubmitJob(ctx, pool, "seal-replay", hash, job)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := SealJobMetadataExpiry(ctx, pool, created.ProjectID, created.ID); !errors.Is(err, ErrConflict) {
		t.Fatal("live job seal returned wrong error", err)
	}
	if _, err := RequestCancellation(ctx, pool, created.ProjectID, created.ID); err != nil {
		t.Fatal(err)
	}
	ageMetadataJobs(t, pool, []string{created.ID}, "91 days")
	var wg sync.WaitGroup
	results := make(chan MetadataRetentionSeal, 8)
	failures := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			seal, err := SealJobMetadataExpiry(ctx, pool, created.ProjectID, created.ID)
			results <- seal
			failures <- err
		}()
	}
	wg.Wait()
	close(results)
	close(failures)
	for err := range failures {
		if err != nil {
			t.Fatal(err)
		}
	}
	var first MetadataRetentionSeal
	for seal := range results {
		if first.ScopeID == "" {
			first = seal
		}
		if !reflect.DeepEqual(first, seal) || seal.RetentionSeconds != DefaultRetentionPolicy().JobSeconds || seal.JobID == nil || *seal.JobID != created.ID || seal.SweepID != nil {
			t.Fatal("concurrent sealing changed frozen authority", first, seal)
		}
	}
	if err := SetRetentionPolicy(ctx, pool, created.ProjectID, RetentionPolicy{MaxRetentionSeconds, 1, 1, 1}); err != nil {
		t.Fatal(err)
	}
	if replay, err := SealJobMetadataExpiry(ctx, pool, created.ProjectID, created.ID); err != nil || !reflect.DeepEqual(first, replay) {
		t.Fatal("policy update moved a committed seal", replay, err)
	}
	for _, tc := range []struct {
		project, job string
		want         error
	}{
		{uuid.NewString(), created.ID, ErrNotFound},
		{created.ProjectID, uuid.NewString(), ErrNotFound},
		{"bad", created.ID, ErrInvalid},
	} {
		if _, err := SealJobMetadataExpiry(ctx, pool, tc.project, tc.job); !errors.Is(err, tc.want) {
			t.Fatal("seal escaped validation/project scope", tc, err)
		}
	}
	down, err := os.ReadFile("../../migrations/0033_metadata_retention_seals.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(down)); err == nil {
		t.Fatal("downgrade erased committed retry fences")
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM metadata_retention_tombstones").Scan(&count); err != nil || count != 1 {
		t.Fatal("failed downgrade or concurrent callers lost/duplicated a seal", count, err)
	}
}
