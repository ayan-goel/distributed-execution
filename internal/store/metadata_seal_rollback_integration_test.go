//go:build integration

package store

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
)

func assertMetadataSealRows(t *testing.T, before string, actual fencingRollbackRows, project, scope string, ids []string, started, finished time.Time) MetadataRetentionSeal {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	kind := "JOB"
	var jobID, sweepID any
	var jobPtr, sweepPtr *string
	if len(ids) == 1 {
		jobID, jobPtr = scope, &scope
	} else {
		kind, sweepID, sweepPtr = "SWEEP", scope, &scope
	}
	var latest time.Time
	for _, id := range ids {
		job := fencingIDRow(t, expected, "jobs", "id", id)
		terminal := fencingTime(t, job["terminal_at"], time.Unix(0, 0), started)
		if terminal.After(latest) {
			latest = terminal
		}
	}
	row := fencingRow(t, actual, "metadata_retention_tombstones", func(row map[string]any) bool { return row["scope_id"] == scope && row["scope_kind"] == kind })
	expires := fencingTime(t, row["expires_at"], time.Unix(0, 0), started)
	if !expires.Equal(latest.Add(24 * time.Hour)) {
		t.Fatal("metadata expiry changed complete-scope terminal age or retry horizon")
	}
	created := fencingTime(t, row["created_at"], started, finished)
	expected["metadata_retention_tombstones"] = append(expected["metadata_retention_tombstones"], map[string]any{"scope_id": scope, "scope_kind": kind, "project_id": project, "job_id": jobID, "sweep_id": sweepID, "retention_seconds": json.Number("86400"), "expires_at": row["expires_at"], "created_at": row["created_at"]})
	assertUploadRowsEqual(t, expected, actual)
	return MetadataRetentionSeal{ScopeID: scope, ScopeKind: kind, ProjectID: project, JobID: jobPtr, SweepID: sweepPtr, RetentionSeconds: 86400, ExpiresAt: expires.UTC(), CreatedAt: created.UTC()}
}

func TestMetadataSealRollsBackInsertAndDeferredCommit(t *testing.T) {
	for _, sweepScope := range []bool{false, true} {
		for _, deferred := range []bool{false, true} {
			t.Run(fmt.Sprintf("sweep-%v/deferred-%v", sweepScope, deferred), func(t *testing.T) {
				pool, worker, session := readyAcquisitionWorker(t)
				ctx := context.Background()
				prior := queueAcquisitionJob(t, pool, nil)
				if _, err := RequestCancellation(ctx, pool, prior.ProjectID, prior.ID); err != nil {
					t.Fatal(err)
				}
				ageMetadataJobs(t, pool, []string{prior.ID}, "91 days")
				old, err := SealJobMetadataExpiry(ctx, pool, prior.ProjectID, prior.ID)
				if err != nil {
					t.Fatal("preexisting metadata seal fixture", err)
				}
				var seconds int64
				var terminal, expiry, createdAt time.Time
				if err := pool.QueryRow(ctx, `SELECT t.retention_seconds,j.terminal_at,t.expires_at,t.created_at
                    FROM metadata_retention_tombstones t JOIN jobs j ON j.id=t.job_id
                    WHERE t.scope_kind='JOB' AND t.scope_id=$1`, prior.ID).Scan(&seconds, &terminal, &expiry, &createdAt); err != nil {
					t.Fatal(err)
				}
				if seconds != 90*86400 || !expiry.Equal(terminal.Add(90*24*time.Hour)) || old.ScopeID != prior.ID || old.ScopeKind != "JOB" || old.ProjectID != prior.ProjectID || old.JobID == nil || *old.JobID != prior.ID || old.SweepID != nil || old.RetentionSeconds != seconds {
					t.Fatal("prior seal did not independently establish the default 90-day authority")
				}
				assertUTCInstant(t, "priorSeal.expiresAt", old.ExpiresAt, expiry)
				assertUTCInstant(t, "priorSeal.createdAt", old.CreatedAt, createdAt)
				priorSeal := fencingIDRow(t, decodeFencingRows(t, []byte(rollbackRows(t, pool))), "metadata_retention_tombstones", "scope_id", prior.ID)
				policy := DefaultRetentionPolicy()
				policy.JobSeconds = 17
				if err := SetRetentionPolicy(ctx, pool, prior.ProjectID, policy); err != nil {
					t.Fatal(err)
				}
				var scope string
				var ids []string
				if sweepScope {
					job, _ := admittedExample(t)
					sweep := spec.Sweep{APIVersion: spec.APIVersion, Kind: "Sweep", Metadata: job.Metadata, Spec: spec.SweepSpec{JobTemplate: job, Matrix: map[string][]string{"SEED": {"1", "2"}}, MaxConcurrent: 2}}
					_, hash, err := sweep.Canonical()
					if err != nil {
						t.Fatal(err)
					}
					created, err := SubmitSweepResolved(ctx, pool, uuid.NewString(), hash, sweep, nil)
					if err != nil {
						t.Fatal(err)
					}
					scope, ids = created.ID, created.ChildIDs
				} else {
					job := queueAcquisitionJob(t, pool, nil)
					scope, ids = job.ID, []string{job.ID}
				}
				for _, id := range ids {
					if _, err := RequestCancellation(ctx, pool, prior.ProjectID, id); err != nil {
						t.Fatal(err)
					}
				}
				// Age only terminal target jobs; the existing 90-day seal must remain
				// frozen despite the new short policy and effective 24-hour floor.
				ageMetadataJobs(t, pool, ids, "2 days")
				if sweepScope {
					// A full day separates siblings so first/minimum terminal age cannot
					// accidentally satisfy the latest-child expiry assertion.
					ageMetadataJobs(t, pool, ids[:1], "3 days")
				}
				active := queueAcquisitionJob(t, pool, nil)
				acquireSchedulerJob(t, pool, worker, session.SessionID, active.ID)
				queueAcquisitionJob(t, pool, nil)
				local := nonUTCFixturePool(t, pool)
				boundary := uploadRollbackBoundary{name: "metadata", table: "metadata_retention_tombstones", operation: "INSERT", predicate: fmt.Sprintf("NEW.scope_id='%s'::uuid", scope), deferred: deferred}
				remove := installUploadRollbackFault(t, pool, boundary)
				if _, err := pool.Exec(ctx, "ALTER FUNCTION fixture_upload_rollback() SET timezone='UTC'"); err != nil {
					t.Fatal(err)
				}
				before := rollbackRows(t, pool)
				baselineSeal := fencingIDRow(t, decodeFencingRows(t, []byte(before)), "metadata_retention_tombstones", "scope_id", prior.ID)
				assertUploadRowsEqual(t, fencingRollbackRows{"priorSeal": {priorSeal}}, fencingRollbackRows{"priorSeal": {baselineSeal}})
				started := datasetRollbackClock(t, pool)
				result, err := SealJobMetadataExpiry(ctx, local, prior.ProjectID, ids[0])
				finished := datasetRollbackClock(t, pool)
				if result != (MetadataRetentionSeal{}) {
					t.Fatal("failed metadata expiry exposed uncommitted scope authority")
				}
				pending := datasetRollbackPending(t, err, boundary)
				assertMetadataSealRows(t, before, pending, prior.ProjectID, scope, ids, started, finished)
				if rollbackRows(t, pool) != before {
					t.Fatal("failed metadata expiry changed prior seals, scope history or live work")
				}
				remove()
				started = datasetRollbackClock(t, pool)
				result, err = SealJobMetadataExpiry(ctx, local, prior.ProjectID, ids[0])
				finished = datasetRollbackClock(t, pool)
				if err != nil {
					t.Fatal("metadata expiry did not recover", err)
				}
				committed := rollbackRows(t, pool)
				want := assertMetadataSealRows(t, before, decodeFencingRows(t, []byte(committed)), prior.ProjectID, scope, ids, started, finished)
				if !reflect.DeepEqual(result, want) {
					t.Fatal("metadata seal changed exact scope, retry horizon or UTC clocks")
				}
				for _, id := range ids {
					if replay, err := SealJobMetadataExpiry(ctx, local, prior.ProjectID, id); err != nil || !reflect.DeepEqual(replay, want) || rollbackRows(t, pool) != committed {
						t.Fatal("scope replay changed metadata seal, history or authority", replay, err)
					}
				}
			})
		}
	}
}
