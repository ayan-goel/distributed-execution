//go:build integration

package store

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func assertRetentionPolicyRows(t *testing.T, before string, rows fencingRollbackRows, project string, policy RetentionPolicy, audited bool, started, finished time.Time) {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	setFencingFields(fencingIDRow(t, expected, "projects", "id", project), map[string]any{"job_retention_seconds": policy.JobSeconds, "success_retention_seconds": policy.SuccessfulArtifactSeconds, "failure_retention_seconds": policy.FailedArtifactSeconds, "orphan_retention_seconds": policy.OrphanUploadSeconds})
	if audited {
		event := fencingRow(t, rows, "audit_events", func(row map[string]any) bool {
			return row["project_id"] == project && row["action"] == "RETENTION_POLICY_UPDATED"
		})
		var previous int64
		for _, row := range expected["audit_events"] {
			previous = max(previous, fencingInt(t, row["id"]))
		}
		// Audit identity sequences are not rolled back. Preserve previous rows and
		// require a fresh event without assuming contiguous sequence numbers.
		if fencingInt(t, event["id"]) <= previous {
			t.Fatal("policy change reused an existing audit identity")
		}
		fencingTime(t, event["created_at"], started, finished)
		expected["audit_events"] = append(expected["audit_events"], map[string]any{"id": event["id"], "project_id": project, "token_id": nil, "action": "RETENTION_POLICY_UPDATED", "created_at": event["created_at"]})
	}
	assertUploadRowsEqual(t, expected, rows)
}

func TestRetentionPolicyRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for index, name := range []string{"policy", "audit", "commit"} {
		t.Run(name, func(t *testing.T) {
			pool, worker, request := completedOutputFixture(t)
			ctx := context.Background()
			if result, err := CompleteAttempt(ctx, pool, worker, request); err != nil || result.State != "SUCCEEDED" {
				t.Fatal("retained canonical result fixture", result.State, err)
			}
			// Backdate only the completed attempt to establish old retention evidence
			// without sleeping; the already-sealed expiry must survive policy changes.
			if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '31 days' WHERE id=$1", request.Authority.AttemptID); err != nil {
				t.Fatal(err)
			}
			var project string
			if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs WHERE id=$1", request.Authority.JobID).Scan(&project); err != nil {
				t.Fatal(err)
			}
			if targets, err := TombstoneExpiredArtifacts(ctx, pool, project, 10); err != nil || len(targets) != 1 {
				t.Fatal("preexisting sealed artifact expiry fixture", len(targets), err)
			}
			addSchedulerProject(t, pool, worker)
			active := queueAcquisitionJob(t, pool, nil)
			acquireSchedulerJob(t, pool, worker, request.Authority.SessionID, active.ID)
			queueAcquisitionJob(t, pool, nil)
			if _, _, err := IssueToken(ctx, pool, "research", RoleOperator); err != nil {
				t.Fatal(err)
			}
			policy := RetentionPolicy{JobSeconds: 12345, SuccessfulArtifactSeconds: 678, FailedArtifactSeconds: 901, OrphanUploadSeconds: 2345}
			boundary := uploadRollbackBoundary{name: name, table: "projects", operation: "UPDATE", predicate: fmt.Sprintf("NEW.id='%s'::uuid", project), deferred: name == "commit"}
			if name == "audit" {
				boundary.table, boundary.operation, boundary.predicate = "audit_events", "INSERT", fmt.Sprintf("NEW.project_id='%s'::uuid AND NEW.action='RETENTION_POLICY_UPDATED'", project)
			}
			remove := installUploadRollbackFault(t, pool, boundary)
			before := rollbackRows(t, pool)
			started := datasetRollbackClock(t, pool)
			err := SetRetentionPolicy(ctx, pool, project, policy)
			finished := datasetRollbackClock(t, pool)
			pending := datasetRollbackPending(t, err, boundary)
			assertRetentionPolicyRows(t, before, pending, project, policy, index >= 1, started, finished)
			if rollbackRows(t, pool) != before {
				t.Fatal("policy failure changed retention, sealed expiry, history or work authority")
			}
			remove()
			started = datasetRollbackClock(t, pool)
			err = SetRetentionPolicy(ctx, pool, project, policy)
			finished = datasetRollbackClock(t, pool)
			if err != nil {
				t.Fatal("retention policy did not recover", err)
			}
			committed := rollbackRows(t, pool)
			assertRetentionPolicyRows(t, before, decodeFencingRows(t, []byte(committed)), project, policy, true, started, finished)
			if current, err := GetRetentionPolicy(ctx, pool, project); err != nil || current != policy || rollbackRows(t, pool) != committed {
				t.Fatal("recovered policy read lost values or changed metadata", current, err)
			}
			if other, err := GetRetentionPolicy(ctx, pool, lastSchedulerProject); err != nil || other != DefaultRetentionPolicy() || rollbackRows(t, pool) != committed {
				t.Fatal("retention policy crossed the project boundary", other, err)
			}
		})
	}
}
