//go:build integration

package store

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
)

func rollbackArtifactRetention(t *testing.T, ctx context.Context, tx pgx.Tx) {
	t.Helper()
	rollbackMultipartRetention(t, ctx, tx)
	down, err := os.ReadFile("../../migrations/0024_artifact_retention.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "DELETE FROM schema_migrations WHERE name='0024_artifact_retention.up.sql'"); err != nil {
		t.Fatal(err)
	}
}

func TestRetentionMigrationPreservesAuthorityAndVerifiedObjects(t *testing.T) {
	pool, _, r := completedOutputFixture(t)
	ctx := context.Background()
	snapshot := func() string {
		t.Helper()
		var value string
		if err := pool.QueryRow(ctx, `SELECT jsonb_build_object('attempt',to_jsonb(at),'artifact',to_jsonb(a),'job',to_jsonb(j))::text
            FROM artifacts a JOIN artifact_uploads u ON u.upload_id=a.upload_id JOIN attempts at ON at.id=u.attempt_id JOIN jobs j ON j.id=u.job_id
            WHERE a.id=$1`, r.Outputs[0].ArtifactID).Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	before := snapshot()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	rollbackArtifactRetention(t, ctx, tx)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if snapshot() != before {
		t.Fatal("retention migration changed live authority or immutable bytes")
	}
	for _, column := range []string{"job_retention_seconds", "success_retention_seconds", "failure_retention_seconds", "orphan_retention_seconds"} {
		// Column names are fixed test literals, never operator-provided SQL.
		for _, value := range []string{"0", "315360001"} {
			if _, err := pool.Exec(ctx, "UPDATE projects SET "+column+"="+value); err == nil {
				t.Fatal("database accepted out-of-range retention", column, value)
			}
		}
	}
}

func TestRetentionDowngradePreservesCustomPolicyAndCleanupIdentity(t *testing.T) {
	for _, tombstone := range []bool{false, true} {
		name := "custom-policy"
		if tombstone {
			name = "tombstone"
		}
		t.Run(name, func(t *testing.T) {
			pool, id, r := completedOutputFixture(t)
			ctx := context.Background()
			if tombstone {
				if result, err := CompleteAttempt(ctx, pool, id, r); err != nil || result.State != "SUCCEEDED" {
					t.Fatal(result, err)
				}
				if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '31 days'"); err != nil {
					t.Fatal(err)
				}
				if _, err := pool.Exec(ctx, "INSERT INTO artifact_tombstones(artifact_id) VALUES($1)", r.Outputs[0].ArtifactID); err != nil {
					t.Fatal(err)
				}
			} else if _, err := pool.Exec(ctx, "UPDATE projects SET job_retention_seconds=86400"); err != nil {
				t.Fatal(err)
			}
			down, err := os.ReadFile("../../migrations/0024_artifact_retention.down.sql")
			if err != nil {
				t.Fatal(err)
			}
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer rollback(tx)
			if _, err := tx.Exec(ctx, string(down)); err == nil {
				t.Fatal("downgrade silently discarded retention state")
			}
		})
	}
}
