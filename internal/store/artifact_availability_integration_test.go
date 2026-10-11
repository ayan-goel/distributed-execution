//go:build integration

package store

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
)

func TestArtifactAvailabilityScopesExpirationAndValidatesBounds(t *testing.T) {
	pool, worker, completion := completedOutputFixture(t)
	ctx := context.Background()
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs WHERE id=$1", completion.Authority.JobID).Scan(&project); err != nil {
		t.Fatal(err)
	}
	id := completion.Outputs[0].ArtifactID
	for _, ids := range [][]string{{"bad"}, {id, id}, make([]string, MaxLogPageSize+1)} {
		if err := CheckArtifactAvailability(ctx, nil, project, ids); !errors.Is(err, ErrInvalid) {
			t.Fatal("invalid availability check reached storage", err)
		}
	}
	if err := CheckArtifactAvailability(ctx, nil, "bad", nil); !errors.Is(err, ErrInvalid) {
		t.Fatal("invalid project accepted", err)
	}
	if err := CheckArtifactAvailability(ctx, nil, project, nil); err != nil {
		t.Fatal("empty response required a database read", err)
	}
	if err := CheckArtifactAvailability(ctx, pool, project, []string{id}); err != nil {
		t.Fatal("verified artifact unavailable", err)
	}
	if result, err := CompleteAttempt(ctx, pool, worker, completion); err != nil || result.State != "SUCCEEDED" {
		t.Fatal(result, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '31 days'"); err != nil {
		t.Fatal(err)
	}
	if tombstones, err := TombstoneExpiredArtifacts(ctx, pool, project, 10); err != nil || len(tombstones) != 1 {
		t.Fatal(tombstones, err)
	}
	for range 2 {
		if err := CheckArtifactAvailability(ctx, pool, project, []string{id}); !errors.Is(err, ErrArtifactExpired) {
			t.Fatal("expired identity available", err)
		}
		if err := CheckArtifactAvailability(ctx, pool, uuid.NewString(), []string{id}); !errors.Is(err, ErrNotFound) {
			t.Fatal("foreign expiration disclosed", err)
		}
		if err := CheckArtifactAvailability(ctx, pool, project, []string{id, uuid.NewString()}); !errors.Is(err, ErrNotFound) {
			t.Fatal("mixed missing batch disclosed expiration", err)
		}
		if _, err := pool.Exec(ctx, "UPDATE artifact_tombstones SET deleted_at=clock_timestamp() WHERE deleted_at IS NULL"); err != nil {
			t.Fatal(err)
		}
	}
}
