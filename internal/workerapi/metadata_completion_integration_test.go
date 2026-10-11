//go:build integration

package workerapi

import (
	"context"
	"testing"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"dispatch.local/dispatch/internal/store"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestMTLSExpiredCompletionReplayReturnsTerminalWithoutManifest(t *testing.T) {
	pool, client, request, calls := completionRPCFixture(t)
	ctx := context.Background()
	first, err := client.CompleteAttempt(ctx, request)
	if err != nil || first.GetDecision() != pb.Decision_ACCEPTED || len(first.GetAcceptedManifestJson()) == 0 {
		t.Fatal("fixture did not publish success", first, err)
	}
	var project string
	if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs WHERE id=$1", request.Authority.JobId).Scan(&project); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// Advance only the disposable fixture's immutable clock; production sealing
	// still enforces terminal age and acknowledged artifact deletion.
	if _, err := tx.Exec(ctx, "SET CONSTRAINTS ALL IMMEDIATE; ALTER TABLE jobs DISABLE TRIGGER protect_job_terminal_clock"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "UPDATE jobs SET terminal_at=clock_timestamp()-interval '91 days' WHERE id=$1", request.Authority.JobId); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "ALTER TABLE jobs ENABLE TRIGGER protect_job_terminal_clock"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '91 days' WHERE id=$1", request.Authority.AttemptId); err != nil {
		t.Fatal(err)
	}
	if _, err := store.TombstoneExpiredArtifacts(ctx, pool, project, 10); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE artifact_tombstones SET deleted_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.SealJobMetadataExpiry(ctx, pool, project, request.Authority.JobId); err != nil {
		t.Fatal(err)
	}
	for round := range 2 {
		if round == 1 {
			if result, err := store.CompactJobMetadata(ctx, pool, project, request.Authority.JobId); err != nil || !result.ScopeDone {
				t.Fatal("RPC fixture did not reclaim expired payloads", result, err)
			}
		}
		reply, err := client.CompleteAttempt(ctx, request)
		if err != nil || reply.GetDecision() != pb.Decision_ALREADY_TERMINAL || reply.GetState() != pb.AttemptState_SUCCEEDED || len(reply.GetAcceptedManifestJson()) != 0 {
			t.Fatal("expired RPC returned payload or ambiguous outcome", reply, err)
		}
	}
	changed := proto.Clone(request).(*pb.CompleteAttemptRequest)
	changed.CompletionId = uuid.NewString()
	if _, err := client.CompleteAttempt(ctx, changed); status.Code(err) != codes.AlreadyExists {
		t.Fatal("expired RPC forgot completion UUID", err)
	}
	changed = proto.Clone(request).(*pb.CompleteAttemptRequest)
	changed.LogsComplete = !changed.LogsComplete
	signWireCompletion(t, changed)
	if _, err := client.CompleteAttempt(ctx, changed); status.Code(err) != codes.AlreadyExists {
		t.Fatal("expired RPC forgot completion digest", err)
	}
	if calls.Load() != 1 {
		t.Fatal("expired RPC contacted unavailable object storage", calls.Load())
	}
	if _, err := pool.Exec(ctx, "UPDATE worker_credentials SET revoked_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CompleteAttempt(ctx, request); status.Code(err) != codes.Unauthenticated {
		t.Fatal("expired RPC bypassed credential revocation", err)
	}
}
