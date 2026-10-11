//go:build integration

package main

import (
	"context"
	"strings"
	"testing"

	"dispatch.local/dispatch/internal/objectstore"
	"dispatch.local/dispatch/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func seedServerMultipartRetention(t *testing.T, pool *pgxpool.Pool, objects *objectstore.Store) (store.UploadRecord, objectstore.MultipartUpload) {
	t.Helper()
	ctx := context.Background()
	attempt := seedServerReaperAttempt(t, pool)
	var authority store.AttemptAuthority
	var worker store.WorkerIdentity
	if err := pool.QueryRow(ctx, `SELECT a.job_id::text,a.id::text,a.generation,a.worker_id::text,a.session_id::text,c.id::text
        FROM attempts a JOIN worker_credentials c ON c.worker_id=a.worker_id WHERE a.id=$1`, attempt).Scan(&authority.JobID, &authority.AttemptID, &authority.Generation, &authority.WorkerID, &authority.SessionID, &worker.CredentialID); err != nil {
		t.Fatal(err)
	}
	worker.WorkerID = authority.WorkerID
	code := int32(0)
	for _, phase := range []store.PhaseReport{{Authority: authority, EventID: uuid.NewString(), Phase: "STARTING"}, {Authority: authority, EventID: uuid.NewString(), Phase: "FINALIZING", ContainerID: strings.Repeat("b", 64), ExitCode: &code}} {
		if result, err := store.ReportPhase(ctx, pool, worker, phase); err != nil || result.Decision != "ACCEPTED" {
			t.Fatal(result, err)
		}
	}
	request := store.UploadRequest{Authority: authority, RequestID: uuid.NewString(), Kind: "OUTPUT", LogicalName: "predictions", SizeBytes: (5 << 20) + 3, SHA256: strings.Repeat("a", 64), PartSizeBytes: 5 << 20, PartCount: 2}
	declared, err := store.CreateUpload(ctx, pool, worker, request)
	if err != nil || declared.Upload == nil {
		t.Fatal(declared, err)
	}
	backend := objectstore.MultipartUpload{Key: declared.Upload.ObjectKey, UploadID: "bound-backend"}
	if objects != nil {
		// Leave the successful backend initialization unbound, matching a reply
		// lost before the control plane can record its backend upload ID.
		backend, err = objects.BeginIdentifiedMultipart(ctx, declared.Upload.ObjectKey, request.SizeBytes, request.PartSizeBytes, declared.Upload.InitializationID)
		if err != nil {
			t.Fatal(err)
		}
	} else {
		declared, err = store.BindMultipartUpload(ctx, pool, worker, request, backend.UploadID)
		if err != nil || declared.Upload == nil {
			t.Fatal(declared, err)
		}
	}
	completion := store.CompletionRequest{Authority: authority, CompletionID: uuid.NewString(), Reason: "OUTPUT_INVALID", ExitCode: &code, Stopped: true}
	completion.PayloadSHA256, err = store.CompletionDigest(completion)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := store.CompleteAttempt(ctx, pool, worker, completion); err != nil || result.State != "FAILED" {
		t.Fatal(result, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '25 hours' WHERE id=$1", attempt); err != nil {
		t.Fatal(err)
	}
	return *declared.Upload, backend
}
