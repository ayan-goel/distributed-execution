//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"dispatch.local/dispatch/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func seedServerRetentionArtifact(t *testing.T, pool *pgxpool.Pool, objects *objectstore.Store) (string, store.ArtifactObject) {
	t.Helper()
	ctx := context.Background()
	attempt := seedServerReaperAttempt(t, pool)
	var a store.AttemptAuthority
	var worker store.WorkerIdentity
	if err := pool.QueryRow(ctx, `SELECT a.job_id::text,a.id::text,a.generation,a.worker_id::text,a.session_id::text,c.id::text
		FROM attempts a JOIN worker_credentials c ON c.worker_id=a.worker_id WHERE a.id=$1`, attempt).Scan(&a.JobID, &a.AttemptID, &a.Generation, &a.WorkerID, &a.SessionID, &worker.CredentialID); err != nil {
		t.Fatal(err)
	}
	worker.WorkerID = a.WorkerID
	code := int32(0)
	for _, phase := range []store.PhaseReport{
		{Authority: a, EventID: uuid.NewString(), Phase: "STARTING"},
		{Authority: a, EventID: uuid.NewString(), Phase: "FINALIZING", ContainerID: strings.Repeat("b", 64), ExitCode: &code},
	} {
		if result, err := store.ReportPhase(ctx, pool, worker, phase); err != nil || result.Decision != "ACCEPTED" {
			t.Fatal(result, err)
		}
	}
	body := []byte("retained diagnostic output")
	sum := sha256.Sum256(body)
	upload, err := store.CreateUpload(ctx, pool, worker, store.UploadRequest{Authority: a, RequestID: uuid.NewString(), Kind: "OUTPUT", LogicalName: "predictions", SizeBytes: int64(len(body)), SHA256: hex.EncodeToString(sum[:]), PartCount: 1})
	if err != nil || upload.Upload == nil {
		t.Fatal(upload, err)
	}
	object := store.ArtifactObject{Key: upload.Upload.ObjectKey, Version: "fixture-version", SizeBytes: int64(len(body)), SHA256: hex.EncodeToString(sum[:])}
	if objects != nil {
		grant, err := objects.PresignUpload(ctx, object.Key, object.SizeBytes, object.SHA256, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		r, err := http.NewRequestWithContext(ctx, grant.Method, grant.URL, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		r.Header = grant.Headers.Clone()
		response, err := (&http.Client{Timeout: 5 * time.Second}).Do(r)
		if err != nil {
			t.Fatal("fixture upload failed")
		}
		_, _ = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
		object.Version = response.Header.Get("X-Amz-Version-Id")
		if response.StatusCode != http.StatusOK || object.Version == "" || object.Version == "null" {
			t.Fatal("fixture upload did not create an immutable version")
		}
	}
	verified, err := store.FinalizeUpload(ctx, pool, worker, store.FinalizeUploadRequest{Authority: a, RequestID: uuid.NewString(), UploadID: upload.Upload.UploadID, Object: object}, func(ctx context.Context, o store.ArtifactObject) error {
		if objects == nil {
			return nil
		}
		return objects.Verify(ctx, objectstore.Object{Key: o.Key, Version: o.Version, Size: o.SizeBytes, SHA256: o.SHA256})
	})
	if err != nil || verified.Artifact == nil {
		t.Fatal(verified, err)
	}
	completion := store.CompletionRequest{Authority: a, CompletionID: uuid.NewString(), Reason: "OUTPUT_INVALID", ExitCode: &code, Stopped: true}
	completion.PayloadSHA256, err = store.CompletionDigest(completion)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := store.CompleteAttempt(ctx, pool, worker, completion); err != nil || result.State != "FAILED" {
		t.Fatal(result, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '8 days' WHERE id=$1", a.AttemptID); err != nil {
		t.Fatal(err)
	}
	return verified.Artifact.ArtifactID, object
}

func waitForRetention(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(6 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("retention condition did not become true")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func startRetentionServer(t *testing.T, extra ...string) (*lockedBuffer, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	logs := &lockedBuffer{}
	done := make(chan error, 1)
	args := append([]string{"serve", "--dev-insecure", "--listen", "127.0.0.1:0", "--allow-registry", "index.docker.io", "--retention-interval", "1s"}, extra...)
	go func() { done <- run(ctx, args, logs) }()
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error("retention server failed", err)
			}
		case <-time.After(3 * time.Second):
			t.Error("retention server did not stop promptly")
		}
	}
	t.Cleanup(stop)
	waitForRetention(t, func() bool { return strings.Contains(logs.String(), "http_listening") })
	return logs, stop
}

func ageServerRetentionFixture(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	// Advance only disposable fixture timestamps; production tombstones remain
	// immutable and enforce the complete download-grant grace period.
	if _, err := pool.Exec(context.Background(), `ALTER TABLE artifact_tombstones DISABLE TRIGGER protect_artifact_tombstone;
		UPDATE artifact_tombstones SET created_at=clock_timestamp()-interval '3 minutes';
		ALTER TABLE artifact_tombstones ENABLE TRIGGER protect_artifact_tombstone`); err != nil {
		t.Fatal(err)
	}
}
