//go:build integration

package main

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"dispatch.local/dispatch/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func seedServerRetentionDataset(t *testing.T, pool *pgxpool.Pool, objects *objectstore.Store, name string) (store.Principal, store.DatasetRecord) {
	t.Helper()
	ctx := context.Background()
	token, _, err := store.IssueToken(ctx, pool, "research", store.RoleOperator)
	if err != nil {
		t.Fatal(err)
	}
	p, err := store.Authenticate(ctx, pool, token)
	if err != nil {
		t.Fatal(err)
	}
	hash := func(b []byte) string { sum := sha256.Sum256(b); return hex.EncodeToString(sum[:]) }
	var archive bytes.Buffer
	tw := tar.NewWriter(&archive)
	if err := tw.WriteHeader(&tar.Header{Name: "data.txt", Mode: 0600, Size: 3}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	upload, err := store.CreateDatasetUpload(ctx, pool, store.DatasetUploadRequest{ProjectID: p.ProjectID, RequestID: uuid.NewString(), Name: name, SizeBytes: int64(archive.Len()), SHA256: hash(archive.Bytes())})
	if err != nil {
		t.Fatal(err)
	}
	version := "fixture-version"
	if objects != nil {
		grant, err := objects.PresignUpload(ctx, upload.ObjectKey, upload.SizeBytes, upload.SHA256, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		r, err := http.NewRequestWithContext(ctx, grant.Method, grant.URL, bytes.NewReader(archive.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		r.Header = grant.Headers.Clone()
		response, err := (&http.Client{Timeout: 5 * time.Second}).Do(r)
		if err != nil {
			t.Fatal("fixture dataset upload failed")
		}
		_, _ = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
		version = response.Header.Get("X-Amz-Version-Id")
		if response.StatusCode != 200 || version == "" || version == "null" {
			t.Fatal("fixture dataset upload did not create an immutable version")
		}
	}
	dataset, err := store.RegisterDataset(ctx, pool, store.DatasetRegistrationRequest{ProjectID: p.ProjectID, UploadID: upload.ID, Version: version,
		Manifest: store.DatasetManifest{Format: "tar.v1", Files: []store.DatasetFile{{Path: "data.txt", SizeBytes: 3, SHA256: hash([]byte("abc"))}}}}, func(ctx context.Context, o objectstore.Object) error {
		if objects == nil {
			return nil
		}
		return objects.Verify(ctx, o)
	})
	if err != nil {
		t.Fatal(err)
	}
	return p, dataset
}

func ageServerDatasetRemovalFixture(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	// Age only disposable fixture authority to test the full grant grace
	// without waiting two minutes; production identity protection stays enabled.
	if _, err := pool.Exec(context.Background(), `ALTER TABLE dataset_tombstones DISABLE TRIGGER protect_dataset_tombstone;
        UPDATE dataset_tombstones SET removed_at=clock_timestamp()-interval '3 minutes';
        ALTER TABLE dataset_tombstones ENABLE TRIGGER protect_dataset_tombstone`); err != nil {
		t.Fatal(err)
	}
}
