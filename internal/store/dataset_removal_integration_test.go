//go:build integration

package store

import (
	"context"
	"errors"
	"strings"
	"testing"

	"dispatch.local/dispatch/internal/objectstore"
	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func datasetRemovalFixture(t *testing.T) (*pgxpool.Pool, Principal, DatasetRecord, DatasetUploadRequest, DatasetRegistrationRequest) {
	t.Helper()
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var project string
	if err := pool.QueryRow(ctx, `INSERT INTO projects(name,cpu_quota,memory_quota_mib,concurrency_quota)
        VALUES('dataset-removal',4000,8192,4) RETURNING id::text`).Scan(&project); err != nil {
		t.Fatal(err)
	}
	token, _, err := IssueToken(ctx, pool, "dataset-removal", RoleOperator)
	if err != nil {
		t.Fatal(err)
	}
	principal, err := Authenticate(ctx, pool, token)
	if err != nil {
		t.Fatal(err)
	}
	uploadRequest := DatasetUploadRequest{ProjectID: project, RequestID: uuid.NewString(), Name: "input-v1", SizeBytes: 3, SHA256: strings.Repeat("a", 64)}
	upload, err := CreateDatasetUpload(ctx, pool, uploadRequest)
	if err != nil {
		t.Fatal(err)
	}
	registration := DatasetRegistrationRequest{ProjectID: project, UploadID: upload.ID, Version: "registered-version",
		Manifest: DatasetManifest{Format: "tar.v1", Files: []DatasetFile{{Path: "data.txt", SizeBytes: 3, SHA256: strings.Repeat("b", 64)}}}}
	record, err := RegisterDataset(ctx, pool, registration, func(context.Context, objectstore.Object) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	return pool, principal, record, uploadRequest, registration
}

func TestDatasetRemovalIsDurableAuditedAndBlocksStaleAdmission(t *testing.T) {
	pool, p, dataset, upload, registration := datasetRemovalFixture(t)
	ctx := context.Background()
	bindings, err := ResolveDatasetNames(ctx, pool, p.ProjectID, []string{dataset.Name})
	if err != nil {
		t.Fatal(err)
	}
	first, err := RequestDatasetRemoval(ctx, pool, p, dataset.ID)
	if err != nil || first.DatasetID != dataset.ID || first.Name != dataset.Name || first.RemovedAt.IsZero() || first.DeletedAt != nil || first.Replayed {
		t.Fatal("removal did not persist pending cleanup", first, err)
	}
	replay, err := RequestDatasetRemoval(ctx, pool, p, dataset.ID)
	if err != nil || !replay.Replayed || !replay.RemovedAt.Equal(first.RemovedAt) {
		t.Fatal("uncertain removal did not replay", replay, err)
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM audit_events WHERE action=$1", "DATASET_REMOVED:"+dataset.ID).Scan(&count); err != nil || count != 1 {
		t.Fatal("removal audit was missing or duplicated", count, err)
	}
	if _, err := ResolveDatasetNames(ctx, pool, p.ProjectID, []string{dataset.Name}); !errors.Is(err, ErrDatasetRemoved) {
		t.Fatal("removed dataset resolved", err)
	}
	if _, err := CreateDatasetUpload(ctx, pool, upload); !errors.Is(err, ErrDatasetRemoved) {
		t.Fatal("removed upload received fresh write authority", err)
	}
	if _, err := RegisterDataset(ctx, pool, registration, func(context.Context, objectstore.Object) error {
		t.Fatal("removed registration reverified")
		return nil
	}); !errors.Is(err, ErrDatasetRemoved) {
		t.Fatal("removed registration replay reported usable bytes", err)
	}
	job, hash := admittedExample(t)
	job.Metadata.Project = p.Project
	job.Spec.Inputs = []spec.Input{{Dataset: dataset.Name, MountPath: "/inputs/data"}}
	if _, err := SubmitJobResolved(ctx, pool, uuid.NewString(), hash, job, bindings); !errors.Is(err, ErrDatasetRemoved) {
		t.Fatal("stale resolver result admitted a removed dataset", err)
	}
	sweep := spec.Sweep{APIVersion: spec.APIVersion, Kind: "Sweep", Metadata: job.Metadata,
		Spec: spec.SweepSpec{JobTemplate: job, Matrix: map[string][]string{"SEED": {"1", "2"}}, MaxConcurrent: 1}}
	if _, err := SubmitSweepResolved(ctx, pool, uuid.NewString(), hash, sweep, bindings); !errors.Is(err, ErrDatasetRemoved) {
		t.Fatal("stale resolver result admitted a sweep with a removed dataset", err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM jobs").Scan(&count); err != nil || count != 0 {
		t.Fatal("rejected admission left runnable work", count, err)
	}
	if err := pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM sweeps)+(SELECT count(*) FROM idempotency_keys)").Scan(&count); err != nil || count != 0 {
		t.Fatal("rejected admission left sweep or replay identity", count, err)
	}
}

func TestDatasetRemovalPreservesReferencedJobsAndAuthorization(t *testing.T) {
	pool, p, dataset, _, _ := datasetRemovalFixture(t)
	ctx := context.Background()
	bindings, err := ResolveDatasetNames(ctx, pool, p.ProjectID, []string{dataset.Name})
	if err != nil {
		t.Fatal(err)
	}
	job, hash := admittedExample(t)
	job.Metadata.Project = p.Project
	job.Spec.Inputs = []spec.Input{{Dataset: dataset.Name, MountPath: "/inputs/data"}}
	queued, err := SubmitJobResolved(ctx, pool, uuid.NewString(), hash, job, bindings)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := RequestDatasetRemoval(ctx, pool, p, dataset.ID); !errors.Is(err, ErrDatasetInUse) {
		t.Fatal("referenced dataset removed", err)
	}
	if inputs, err := LoadJobInputs(ctx, pool, p.ProjectID, queued.ID, job.Spec.Inputs); err != nil || len(inputs) != 1 || inputs[0].Dataset.ID != dataset.ID {
		t.Fatal("failed removal changed immutable input", inputs, err)
	}
	reader := p
	reader.Role = RoleRead
	if _, err := RequestDatasetRemoval(ctx, pool, reader, dataset.ID); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("reader removed a dataset", err)
	}
	if err := RevokeToken(ctx, pool, p.Project, p.TokenID); err != nil {
		t.Fatal(err)
	}
	if _, err := RequestDatasetRemoval(ctx, pool, p, dataset.ID); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("revoked operator mutated dataset", err)
	}
}
