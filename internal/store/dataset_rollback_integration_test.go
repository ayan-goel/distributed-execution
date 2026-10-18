//go:build integration

package store

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func datasetRollbackFixture(t *testing.T) (*pgxpool.Pool, Principal, DatasetUploadRequest) {
	t.Helper()
	pool, p, prior, _, _ := datasetRemovalFixture(t)
	ctx := context.Background()
	bindings, err := ResolveDatasetNames(ctx, pool, p.ProjectID, []string{prior.Name})
	if err != nil {
		t.Fatal(err)
	}
	job, _ := admittedExample(t)
	job.Metadata.Project = p.Project
	job.Spec.Inputs = []spec.Input{{Dataset: prior.Name, MountPath: "/inputs/data"}}
	_, hash, err := job.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := SubmitJobResolved(ctx, pool, uuid.NewString(), hash, job, bindings); err != nil {
		t.Fatal(err)
	}
	var foreign string
	if err := pool.QueryRow(ctx, "INSERT INTO projects(name,cpu_quota,memory_quota_mib,concurrency_quota) VALUES('dataset-foreign',1000,1024,1) RETURNING id::text").Scan(&foreign); err != nil {
		t.Fatal(err)
	}
	other, err := CreateDatasetUpload(ctx, pool, DatasetUploadRequest{ProjectID: foreign, RequestID: uuid.NewString(), Name: "foreign-data", SizeBytes: 10240, SHA256: strings.Repeat("c", 64)})
	if err != nil {
		t.Fatal(err)
	}
	registered := DatasetRegistrationRequest{ProjectID: foreign, UploadID: other.ID, Version: "foreign-version", Manifest: datasetRollbackManifest()}
	if _, err := RegisterDataset(ctx, pool, registered, func(context.Context, objectstore.Object) error { return nil }); err != nil {
		t.Fatal(err)
	}
	return pool, p, DatasetUploadRequest{ProjectID: p.ProjectID, RequestID: uuid.NewString(), Name: "rollback-input", SizeBytes: 20480, SHA256: strings.Repeat("d", 64)}
}

func datasetRollbackManifest() DatasetManifest {
	return DatasetManifest{Format: "tar.v1", Files: []DatasetFile{{Path: "data/a.txt", SizeBytes: 3, SHA256: strings.Repeat("a", 64)}, {Path: "data/z.txt", SizeBytes: 7, SHA256: strings.Repeat("b", 64)}}}
}

func datasetRollbackClock(t *testing.T, pool *pgxpool.Pool) time.Time {
	t.Helper()
	var now time.Time
	if err := pool.QueryRow(context.Background(), "SELECT clock_timestamp()").Scan(&now); err != nil {
		t.Fatal(err)
	}
	return now
}

func datasetRollbackPending(t *testing.T, err error, boundary uploadRollbackBoundary) fencingRollbackRows {
	t.Helper()
	var failure *pgconn.PgError
	if !errors.As(err, &failure) || failure.Code != "PZ011" || failure.Message != "fixture upload rollback" {
		t.Fatal("dataset operation missed its exact write/commit fault", err)
	}
	var pending struct {
		Table, Operation string
		Pending          json.RawMessage
	}
	if err := json.Unmarshal([]byte(failure.Detail), &pending); err != nil {
		t.Fatal(err)
	}
	if pending.Table != boundary.table || pending.Operation != boundary.operation {
		t.Fatal("wrong dataset boundary", pending.Table, pending.Operation, boundary)
	}
	return decodeFencingRows(t, pending.Pending)
}

func assertDatasetDeclarationRows(t *testing.T, before string, rows fencingRollbackRows, request DatasetUploadRequest, started, finished time.Time) DatasetUploadRecord {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	row := fencingIDRow(t, rows, "dataset_uploads", "request_id", request.RequestID)
	id, ok := row["id"].(string)
	if !ok || !canonicalUUID(id) {
		t.Fatal("declaration lacks server-allocated UUID", row["id"])
	}
	key := "projects/" + request.ProjectID + "/datasets/uploads/" + id
	created := fencingTime(t, row["created_at"], started, finished)
	// Independently encode the immutable name/size/content claim. The generated
	// path must use server identity rather than a caller-controlled dataset name.
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%s\n%d\n%s", request.Name, request.SizeBytes, request.SHA256))))
	expected["dataset_uploads"] = append(expected["dataset_uploads"], map[string]any{"id": id, "project_id": request.ProjectID, "request_id": request.RequestID, "request_hash": digest, "name": request.Name, "size_bytes": json.Number(fmt.Sprint(request.SizeBytes)), "sha256": request.SHA256, "object_key": key, "created_at": row["created_at"]})
	assertUploadRowsEqual(t, expected, rows)
	return DatasetUploadRecord{ID: id, ProjectID: request.ProjectID, Name: request.Name, SizeBytes: request.SizeBytes, SHA256: request.SHA256, ObjectKey: key, CreatedAt: created.UTC()}
}

func assertDatasetRegistrationRows(t *testing.T, before string, rows fencingRollbackRows, upload DatasetUploadRecord, request DatasetRegistrationRequest, started, finished time.Time) DatasetRecord {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	row := fencingIDRow(t, rows, "datasets", "upload_id", upload.ID)
	id, ok := row["id"].(string)
	if !ok || !canonicalUUID(id) {
		t.Fatal("registration lacks server-allocated UUID", row["id"])
	}
	created := fencingTime(t, row["created_at"], started, finished)
	files := make([]any, 0, len(request.Manifest.Files))
	for _, file := range request.Manifest.Files {
		files = append(files, map[string]any{"path": file.Path, "sizeBytes": json.Number(fmt.Sprint(file.SizeBytes)), "sha256": file.SHA256})
	}
	expected["datasets"] = append(expected["datasets"], map[string]any{"id": id, "project_id": request.ProjectID, "name": upload.Name, "upload_id": upload.ID, "object_version": request.Version, "manifest": map[string]any{"format": "tar.v1", "files": files}, "created_at": row["created_at"]})
	assertUploadRowsEqual(t, expected, rows)
	return DatasetRecord{ID: id, ProjectID: request.ProjectID, Name: upload.Name, UploadID: upload.ID, Object: objectstore.Object{Key: upload.ObjectKey, Version: request.Version, Size: upload.SizeBytes, SHA256: upload.SHA256}, Manifest: request.Manifest, CreatedAt: created.UTC()}
}

func TestDatasetDeclarationAndRegistrationRollBackWriteAndDeferredCommit(t *testing.T) {
	for _, registration := range []bool{false, true} {
		for _, deferred := range []bool{false, true} {
			t.Run(fmt.Sprintf("registration_%t/commit_%t", registration, deferred), func(t *testing.T) {
				pool, _, request := datasetRollbackFixture(t)
				ctx := context.Background()
				boundary := uploadRollbackBoundary{table: "dataset_uploads", operation: "INSERT", predicate: fmt.Sprintf("NEW.request_id='%s'::uuid", request.RequestID), deferred: deferred}
				var upload DatasetUploadRecord
				register := DatasetRegistrationRequest{ProjectID: request.ProjectID, Version: "rollback-exact-version", Manifest: datasetRollbackManifest()}
				if registration {
					var err error
					upload, err = CreateDatasetUpload(ctx, pool, request)
					if err != nil {
						t.Fatal(err)
					}
					register.UploadID = upload.ID
					boundary.table, boundary.predicate = "datasets", fmt.Sprintf("NEW.upload_id='%s'::uuid", upload.ID)
				}
				// Freeze separate slice storage before production receives the request.
				// A mutated caller manifest must not also rewrite the expected result.
				expectedRegistration := register
				expectedRegistration.Manifest = datasetRollbackManifest()
				verified := 0
				verify := func(_ context.Context, object objectstore.Object) error {
					verified++
					want := objectstore.Object{Key: upload.ObjectKey, Version: register.Version, Size: upload.SizeBytes, SHA256: upload.SHA256}
					if object != want {
						t.Fatal("registration verified a different immutable object", object, want)
					}
					return nil
				}
				remove := installUploadRollbackFault(t, pool, boundary)
				before := rollbackRows(t, pool)
				started := datasetRollbackClock(t, pool)
				var err error
				if registration {
					var result DatasetRecord
					result, err = RegisterDataset(ctx, pool, register, verify)
					if !reflect.DeepEqual(result, DatasetRecord{}) || verified != 1 {
						t.Fatal("failed registration exposed a dataset or skipped verification", result.ID, verified)
					}
				} else {
					var result DatasetUploadRecord
					result, err = CreateDatasetUpload(ctx, pool, request)
					if result != (DatasetUploadRecord{}) {
						t.Fatal("failed declaration exposed write identity", result.ID)
					}
				}
				finished := datasetRollbackClock(t, pool)
				pending := datasetRollbackPending(t, err, boundary)
				if registration {
					assertDatasetRegistrationRows(t, before, pending, upload, expectedRegistration, started, finished)
				} else {
					assertDatasetDeclarationRows(t, before, pending, request, started, finished)
				}
				if rollbackRows(t, pool) != before {
					t.Fatal("dataset failure changed declarations, registered data, bindings or authorization")
				}
				remove()
				started = datasetRollbackClock(t, pool)
				if registration {
					result, err := RegisterDataset(ctx, pool, register, verify)
					finished = datasetRollbackClock(t, pool)
					committed := rollbackRows(t, pool)
					want := assertDatasetRegistrationRows(t, before, decodeFencingRows(t, []byte(committed)), upload, expectedRegistration, started, finished)
					if err != nil || !reflect.DeepEqual(result, want) || verified != 2 {
						t.Fatal("registration recovery lost exact version/manifest/time", result.ID, verified, err)
					}
					want.Replayed = true
					if replay, err := RegisterDataset(ctx, pool, register, verify); err != nil || !reflect.DeepEqual(replay, want) || verified != 2 || rollbackRows(t, pool) != committed {
						t.Fatal("registration replay changed identity or repeated verification", replay.ID, verified, err)
					}
					changed := register
					changed.Version = "changed-version"
					if result, err := RegisterDataset(ctx, pool, changed, verify); !errors.Is(err, ErrConflict) || !reflect.DeepEqual(result, DatasetRecord{}) || verified != 2 || rollbackRows(t, pool) != committed {
						t.Fatal("registration conflict exposed a dataset or mutated history", result.ID, verified, err)
					}
				} else {
					result, err := CreateDatasetUpload(ctx, pool, request)
					finished = datasetRollbackClock(t, pool)
					committed := rollbackRows(t, pool)
					want := assertDatasetDeclarationRows(t, before, decodeFencingRows(t, []byte(committed)), request, started, finished)
					if err != nil || result != want {
						t.Fatal("declaration recovery lost immutable claim/path/time", result.ID, err)
					}
					want.Replayed = true
					if replay, err := CreateDatasetUpload(ctx, pool, request); err != nil || replay != want || rollbackRows(t, pool) != committed {
						t.Fatal("declaration replay changed metadata", replay.ID, err)
					}
					changed := request
					changed.SHA256 = strings.Repeat("e", 64)
					if result, err := CreateDatasetUpload(ctx, pool, changed); !errors.Is(err, ErrConflict) || result != (DatasetUploadRecord{}) || rollbackRows(t, pool) != committed {
						t.Fatal("declaration conflict exposed a grant identity or mutated rows", result.ID, err)
					}
				}
			})
		}
	}
}

func assertDatasetRemovalRows(t *testing.T, before string, rows fencingRollbackRows, p Principal, dataset DatasetRecord, audit bool, started, finished time.Time) DatasetRemoval {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	row := fencingIDRow(t, rows, "dataset_tombstones", "dataset_id", dataset.ID)
	removed := fencingTime(t, row["removed_at"], started, finished)
	expected["dataset_tombstones"] = append(expected["dataset_tombstones"], map[string]any{"dataset_id": dataset.ID, "removed_at": row["removed_at"], "deleted_at": nil})
	if audit {
		action := "DATASET_REMOVED:" + dataset.ID
		event := fencingRow(t, rows, "audit_events", func(r map[string]any) bool { return r["action"] == action })
		var previous int64
		for _, prior := range expected["audit_events"] {
			previous = max(previous, fencingInt(t, prior["id"]))
		}
		// Identity sequences may advance despite rollback. Require a fresh ID,
		// while preserving every older audit row instead of assuming contiguous IDs.
		if fencingInt(t, event["id"]) <= previous {
			t.Fatal("dataset removal reused prior audit identity")
		}
		fencingTime(t, event["created_at"], started, finished)
		expected["audit_events"] = append(expected["audit_events"], map[string]any{"id": event["id"], "project_id": p.ProjectID, "token_id": p.TokenID, "action": action, "created_at": event["created_at"]})
	}
	assertUploadRowsEqual(t, expected, rows)
	return DatasetRemoval{DatasetID: dataset.ID, Name: dataset.Name, RemovedAt: removed.UTC()}
}

func TestDatasetRemovalRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for index, name := range []string{"tombstone", "audit", "commit"} {
		t.Run(name, func(t *testing.T) {
			pool, p, request := datasetRollbackFixture(t)
			ctx := context.Background()
			upload, err := CreateDatasetUpload(ctx, pool, request)
			if err != nil {
				t.Fatal(err)
			}
			registration := DatasetRegistrationRequest{ProjectID: p.ProjectID, UploadID: upload.ID, Version: "remove-exact-version", Manifest: datasetRollbackManifest()}
			dataset, err := RegisterDataset(ctx, pool, registration, func(context.Context, objectstore.Object) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			boundary := uploadRollbackBoundary{name: name, table: "dataset_tombstones", operation: "INSERT", predicate: fmt.Sprintf("NEW.dataset_id='%s'::uuid", dataset.ID), deferred: name == "commit"}
			if name == "audit" {
				boundary.table, boundary.predicate = "audit_events", fmt.Sprintf("NEW.action='DATASET_REMOVED:%s'", dataset.ID)
			}
			remove := installUploadRollbackFault(t, pool, boundary)
			before := rollbackRows(t, pool)
			started := datasetRollbackClock(t, pool)
			result, err := RequestDatasetRemoval(ctx, pool, p, dataset.ID)
			finished := datasetRollbackClock(t, pool)
			if result != (DatasetRemoval{}) {
				t.Fatal("failed removal exposed cleanup intent", result.DatasetID)
			}
			pending := datasetRollbackPending(t, err, boundary)
			assertDatasetRemovalRows(t, before, pending, p, dataset, index >= 1, started, finished)
			if rollbackRows(t, pool) != before {
				t.Fatal("dataset removal failure changed availability, bindings, audits or cleanup")
			}
			remove()
			started = datasetRollbackClock(t, pool)
			result, err = RequestDatasetRemoval(ctx, pool, p, dataset.ID)
			finished = datasetRollbackClock(t, pool)
			committed := rollbackRows(t, pool)
			want := assertDatasetRemovalRows(t, before, decodeFencingRows(t, []byte(committed)), p, dataset, true, started, finished)
			if err != nil || result != want {
				t.Fatal("removal recovery lost exact identity/time or acknowledged deletion", result.DatasetID, err)
			}
			want.Replayed = true
			if replay, err := RequestDatasetRemoval(ctx, pool, p, dataset.ID); err != nil || replay != want || rollbackRows(t, pool) != committed {
				t.Fatal("removal replay changed history or cleanup clocks", replay.DatasetID, err)
			}
			if bindings, err := ResolveDatasetNames(ctx, pool, p.ProjectID, []string{dataset.Name}); !errors.Is(err, ErrDatasetRemoved) || len(bindings) != 0 {
				t.Fatal("removed dataset still exposed resolved bindings", len(bindings), err)
			}
			if replay, err := CreateDatasetUpload(ctx, pool, request); !errors.Is(err, ErrDatasetRemoved) || replay != (DatasetUploadRecord{}) {
				t.Fatal("removed declaration exposed writable identity", replay.ID, err)
			}
			if replay, err := RegisterDataset(ctx, pool, registration, func(context.Context, objectstore.Object) error {
				t.Fatal("removed registration reverified bytes")
				return nil
			}); !errors.Is(err, ErrDatasetRemoved) || !reflect.DeepEqual(replay, DatasetRecord{}) || rollbackRows(t, pool) != committed {
				t.Fatal("removed registration exposed data or mutated cleanup", replay.ID, err)
			}
		})
	}
}
