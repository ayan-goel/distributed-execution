//go:build integration

package store

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/objectstore"
	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestJobAdmissionRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	boundaries := []rollbackBoundary{
		{name: "request_key", table: "idempotency_keys", predicate: "NEW.endpoint='/v1/jobs'", prefix: []int64{1, 0, 0, 0, 0}},
		{name: "job", table: "jobs", predicate: "true", prefix: []int64{1, 0, 1, 0, 0}},
		{name: "input_0", table: "job_inputs", predicate: "NEW.position=0", prefix: []int64{1, 0, 1, 1, 0}},
		{name: "input_1", table: "job_inputs", predicate: "NEW.position=1", prefix: []int64{1, 0, 1, 2, 0}},
		{name: "event", table: "job_events", predicate: "true", prefix: []int64{1, 0, 1, 2, 1}},
		{name: "deferred_commit", table: "jobs", predicate: "true", deferred: true, prefix: []int64{1, 0, 1, 2, 1}},
	}
	for _, boundary := range boundaries {
		t.Run(boundary.name, func(t *testing.T) {
			pool, _, _ := readyAcquisitionWorker(t)
			ctx := context.Background()
			unrelated := queueAcquisitionJob(t, pool, nil)
			upload, err := CreateDatasetUpload(ctx, pool, DatasetUploadRequest{ProjectID: unrelated.ProjectID, RequestID: uuid.NewString(), Name: "job-rollback-input", SizeBytes: 4096, SHA256: strings.Repeat("a", 64)})
			if err != nil {
				t.Fatal(err)
			}
			// Metadata verification enables admission's binding writes. Real storage-byte
			// verification is exercised by the independent dataset transfer gates.
			dataset, err := RegisterDataset(ctx, pool, DatasetRegistrationRequest{ProjectID: unrelated.ProjectID, UploadID: upload.ID, Version: "frozen-job-input", Manifest: DatasetManifest{Format: "tar.v1", Files: []DatasetFile{{Path: "data", SizeBytes: 3, SHA256: strings.Repeat("b", 64)}}}}, func(context.Context, objectstore.Object) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			job, _ := admittedExample(t)
			job.Spec.Resources = spec.Resources{CPUMillis: 1234, MemoryMiB: 1536, ScratchMiB: 3072}
			job.Spec.Priority = 2
			job.Spec.Inputs = []spec.Input{{Dataset: dataset.Name, MountPath: "/inputs/first"}, {Dataset: dataset.Name, MountPath: "/inputs/second"}}
			original := job
			original.Spec.Image = "registry.example.org/eval:before-resolution"
			_, requestHash, err := original.Canonical()
			if err != nil {
				t.Fatal(err)
			}
			canonical, executionHash, err := job.Canonical()
			if err != nil {
				t.Fatal(err)
			}
			if requestHash == executionHash {
				t.Fatal("fixture must distinguish submission and resolved execution hashes")
			}
			bindings := []DatasetBinding{{ID: dataset.ID, Name: dataset.Name}, {ID: dataset.ID, Name: dataset.Name}}
			before := rollbackRows(t, pool)
			var initial []int64
			if err := pool.QueryRow(ctx, sweepRollbackCountsSQL).Scan(&initial); err != nil {
				t.Fatal(err)
			}
			remove := installAdmissionRollbackFault(t, pool, boundary)
			_, err = SubmitJobResolved(ctx, pool, "job-rollback-recovery", requestHash, job, bindings)
			var pgerr *pgconn.PgError
			if !errors.As(err, &pgerr) || pgerr.Code != "PZ001" || pgerr.Message != "fixture admission rollback" {
				t.Fatal("job admission did not reach injected boundary", err)
			}
			var pending []int64
			if err := json.Unmarshal([]byte(pgerr.Detail), &pending); err != nil {
				t.Fatal(err)
			}
			expected := append([]int64(nil), initial...)
			for i, delta := range boundary.prefix {
				expected[i] += delta
			}
			if !reflect.DeepEqual(pending, expected) {
				t.Fatal("fault observed the wrong write prefix", pending, expected)
			}
			if rollbackRows(t, pool) != before {
				t.Fatal("failed job admission changed stored rows")
			}
			remove()
			var started, finished time.Time
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&started); err != nil {
				t.Fatal(err)
			}
			created, err := SubmitJobResolved(ctx, pool, "job-rollback-recovery", requestHash, job, bindings)
			if err != nil {
				t.Fatal("same-key recovery failed", err)
			}
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&finished); err != nil {
				t.Fatal(err)
			}
			if created.Replayed || created.State != "QUEUED" || created.ProjectID != unrelated.ProjectID || created.SpecHash != executionHash || created.AcceptedAttemptID != nil || len(created.AcceptedManifest) != 0 && string(created.AcceptedManifest) != "null" {
				t.Fatal("inconsistent admitted response", created)
			}
			var submitted, returned any
			if err := json.Unmarshal(canonical, &submitted); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(created.Spec, &returned); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(submitted, returned) {
				t.Fatal("response changed submitted execution spec")
			}
			var valid bool
			err = pool.QueryRow(ctx, `SELECT j.project_id=$2::uuid AND j.state='QUEUED' AND NOT j.cancel_requested AND j.spec=$3::jsonb AND j.spec_hash=$4
    AND j.cpu_millis=$5 AND j.memory_mib=$6 AND j.scratch_mib=$7 AND j.priority=$8 AND j.event_sequence=1
    AND j.attempt_counter=0 AND j.current_attempt_id IS NULL AND j.accepted_attempt_id IS NULL AND j.accepted_manifest IS NULL AND j.sweep_id IS NULL AND j.parent_job_id IS NULL
    AND j.created_at=$9 AND j.created_at BETWEEN $10 AND $11 AND j.next_eligible_at BETWEEN $10 AND $11
    AND (SELECT count(*) FROM job_inputs WHERE job_id=j.id)=2
    AND (SELECT count(*) FROM job_inputs WHERE job_id=j.id AND project_id=j.project_id AND dataset_id=$12::uuid
     AND ((position=0 AND mount_path='/inputs/first') OR (position=1 AND mount_path='/inputs/second')))=2
    AND (SELECT count(*) FROM job_events WHERE job_id=j.id)=1
    AND EXISTS(SELECT 1 FROM job_events WHERE job_id=j.id AND sequence=1 AND type='SUBMITTED' AND payload->>'specHash'=j.spec_hash)
    AND EXISTS(SELECT 1 FROM idempotency_keys WHERE project_id=j.project_id AND endpoint='/v1/jobs' AND key='job-rollback-recovery' AND request_hash=$13 AND response_reference=j.id)
    FROM jobs j WHERE j.id=$1`, created.ID, unrelated.ProjectID, string(canonical), executionHash, job.Spec.Resources.CPUMillis, job.Spec.Resources.MemoryMiB, job.Spec.Resources.ScratchMiB, job.Spec.Priority, created.CreatedAt, started, finished, dataset.ID, requestHash).Scan(&valid)
			if err != nil || !valid {
				t.Fatal("recovered job differs from submitted identity, scheduling, bindings or event", valid, err)
			}
			accepted := rollbackRows(t, pool)
			replay, err := SubmitJobResolved(ctx, pool, "job-rollback-recovery", requestHash, job, bindings)
			wasReplay := replay.Replayed
			replay.Replayed = false
			if err != nil || !wasReplay || !reflect.DeepEqual(replay, created) || rollbackRows(t, pool) != accepted {
				t.Fatal("exact replay changed response or stored rows", replay, err)
			}
			changed := job
			changed.Spec.Priority = 3
			_, changedHash, err := changed.Canonical()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := SubmitJobResolved(ctx, pool, "job-rollback-recovery", changedHash, changed, bindings); !errors.Is(err, ErrConflict) {
				t.Fatal("changed request reused recovery key", err)
			}
			if rollbackRows(t, pool) != accepted {
				t.Fatal("conflicting replay changed stored rows")
			}
		})
	}
}
