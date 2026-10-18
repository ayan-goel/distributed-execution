//go:build integration

package store

import (
	"context"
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
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type rollbackBoundary struct {
	name, table, predicate string
	deferred               bool
	prefix                 []int64
}

func sweepAdmissionBoundaries() []rollbackBoundary {
	boundaries := []rollbackBoundary{
		{name: "request_key", table: "idempotency_keys", predicate: "NEW.endpoint='/v1/sweeps'", prefix: []int64{1, 0, 0, 0, 0}},
		{name: "sweep", table: "sweeps", predicate: "true", prefix: []int64{1, 1, 0, 0, 0}},
	}
	for child := 0; child < 2; child++ {
		boundaries = append(boundaries, rollbackBoundary{name: fmt.Sprintf("child_%d", child), table: "jobs", predicate: fmt.Sprintf("NEW.sweep_index=%d", child), prefix: []int64{1, 1, int64(child + 1), int64(2 * child), int64(child)}})
		for position := 0; position < 2; position++ {
			boundaries = append(boundaries, rollbackBoundary{name: fmt.Sprintf("child_%d_input_%d", child, position), table: "job_inputs", predicate: fmt.Sprintf("NEW.position=%d AND EXISTS(SELECT 1 FROM jobs j WHERE j.id=NEW.job_id AND j.sweep_index=%d)", position, child), prefix: []int64{1, 1, int64(child + 1), int64(2*child + position + 1), int64(child)}})
		}
		boundaries = append(boundaries, rollbackBoundary{name: fmt.Sprintf("child_%d_event", child), table: "job_events", predicate: fmt.Sprintf("EXISTS(SELECT 1 FROM jobs j WHERE j.id=NEW.job_id AND j.sweep_index=%d)", child), prefix: []int64{1, 1, int64(child + 1), int64(2 * (child + 1)), int64(child + 1)}})
	}
	return append(boundaries, rollbackBoundary{name: "deferred_commit", table: "sweeps", predicate: "true", deferred: true, prefix: []int64{1, 1, 2, 4, 2}})
}

const sweepRollbackCountsSQL = `SELECT ARRAY[(SELECT count(*) FROM idempotency_keys),
 (SELECT count(*) FROM sweeps),(SELECT count(*) FROM jobs),(SELECT count(*) FROM job_inputs),(SELECT count(*) FROM job_events)]`

func rollbackRows(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	// Discover all fixture tables and keep one read snapshot across them. This
	// detects changed history or permissions even when aggregate counts agree.
	rows, err := tx.Query(ctx, "SELECT schemaname,tablename FROM pg_catalog.pg_tables WHERE schemaname=current_schema() ORDER BY tablename")
	if err != nil {
		t.Fatal(err)
	}
	var tables []pgx.Identifier
	for rows.Next() {
		var schema, table string
		if err := rows.Scan(&schema, &table); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		tables = append(tables, pgx.Identifier{schema, table})
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		t.Fatal(err)
	}
	if len(tables) == 0 {
		t.Fatal("rollback snapshot found no fixture tables")
	}
	snapshot := map[string]json.RawMessage{}
	for _, table := range tables {
		var body []byte
		if err := tx.QueryRow(ctx, "SELECT COALESCE(jsonb_agg(to_jsonb(r) ORDER BY to_jsonb(r)::text),'[]'::jsonb) FROM "+table.Sanitize()+" r").Scan(&body); err != nil {
			t.Fatal(err)
		}
		snapshot[table[1]] = body
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func installAdmissionRollbackFault(t *testing.T, pool *pgxpool.Pool, boundary rollbackBoundary) func() {
	t.Helper()
	ctx := context.Background()
	var schema string
	if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	// INVARIANT: fault triggers belong only to the calling disposable test schema.
	// Installing them on a shared schema would intentionally reject real writes.
	if !strings.HasPrefix(schema, "test_") || schema != pool.Config().ConnConfig.RuntimeParams["search_path"] {
		t.Fatal("refusing rollback fault outside isolated fixture")
	}
	// Table names and predicates are static test cases, never application input.
	// AFTER observes the inserted row; a deferred trigger exercises Commit itself.
	body := fmt.Sprintf(`CREATE FUNCTION fixture_admission_rollback() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN IF %s THEN RAISE EXCEPTION 'fixture admission rollback' USING ERRCODE='PZ001', DETAIL=(
 SELECT json_build_array((SELECT count(*) FROM idempotency_keys),(SELECT count(*) FROM sweeps),
 (SELECT count(*) FROM jobs),(SELECT count(*) FROM job_inputs),(SELECT count(*) FROM job_events))::text);
 END IF; RETURN NEW; END $$`, boundary.predicate)
	if _, err := pool.Exec(ctx, body); err != nil {
		t.Fatal(err)
	}
	trigger := "CREATE TRIGGER fixture_admission_rollback AFTER INSERT ON " + boundary.table + " FOR EACH ROW EXECUTE FUNCTION fixture_admission_rollback()"
	if boundary.deferred {
		trigger = "CREATE CONSTRAINT TRIGGER fixture_admission_rollback AFTER INSERT ON " + boundary.table + " DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fixture_admission_rollback()"
	}
	if _, err := pool.Exec(ctx, trigger); err != nil {
		t.Fatal(err)
	}
	removed := false
	remove := func() {
		t.Helper()
		if removed {
			return
		}
		if _, err := pool.Exec(context.Background(), "DROP TRIGGER fixture_admission_rollback ON "+boundary.table); err != nil {
			t.Fatal(err)
		}
		removed = true
	}
	t.Cleanup(remove)
	return remove
}

func TestSweepAdmissionRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for _, boundary := range sweepAdmissionBoundaries() {
		t.Run(boundary.name, func(t *testing.T) {
			pool, _, _ := readyAcquisitionWorker(t)
			ctx := context.Background()
			unrelated := queueAcquisitionJob(t, pool, nil)
			upload, err := CreateDatasetUpload(ctx, pool, DatasetUploadRequest{ProjectID: unrelated.ProjectID, RequestID: uuid.NewString(), Name: "rollback-input", SizeBytes: 4096, SHA256: strings.Repeat("a", 64)})
			if err != nil {
				t.Fatal(err)
			}
			// Storage bytes have their own gates; these fixed verified metadata enable
			// the actual admission transaction's immutable dataset-binding writes.
			dataset, err := RegisterDataset(ctx, pool, DatasetRegistrationRequest{ProjectID: unrelated.ProjectID, UploadID: upload.ID, Version: "frozen-input", Manifest: DatasetManifest{Format: "tar.v1", Files: []DatasetFile{{Path: "data", SizeBytes: 3, SHA256: strings.Repeat("b", 64)}}}}, func(context.Context, objectstore.Object) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			job, _ := admittedExample(t)
			job.Spec.Priority = 2
			job.Spec.Resources = spec.Resources{CPUMillis: 1234, MemoryMiB: 1536, ScratchMiB: 3072}
			job.Spec.Inputs = []spec.Input{{Dataset: dataset.Name, MountPath: "/inputs/first"}, {Dataset: dataset.Name, MountPath: "/inputs/second"}}
			sweep := spec.Sweep{APIVersion: spec.APIVersion, Kind: "Sweep", Metadata: job.Metadata, Spec: spec.SweepSpec{JobTemplate: job, Matrix: map[string][]string{"TRIAL": {"one", "two"}}, MaxConcurrent: 2, FailFast: true, CancelRunningOnFailure: true}}
			canonicalSweep, requestHash, err := sweep.Canonical()
			if err != nil {
				t.Fatal(err)
			}
			children, err := sweep.Expand()
			if err != nil {
				t.Fatal(err)
			}
			bindings := []DatasetBinding{{ID: dataset.ID, Name: dataset.Name}, {ID: dataset.ID, Name: dataset.Name}}
			before := rollbackRows(t, pool)
			var initialCounts []int64
			if err := pool.QueryRow(ctx, sweepRollbackCountsSQL).Scan(&initialCounts); err != nil {
				t.Fatal(err)
			}
			remove := installAdmissionRollbackFault(t, pool, boundary)
			_, err = SubmitSweepResolved(ctx, pool, "rollback-recovery", requestHash, sweep, bindings)
			var pgerr *pgconn.PgError
			if !errors.As(err, &pgerr) || pgerr.Code != "PZ001" || pgerr.Message != "fixture admission rollback" {
				t.Fatal("operation did not reach injected boundary", err)
			}
			var observed []int64
			if err := json.Unmarshal([]byte(pgerr.Detail), &observed); err != nil {
				t.Fatal(err)
			}
			expected := append([]int64(nil), initialCounts...)
			for i, delta := range boundary.prefix {
				expected[i] += delta
			}
			if !reflect.DeepEqual(observed, expected) {
				t.Fatal("fault fired before expected durable writes", observed, expected)
			}
			if after := rollbackRows(t, pool); after != before {
				t.Fatal("failed sweep left rows or changed existing history")
			}
			remove()
			var admissionStarted time.Time
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&admissionStarted); err != nil {
				t.Fatal(err)
			}
			created, err := SubmitSweepResolved(ctx, pool, "rollback-recovery", requestHash, sweep, bindings)
			if err != nil {
				t.Fatal("rollback poisoned recovery key", err)
			}
			var admissionFinished time.Time
			if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&admissionFinished); err != nil {
				t.Fatal(err)
			}
			if created.Replayed || len(created.ChildIDs) != len(children) || created.ProjectID != unrelated.ProjectID || created.SpecHash != requestHash || created.MaxConcurrent != sweep.Spec.MaxConcurrent {
				t.Fatal("recovery returned inconsistent submitted policy", created)
			}
			var sweepValid bool
			if err := pool.QueryRow(ctx, `SELECT spec=$2::jsonb AND spec_hash=$3 AND project_id=$4::uuid AND name=$5
			 AND child_count=$7 AND max_concurrent=$8 AND fail_fast=$9 AND cancel_running_on_failure=$10
			 AND created_at=$6 AND (SELECT count(*) FROM jobs j WHERE j.sweep_id=s.id)=$7
			 FROM sweeps s WHERE id=$1`, created.ID, string(canonicalSweep), requestHash, unrelated.ProjectID, sweep.Metadata.Name, created.CreatedAt, len(children), sweep.Spec.MaxConcurrent, sweep.Spec.FailFast, sweep.Spec.CancelRunningOnFailure).Scan(&sweepValid); err != nil || !sweepValid {
				t.Fatal("recovered sweep differs from submitted policy", sweepValid, err)
			}
			for index, childID := range created.ChildIDs {
				canonical, hash, err := children[index].Canonical()
				if err != nil {
					t.Fatal(err)
				}
				var valid bool
				err = pool.QueryRow(ctx, `SELECT j.state='QUEUED' AND NOT j.cancel_requested AND j.attempt_counter=0 AND j.current_attempt_id IS NULL AND j.accepted_attempt_id IS NULL AND j.accepted_manifest IS NULL
 AND j.cpu_millis=$7 AND j.memory_mib=$8 AND j.scratch_mib=$9 AND j.priority=$10 AND j.event_sequence=1 AND j.next_eligible_at>=$11 AND j.next_eligible_at<=$12 AND j.created_at>=$11 AND j.created_at<=$12
     AND j.sweep_index=$2 AND j.spec=$3::jsonb AND j.spec_hash=$4
     AND (SELECT count(*) FROM job_inputs i WHERE i.job_id=j.id)=2
     AND (SELECT count(*) FROM job_inputs i WHERE i.job_id=j.id AND i.dataset_id=$5::uuid AND i.project_id=j.project_id AND
      ((i.position=0 AND i.mount_path='/inputs/first') OR (i.position=1 AND i.mount_path='/inputs/second')))=2
     AND (SELECT count(*) FROM job_events e WHERE e.job_id=j.id)=1
     AND EXISTS(SELECT 1 FROM job_events e WHERE e.job_id=j.id AND e.sequence=1 AND e.type='SUBMITTED' AND e.payload->>'specHash'=j.spec_hash)
     FROM jobs j WHERE j.id=$1 AND j.sweep_id=$6`, childID, index, string(canonical), hash, dataset.ID, created.ID, children[index].Spec.Resources.CPUMillis, children[index].Spec.Resources.MemoryMiB, children[index].Spec.Resources.ScratchMiB, children[index].Spec.Priority, admissionStarted, admissionFinished).Scan(&valid)
				if err != nil || !valid {
					t.Fatal("recovered child lost spec, bindings or event", index, valid, err)
				}
			}
			accepted := rollbackRows(t, pool)
			replay, err := SubmitSweepResolved(ctx, pool, "rollback-recovery", requestHash, sweep, bindings)
			if err != nil || !replay.Replayed || replay.ID != created.ID || !reflect.DeepEqual(replay.ChildIDs, created.ChildIDs) || replay.SpecHash != created.SpecHash || replay.ProjectID != unrelated.ProjectID || replay.MaxConcurrent != sweep.Spec.MaxConcurrent || !replay.CreatedAt.Equal(created.CreatedAt) {
				t.Fatal("replay changed admitted identity", replay, err)
			}
			if rollbackRows(t, pool) != accepted {
				t.Fatal("replay mutated stored rows")
			}
			t.Logf("boundary=%s observed pending row counts=%v; full rollback and same-key recovery/replay passed", boundary.name, observed)
		})
	}
}
