//go:build integration

package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
)

func sweepRetryRollbackDocument(t *testing.T, frozen []byte, source string, parents []string) ([]byte, string) {
	t.Helper()
	var document map[string]json.RawMessage
	if err := json.Unmarshal(frozen, &document); err != nil {
		t.Fatal(err)
	}
	// Preserve frozen nested JSON bytes and independently bind the explicit
	// nonrectangular selection; no production retry serializer supplies the oracle.
	selection, err := json.Marshal(struct {
		Sweep string   `json:"parentSweepId"`
		Jobs  []string `json:"parentJobIds"`
	}{source, parents})
	if err != nil {
		t.Fatal(err)
	}
	document["retry"] = selection
	body, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	return body, fmt.Sprintf("%x", sha256.Sum256(body))
}

func assertSweepRetryPrefix(t *testing.T, before string, rows fencingRollbackRows, source SweepRecord, key string, body []byte, hash string, step int, started, finished time.Time) SweepRetryRecord {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	parents := source.ChildIDs[1:3]
	endpoint := "/v1/sweeps/" + source.ID + "/retry"
	claim := fencingRow(t, rows, "idempotency_keys", func(row map[string]any) bool { return row["endpoint"] == endpoint && row["key"] == key })
	id := claim["response_reference"].(string)
	if !canonicalUUID(id) || id == source.ID {
		t.Fatal("retry did not allocate a fresh canonical sweep UUID")
	}
	fencingTime(t, claim["created_at"], started, finished)
	expected["idempotency_keys"] = append(expected["idempotency_keys"], map[string]any{"project_id": source.ProjectID, "endpoint": endpoint, "key": key, "request_hash": fmt.Sprintf("%x", sha256.Sum256([]byte(source.ID))), "response_reference": id, "created_at": claim["created_at"]})
	result := SweepRetryRecord{ID: id, ProjectID: source.ProjectID, ParentSweepID: source.ID, SpecHash: hash, MaxConcurrent: source.MaxConcurrent}
	if step >= 1 {
		sweep := fencingIDRow(t, rows, "sweeps", "id", id)
		result.CreatedAt = fencingTime(t, sweep["created_at"], started, finished).UTC()
		var declaration any
		decoder := json.NewDecoder(bytes.NewReader(body))
		decoder.UseNumber()
		if err := decoder.Decode(&declaration); err != nil {
			t.Fatal(err)
		}
		copy := maps.Clone(fencingIDRow(t, expected, "sweeps", "id", source.ID))
		setFencingFields(copy, map[string]any{"id": id, "parent_sweep_id": source.ID, "spec": declaration, "spec_hash": hash, "child_count": json.Number("2"), "created_at": sweep["created_at"]})
		expected["sweeps"] = append(expected["sweeps"], copy)
	}
	// Jobs, input bindings and events each use a batch INSERT statement. AFTER
	// faults see that statement's complete batch, including its other selected rows.
	if step >= 2 {
		for index, parent := range parents {
			child := fencingRow(t, rows, "jobs", func(row map[string]any) bool { return row["sweep_id"] == id && row["parent_job_id"] == parent })
			childID := child["id"].(string)
			if !canonicalUUID(childID) || childID == parent {
				t.Fatal("retry child lost fresh canonical identity")
			}
			fencingTime(t, child["created_at"], started, finished)
			fencingTime(t, child["next_eligible_at"], started, finished)
			copy := maps.Clone(fencingIDRow(t, expected, "jobs", "id", parent))
			setFencingFields(copy, map[string]any{"id": childID, "parent_job_id": parent, "sweep_id": id, "sweep_index": json.Number(fmt.Sprint(index)), "state": "QUEUED", "attempt_counter": json.Number("0"), "current_attempt_id": nil, "accepted_attempt_id": nil, "accepted_manifest": nil, "cancel_requested": false, "event_sequence": json.Number("1"), "terminal_at": nil, "created_at": child["created_at"], "next_eligible_at": child["next_eligible_at"]})
			expected["jobs"] = append(expected["jobs"], copy)
			result.Children = append(result.Children, SweepRetryChild{ID: childID, Index: index, ParentJobID: parent})
			if step >= 4 {
				copied := 0
				for _, input := range expected["job_inputs"] {
					if input["job_id"] == parent {
						binding := maps.Clone(input)
						binding["job_id"] = childID
						expected["job_inputs"] = append(expected["job_inputs"], binding)
						copied++
					}
				}
				if copied != 2 {
					t.Fatal("retry fixture lost one of its two frozen mount bindings", copied)
				}
			}
			if step >= 8 {
				event := fencingRow(t, rows, "job_events", func(row map[string]any) bool { return row["job_id"] == childID && row["type"] == "SUBMITTED" })
				fencingTime(t, event["created_at"], started, finished)
				expected["job_events"] = append(expected["job_events"], map[string]any{"job_id": childID, "sequence": json.Number("1"), "attempt_id": nil, "type": "SUBMITTED", "payload": map[string]any{"specHash": copy["spec_hash"], "parentJobId": parent, "parentSweepId": source.ID}, "created_at": event["created_at"]})
			}
		}
	}
	assertUploadRowsEqual(t, expected, rows)
	return result
}

func TestSweepRetryRollsBackEachOccurrenceAndDeferredCommit(t *testing.T) {
	for index, name := range []string{"key", "sweep", "failed_child", "cancelled_child", "failed_input_0", "failed_input_1", "cancelled_input_0", "cancelled_input_1", "failed_event", "cancelled_event", "commit"} {
		t.Run(name, func(t *testing.T) {
			pool, worker, session, source := failedSweepFixture(t, func(job *spec.Job) {
				job.Spec.Inputs = append(job.Spec.Inputs, spec.Input{Dataset: "retry-input", MountPath: "/inputs/second"})
				job.Spec.Priority = 3
				job.Spec.Resources = spec.Resources{CPUMillis: 1000, MemoryMiB: 2048, ScratchMiB: 4096}
			})
			ctx := context.Background()
			if len(source.ChildIDs) != 4 {
				t.Fatal("retry fixture lost original four-child matrix")
			}
			active := queueAcquisitionJob(t, pool, nil)
			acquireSchedulerJob(t, pool, worker, session.SessionID, active.ID)
			queueAcquisitionJob(t, pool, nil)
			var frozen []byte
			if err := pool.QueryRow(ctx, "SELECT spec FROM sweeps WHERE id=$1", source.ID).Scan(&frozen); err != nil {
				t.Fatal(err)
			}
			body, hash := sweepRetryRollbackDocument(t, frozen, source.ID, source.ChildIDs[1:3])
			key := "retry-after-exact-rollback"
			endpoint := "/v1/sweeps/" + source.ID + "/retry"
			boundary := uploadRollbackBoundary{name: name, table: "idempotency_keys", operation: "INSERT", predicate: fmt.Sprintf("NEW.project_id='%s'::uuid AND NEW.endpoint='%s' AND NEW.key='%s'", source.ProjectID, endpoint, key), deferred: name == "commit"}
			switch {
			case name == "sweep":
				boundary.table, boundary.predicate = "sweeps", fmt.Sprintf("NEW.parent_sweep_id='%s'::uuid", source.ID)
			case index == 2 || index == 3:
				boundary.table, boundary.predicate = "jobs", fmt.Sprintf("NEW.parent_job_id='%s'::uuid", source.ChildIDs[index-1])
			case index >= 4 && index <= 7:
				boundary.table, boundary.predicate = "job_inputs", fmt.Sprintf("NEW.job_id IN (SELECT id FROM jobs WHERE parent_job_id='%s'::uuid) AND NEW.position=%d", source.ChildIDs[(index-4)/2+1], (index-4)%2)
			case index == 8 || index == 9:
				boundary.table, boundary.predicate = "job_events", fmt.Sprintf("NEW.job_id IN (SELECT id FROM jobs WHERE parent_job_id='%s'::uuid) AND NEW.type='SUBMITTED'", source.ChildIDs[index-7])
			}
			remove := installUploadRollbackFault(t, pool, boundary)
			before := rollbackRows(t, pool)
			started := datasetRollbackClock(t, pool)
			result, err := RetrySweep(ctx, pool, source.ProjectID, source.ID, key)
			finished := datasetRollbackClock(t, pool)
			if !reflect.DeepEqual(result, SweepRetryRecord{}) {
				t.Fatal("failed retry exposed sweep or child identity", result.ID, len(result.Children))
			}
			pending := datasetRollbackPending(t, err, boundary)
			assertSweepRetryPrefix(t, before, pending, source, key, body, hash, index, started, finished)
			if rollbackRows(t, pool) != before {
				t.Fatal("retry failure changed source results, attempts, bindings or unrelated authority")
			}
			remove()
			started = datasetRollbackClock(t, pool)
			result, err = RetrySweep(ctx, pool, source.ProjectID, source.ID, key)
			finished = datasetRollbackClock(t, pool)
			if err != nil {
				t.Fatal("retry key did not recover", err)
			}
			committed := rollbackRows(t, pool)
			want := assertSweepRetryPrefix(t, before, decodeFencingRows(t, []byte(committed)), source, key, body, hash, 10, started, finished)
			if !reflect.DeepEqual(result, want) {
				t.Fatal("retry recovery lost exact frozen selection/declaration/children", result.ID, want.ID)
			}
			want.Replayed = true
			if replay, err := RetrySweep(ctx, pool, source.ProjectID, source.ID, key); err != nil || !reflect.DeepEqual(replay, want) || rollbackRows(t, pool) != committed {
				t.Fatal("retry replay changed identity, copied data, clocks or source results", replay.ID, err)
			}
		})
	}
}
