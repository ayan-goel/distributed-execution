//go:build integration

package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func completionRollbackDigest(t *testing.T, r CompletionRequest) string {
	t.Helper()
	if !r.LogsComplete || len(r.Gaps) != 0 || len(r.MetricsJSON) != 0 {
		t.Fatal("completion digest fixture requires complete logs and no metrics/gaps")
	}
	// Explicit independent encoding detects changes to nested replay identity;
	// clone/sort the set-like outputs without borrowing production normalization.
	type output struct {
		Name     string `json:"name"`
		Artifact string `json:"artifactId"`
	}
	outputs := make([]output, 0, len(r.Outputs))
	for _, o := range r.Outputs {
		outputs = append(outputs, output{o.Name, o.ArtifactID})
	}
	slices.SortFunc(outputs, func(a, b output) int { return strings.Compare(a.Name, b.Name) })
	a := r.Authority
	body, err := json.Marshal(struct {
		Authority rollbackAuthorityJSON  `json:"authority"`
		Exit      *int32                 `json:"exitCode"`
		Reason    string                 `json:"reason"`
		Stopped   bool                   `json:"stopped"`
		Outputs   []output               `json:"outputs"`
		Logs      bool                   `json:"logsComplete"`
		Gaps      []struct{}             `json:"gaps"`
		Metrics   map[string]json.Number `json:"metrics"`
		Source    string                 `json:"metricsSourceSha256"`
	}{rollbackAuthorityJSON{a.JobID, a.AttemptID, a.Generation, a.WorkerID, a.SessionID}, r.ExitCode, r.Reason, r.Stopped, outputs, r.LogsComplete, []struct{}{}, map[string]json.Number{}, ""})
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(append([]byte("dispatch.worker.v1.CompleteAttempt\n"), body...)))
}

func completionRollbackFixture(t *testing.T, configure ...func(*spec.Job)) (*pgxpool.Pool, WorkerIdentity, CompletionRequest, []string) {
	t.Helper()
	pool, id, registration := readyAcquisitionWorker(t)
	ctx := context.Background()
	prior := queueAcquisitionJob(t, pool, func(job *spec.Job) { job.Spec.Outputs = nil })
	previous := acquireSchedulerJob(t, pool, id, registration.SessionID, prior.ID)
	finalizeUploadFixture(t, pool, id, previous.Authority)
	old := completionRequest()
	old.Authority, old.Outputs = previous.Authority, nil
	signCompletion(t, &old)
	if result, err := CompleteAttempt(ctx, pool, id, old); err != nil || result.State != "SUCCEEDED" {
		t.Fatal("prior canonical result fixture", result, err)
	}
	job := queueAcquisitionJob(t, pool, func(job *spec.Job) {
		job.Spec.Outputs = []spec.Output{{Name: "alpha", Path: "/outputs/alpha", MaxBytes: 32, Required: true}, {Name: "omega", Path: "/outputs/omega", MaxBytes: 32, Required: true}}
		for _, change := range configure {
			change(job)
		}
	})
	work := acquireSchedulerJob(t, pool, id, registration.SessionID, job.ID)
	finalizeUploadFixture(t, pool, id, work.Authority)
	request := completionRequest()
	request.Authority = work.Authority
	var refs []string
	for _, name := range []string{"alpha", "omega"} {
		refs = append(refs, verifiedCatalogArtifact(t, pool, id, work.Authority, "OUTPUT", name))
	}
	// Reference order follows canonical output names, then catalog stream order.
	// Distinct streams ensure the inventory exercises both kinds of LOG evidence.
	for _, stream := range []string{"stderr", "stdout"} {
		artifact := verifiedCatalogArtifact(t, pool, id, work.Authority, "LOG", stream)
		result, err := RegisterLogSegment(ctx, pool, id, LogSegmentRequest{Authority: work.Authority, RequestID: uuid.NewString(), ArtifactID: artifact, Stream: strings.ToUpper(stream), FirstSequence: 1, LastSequence: 3})
		if err != nil || result.Decision != "ACCEPTED" {
			t.Fatal("verified log catalog fixture", result, err)
		}
		refs = append(refs, artifact)
	}
	request.Outputs = []CompletionOutput{{Name: "omega", ArtifactID: refs[1]}, {Name: "alpha", ArtifactID: refs[0]}}
	signCompletion(t, &request)
	if request.Outputs[0].Name != "omega" || request.PayloadSHA256 != completionRollbackDigest(t, request) {
		t.Fatal("completion digest or caller output order changed")
	}
	active := queueAcquisitionJob(t, pool, nil)
	acquireSchedulerJob(t, pool, id, registration.SessionID, active.ID)
	queueAcquisitionJob(t, pool, nil)
	if _, err := pool.Exec(ctx, "INSERT INTO platform_lifecycle_counters(kind,reason,value) VALUES('retry_scheduled','WORKER_LOST',7)"); err != nil {
		t.Fatal(err)
	}
	return pool, id, request, refs
}

func completionRollbackBytes(t *testing.T, row map[string]any) []byte {
	t.Helper()
	encoded, ok := row["manifest_json"].(string)
	if !ok || !strings.HasPrefix(encoded, "\\x") {
		t.Fatal("completion row has no encoded manifest", row)
	}
	body, err := hex.DecodeString(encoded[2:])
	if err != nil || !json.Valid(body) {
		t.Fatal("invalid saved completion manifest", err)
	}
	return body
}

func completionRollbackManifest(t *testing.T, before fencingRollbackRows, r CompletionRequest, refs []string, state string, body []byte, started, finished time.Time) (map[string]any, time.Time) {
	t.Helper()
	var actual map[string]any
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	if err := decoder.Decode(&actual); err != nil {
		t.Fatal(err)
	}
	completed := fencingTime(t, actual["completedAt"], started, finished)
	job := fencingIDRow(t, before, "jobs", "id", r.Authority.JobID)
	attempt := fencingIDRow(t, before, "attempts", "id", r.Authority.AttemptID)
	created, err := time.Parse(time.RFC3339Nano, attempt["created_at"].(string))
	if err != nil {
		t.Fatal(err)
	}
	outputs, logs := []any{}, []any{}
	for _, id := range refs {
		artifact := fencingIDRow(t, before, "artifacts", "id", id)
		upload := fencingIDRow(t, before, "artifact_uploads", "upload_id", artifact["upload_id"].(string))
		published := map[string]any{"name": upload["logical_name"], "artifactId": id, "object": map[string]any{"key": upload["object_key"], "version": artifact["object_version"], "sizeBytes": upload["size_bytes"], "sha256": upload["sha256"]}}
		if upload["kind"] == "OUTPUT" {
			outputs = append(outputs, published)
		} else {
			logs = append(logs, published)
		}
	}
	a := r.Authority
	expected := map[string]any{"version": json.Number("1"), "authority": map[string]any{"jobId": a.JobID, "attemptId": a.AttemptID, "generation": json.Number(fmt.Sprint(a.Generation)), "workerId": a.WorkerID, "sessionId": a.SessionID}, "projectId": job["project_id"], "spec": job["spec"], "specSha256": job["spec_hash"], "state": state, "exitCode": json.Number("0"), "reason": r.Reason, "completedAt": completed.UTC().Format(time.RFC3339Nano), "cleanupPending": !r.Stopped, "outputs": outputs, "logArtifacts": logs, "logsComplete": true, "gaps": []any{}, "metrics": map[string]any{}, "metricsArtifactId": "", "attempts": []any{map[string]any{"attemptId": a.AttemptID, "number": attempt["attempt_number"], "state": state, "reason": r.Reason, "exitCode": json.Number("0"), "createdAt": created.UTC().Format(time.RFC3339Nano), "finishedAt": completed.UTC().Format(time.RFC3339Nano)}}}
	assertUploadRowsEqual(t, fencingRollbackRows{"manifest": {expected}}, fencingRollbackRows{"manifest": {actual}})
	return expected, completed
}

func assertSuccessCompletionPrefix(t *testing.T, before string, actual fencingRollbackRows, r CompletionRequest, refs []string, step int, started, finished time.Time) []byte {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	completion := fencingIDRow(t, actual, "attempt_completions", "attempt_id", r.Authority.AttemptID)
	body := completionRollbackBytes(t, completion)
	manifest, completed := completionRollbackManifest(t, expected, r, refs, "SUCCEEDED", body, started, finished)
	fencingTime(t, completion["created_at"], started, finished)
	expected["attempt_completions"] = append(expected["attempt_completions"], map[string]any{"attempt_id": r.Authority.AttemptID, "job_id": r.Authority.JobID, "worker_id": r.Authority.WorkerID, "session_id": r.Authority.SessionID, "generation": json.Number(fmt.Sprint(r.Authority.Generation)), "completion_id": r.CompletionID, "payload_digest": completionRollbackDigest(t, r), "state": "SUCCEEDED", "manifest_json": completion["manifest_json"], "created_at": completion["created_at"]})
	for _, id := range refs[:min(step, len(refs))] {
		artifact := fencingIDRow(t, expected, "artifacts", "id", id)
		upload := fencingIDRow(t, expected, "artifact_uploads", "upload_id", artifact["upload_id"].(string))
		expected["completion_artifacts"] = append(expected["completion_artifacts"], map[string]any{"attempt_id": r.Authority.AttemptID, "artifact_id": id, "upload_id": artifact["upload_id"], "logical_name": upload["logical_name"], "kind": upload["kind"]})
	}
	if step >= 5 {
		counter := fencingRow(t, expected, "platform_lifecycle_counters", func(row map[string]any) bool { return row["kind"] == "attempt_finished" && row["reason"] == "NONE" })
		counter["value"] = json.Number(fmt.Sprint(fencingInt(t, counter["value"]) + 1))
	}
	if step >= 6 {
		attempt := fencingIDRow(t, expected, "attempts", "id", r.Authority.AttemptID)
		changed := fencingIDRow(t, actual, "attempts", "id", r.Authority.AttemptID)
		finishedAt := fencingTime(t, changed["finished_at"], started, finished)
		if !finishedAt.Equal(completed.Truncate(time.Microsecond)) {
			t.Fatal("attempt finish disagrees with manifest", finishedAt, completed)
		}
		setFencingFields(attempt, map[string]any{"state": "SUCCEEDED", "exit_code": json.Number("0"), "reason": nil, "completion_id": r.CompletionID, "completion_digest": completionRollbackDigest(t, r), "cleanup_pending": false, "finished_at": changed["finished_at"]})
	}
	if step >= 7 {
		fencingIDRow(t, expected, "reservations", "attempt_id", r.Authority.AttemptID)["state"] = "released"
	}
	job := fencingIDRow(t, expected, "jobs", "id", r.Authority.JobID)
	if step >= 8 {
		changed := fencingIDRow(t, actual, "jobs", "id", r.Authority.JobID)
		eligible := fencingTime(t, changed["next_eligible_at"], started, finished)
		fencingTime(t, changed["terminal_at"], started, finished)
		if !eligible.Equal(completed.Truncate(time.Microsecond)) {
			t.Fatal("successful job eligibility changed completion clock", eligible, completed)
		}
		setFencingFields(job, map[string]any{"state": "SUCCEEDED", "current_attempt_id": nil, "accepted_attempt_id": r.Authority.AttemptID, "accepted_manifest": manifest, "next_eligible_at": changed["next_eligible_at"], "terminal_at": changed["terminal_at"], "event_sequence": json.Number(fmt.Sprint(fencingInt(t, job["event_sequence"]) + 1))})
	}
	if step >= 9 {
		event := fencingRow(t, actual, "job_events", func(row map[string]any) bool {
			return row["job_id"] == r.Authority.JobID && row["type"] == "ATTEMPT_COMPLETED"
		})
		fencingTime(t, event["created_at"], started, finished)
		expected["job_events"] = append(expected["job_events"], map[string]any{"job_id": r.Authority.JobID, "sequence": job["event_sequence"], "attempt_id": r.Authority.AttemptID, "type": "ATTEMPT_COMPLETED", "payload": map[string]any{"completionId": r.CompletionID, "state": "SUCCEEDED", "nextState": "SUCCEEDED", "reason": "", "cleanupPending": false, "nextEligibleAt": completed.UTC().Format(time.RFC3339Nano)}, "created_at": event["created_at"]})
	}
	assertUploadRowsEqual(t, expected, actual)
	return body
}

func TestSuccessfulCompletionRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for index, name := range []string{"completion", "alpha_reference", "omega_reference", "stderr_reference", "stdout_reference", "counter", "attempt", "reservation", "job", "event", "commit"} {
		t.Run(name, func(t *testing.T) {
			pool, id, request, refs := completionRollbackFixture(t)
			ctx := context.Background()
			target := fmt.Sprintf("NEW.attempt_id='%s'::uuid", request.Authority.AttemptID)
			boundary := uploadRollbackBoundary{name: name, table: "attempt_completions", operation: "INSERT", predicate: target, deferred: name == "commit"}
			switch {
			case index >= 1 && index <= 4:
				boundary.table = "completion_artifacts"
				boundary.predicate = target + fmt.Sprintf(" AND NEW.artifact_id='%s'::uuid", refs[index-1])
			case name == "counter":
				boundary.table, boundary.operation, boundary.predicate = "platform_lifecycle_counters", "INSERT OR UPDATE", "NEW.kind='attempt_finished' AND NEW.reason='NONE' AND NEW.value=2"
			case name == "attempt":
				boundary.table, boundary.operation, boundary.predicate = "attempts", "UPDATE", fmt.Sprintf("NEW.id='%s'::uuid", request.Authority.AttemptID)
			case name == "reservation":
				boundary.table, boundary.operation = "reservations", "UPDATE"
			case name == "job":
				boundary.table, boundary.operation, boundary.predicate = "jobs", "UPDATE", fmt.Sprintf("NEW.id='%s'::uuid", request.Authority.JobID)
			case name == "event":
				boundary.table = "job_events"
				boundary.predicate = target + " AND NEW.type='ATTEMPT_COMPLETED'"
			}
			remove := installUploadRollbackFault(t, pool, boundary)
			before := rollbackRows(t, pool)
			clock := func() time.Time {
				var now time.Time
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
					t.Fatal(err)
				}
				return now
			}
			started := clock()
			result, err := CompleteAttempt(ctx, pool, id, request)
			finished := clock()
			var failure *pgconn.PgError
			if !errors.As(err, &failure) || failure.Code != "PZ011" || failure.Message != "fixture upload rollback" || result.Decision != "" || result.State != "" || len(result.Manifest) != 0 {
				t.Fatal("successful completion missed fault or exposed result", result, err)
			}
			var pending struct {
				Table, Operation string
				Pending          json.RawMessage
			}
			if err := json.Unmarshal([]byte(failure.Detail), &pending); err != nil {
				t.Fatal(err)
			}
			operation := boundary.operation
			if name == "counter" {
				operation = "UPDATE"
			}
			if pending.Table != boundary.table || pending.Operation != operation {
				t.Fatal("wrong completion boundary", pending.Table, pending.Operation, boundary)
			}
			assertSuccessCompletionPrefix(t, before, decodeFencingRows(t, pending.Pending), request, refs, index, started, finished)
			if rollbackRows(t, pool) != before {
				t.Fatal("failed completion changed canonical results, authority, references or history")
			}
			remove()
			started = clock()
			result, err = CompleteAttempt(ctx, pool, id, request)
			finished = clock()
			if err != nil || result.Decision != "ACCEPTED" || result.State != "SUCCEEDED" || len(result.Manifest) == 0 {
				t.Fatal("same-request successful completion recovery", result, err)
			}
			committed := rollbackRows(t, pool)
			saved := assertSuccessCompletionPrefix(t, before, decodeFencingRows(t, []byte(committed)), request, refs, 10, started, finished)
			if !bytes.Equal(result.Manifest, saved) {
				t.Fatal("completion returned different manifest bytes")
			}
			replayRequest := request
			replayRequest.Outputs = slices.Clone(request.Outputs)
			slices.Reverse(replayRequest.Outputs)
			if replay, err := CompleteAttempt(ctx, pool, id, replayRequest); err != nil || replay.Decision != "ACCEPTED" || replay.State != "SUCCEEDED" || !bytes.Equal(replay.Manifest, saved) || rollbackRows(t, pool) != committed {
				t.Fatal("completion replay changed canonical bytes or metadata", replay, err)
			}
			changed := request
			changed.CompletionID = uuid.NewString()
			rejected, err := CompleteAttempt(ctx, pool, id, changed)
			if !errors.Is(err, ErrConflict) || rejected.Decision != "" || rejected.State != "" || len(rejected.Manifest) != 0 || rollbackRows(t, pool) != committed {
				t.Fatal("conflicting completion exposed a manifest or changed metadata", rejected, err)
			}
		})
	}
}
