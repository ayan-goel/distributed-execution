//go:build integration

package store

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

func finalizationRollbackHash(t *testing.T, r FinalizeUploadRequest) string {
	t.Helper()
	a, o := r.Authority, r.Object
	// Independent field ordering/tags protect the persisted request contract,
	// including authority and object fields shared by other production requests.
	body, err := json.Marshal(struct {
		Authority rollbackAuthorityJSON `json:"authority"`
		Upload    string                `json:"uploadId"`
		Object    rollbackObjectJSON    `json:"object"`
	}{rollbackAuthorityJSON{a.JobID, a.AttemptID, a.Generation, a.WorkerID, a.SessionID}, r.UploadID, rollbackObjectJSON{o.Key, o.Version, o.SizeBytes, o.SHA256}})
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(append([]byte("dispatch.worker.v1.FinalizeUpload\n"), body...)))
}

func assertFinalizationIntentPrefix(t *testing.T, before string, actual fencingRollbackRows, r FinalizeUploadRequest, started, finished time.Time) {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	row := fencingRow(t, actual, "artifact_finalizations", func(row map[string]any) bool {
		return row["worker_id"] == r.Authority.WorkerID && row["session_id"] == r.Authority.SessionID && row["request_id"] == r.RequestID
	})
	id, ok := row["id"].(string)
	if !ok || !canonicalUUID(id) {
		t.Fatal("invalid generated finalization UUID", row)
	}
	fencingTime(t, row["created_at"], started, finished)
	expected["artifact_finalizations"] = append(expected["artifact_finalizations"], map[string]any{"id": id, "upload_id": r.UploadID, "worker_id": r.Authority.WorkerID, "session_id": r.Authority.SessionID, "request_id": r.RequestID, "request_hash": finalizationRollbackHash(t, r), "object_version": r.Object.Version, "created_at": row["created_at"]})
	assertUploadRowsEqual(t, expected, actual)
}

func assertVerifiedArtifactPrefix(t *testing.T, prepared string, actual fencingRollbackRows, r FinalizeUploadRequest, step int, started, finished time.Time) ArtifactRecord {
	t.Helper()
	expected := decodeFencingRows(t, []byte(prepared))
	intent := fencingRow(t, expected, "artifact_finalizations", func(row map[string]any) bool {
		return row["worker_id"] == r.Authority.WorkerID && row["session_id"] == r.Authority.SessionID && row["request_id"] == r.RequestID
	})
	row := fencingIDRow(t, actual, "artifacts", "upload_id", r.UploadID)
	id, ok := row["id"].(string)
	if !ok || !canonicalUUID(id) {
		t.Fatal("invalid generated artifact UUID", row)
	}
	verified := fencingTime(t, row["verified_at"], started, finished)
	expected["artifacts"] = append(expected["artifacts"], map[string]any{"id": id, "upload_id": r.UploadID, "finalization_id": intent["id"], "object_version": r.Object.Version, "verified_at": row["verified_at"]})
	job := fencingIDRow(t, expected, "jobs", "id", r.Authority.JobID)
	if step >= 1 {
		job["event_sequence"] = json.Number(fmt.Sprint(fencingInt(t, job["event_sequence"]) + 1))
	}
	if step >= 2 {
		event := fencingRow(t, actual, "job_events", func(row map[string]any) bool {
			return row["job_id"] == r.Authority.JobID && row["type"] == "ARTIFACT_VERIFIED" && row["payload"].(map[string]any)["uploadId"] == r.UploadID
		})
		fencingTime(t, event["created_at"], started, finished)
		expected["job_events"] = append(expected["job_events"], map[string]any{"job_id": r.Authority.JobID, "attempt_id": r.Authority.AttemptID, "sequence": job["event_sequence"], "type": "ARTIFACT_VERIFIED", "payload": map[string]any{"artifactId": id, "uploadId": r.UploadID, "sizeBytes": json.Number(fmt.Sprint(r.Object.SizeBytes)), "sha256": r.Object.SHA256}, "created_at": event["created_at"]})
	}
	assertUploadRowsEqual(t, expected, actual)
	return ArtifactRecord{ArtifactID: id, UploadID: r.UploadID, Object: r.Object, VerifiedAt: verified.UTC()}
}

func TestArtifactVerificationRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for _, stage := range []string{"prepare_insert", "prepare_commit", "verify_artifact", "verify_job", "verify_event", "verify_commit", "alias_insert", "alias_commit"} {
		t.Run(stage, func(t *testing.T) {
			pool, id, request := artifactFixture(t)
			ctx := context.Background()
			verifiedCatalogArtifact(t, pool, id, request.Authority, "LOG", "stdout")
			active := queueAcquisitionJob(t, pool, nil)
			acquireSchedulerJob(t, pool, id, request.Authority.SessionID, active.ID)
			queueAcquisitionJob(t, pool, nil)
			alias := strings.HasPrefix(stage, "alias_")
			var existing *ArtifactRecord
			if alias {
				original := request
				original.RequestID = uuid.NewString()
				prior, err := FinalizeUpload(ctx, pool, id, original, verifiedFixtureObject)
				if err != nil || prior.Artifact == nil {
					t.Fatal("verified alias fixture", prior, err)
				}
				artifact := *prior.Artifact
				artifact.VerifiedAt = artifact.VerifiedAt.UTC()
				existing = &artifact
			}
			before := rollbackRows(t, pool)
			predicate := fmt.Sprintf("NEW.upload_id='%s'::uuid AND NEW.worker_id='%s'::uuid AND NEW.session_id='%s'::uuid AND NEW.request_id='%s'::uuid", request.UploadID, id.WorkerID, request.Authority.SessionID, request.RequestID)
			boundary := uploadRollbackBoundary{name: stage, table: "artifact_finalizations", operation: "INSERT", predicate: predicate, deferred: strings.HasSuffix(stage, "commit")}
			verifying := strings.HasPrefix(stage, "verify_")
			step := 0
			if verifying {
				boundary.table = "artifacts"
				boundary.predicate = fmt.Sprintf("NEW.upload_id='%s'::uuid", request.UploadID)
				switch stage {
				case "verify_job":
					step = 1
					boundary.table, boundary.operation = "jobs", "UPDATE"
					boundary.predicate = fmt.Sprintf("NEW.id='%s'::uuid", request.Authority.JobID)
				case "verify_event":
					step = 2
					boundary.table = "job_events"
					boundary.predicate = fmt.Sprintf("NEW.job_id='%s'::uuid AND NEW.type='ARTIFACT_VERIFIED' AND NEW.payload->>'uploadId'='%s'", request.Authority.JobID, request.UploadID)
				case "verify_commit":
					step = 3
				}
			}
			remove := installUploadRollbackFault(t, pool, boundary)
			clock := func() time.Time {
				var now time.Time
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
					t.Fatal(err)
				}
				return now
			}
			started := clock()
			calls := 0
			var prepared string
			verify := func(_ context.Context, object ArtifactObject) error {
				calls++
				if alias {
					t.Fatal("verified alias repeated storage verification")
				}
				if object != request.Object {
					t.Fatal("verification changed exact object", object)
				}
				snapshot := rollbackRows(t, pool)
				if prepared == "" {
					assertFinalizationIntentPrefix(t, before, decodeFencingRows(t, []byte(snapshot)), request, started, clock())
					prepared = snapshot
				} else if snapshot != prepared {
					t.Fatal("verification retry changed prepared intent or unrelated rows")
				}
				return nil
			}
			result, err := FinalizeUpload(ctx, pool, id, request, verify)
			finished := clock()
			var failure *pgconn.PgError
			if !errors.As(err, &failure) || failure.Code != "PZ011" || failure.Message != "fixture upload rollback" || result != (FinalizeUploadResult{}) {
				t.Fatal("verification missed boundary or exposed artifact", result, err)
			}
			var pending struct {
				Table, Operation string
				Pending          json.RawMessage
			}
			if err := json.Unmarshal([]byte(failure.Detail), &pending); err != nil {
				t.Fatal(err)
			}
			if pending.Table != boundary.table || pending.Operation != boundary.operation {
				t.Fatal("wrong verification fault", pending.Table, pending.Operation, boundary)
			}
			retained := before
			if verifying {
				if calls != 1 || prepared == "" {
					t.Fatal("verification fault skipped committed intent/verifier", calls)
				}
				retained = prepared
				assertVerifiedArtifactPrefix(t, prepared, decodeFencingRows(t, pending.Pending), request, step, started, finished)
			} else {
				if calls != 0 {
					t.Fatal("verification preceded committed intent", calls)
				}
				assertFinalizationIntentPrefix(t, before, decodeFencingRows(t, pending.Pending), request, started, finished)
			}
			if rollbackRows(t, pool) != retained {
				t.Fatal("verification rollback lost intent or changed rows")
			}
			remove()
			started = clock()
			result, err = FinalizeUpload(ctx, pool, id, request, verify)
			finished = clock()
			wantedCalls := 1
			if verifying {
				wantedCalls = 2
			}
			if alias {
				wantedCalls = 0
			}
			if err != nil || result.Decision != "ACCEPTED" || result.State != "FINALIZING" || result.Artifact == nil || calls != wantedCalls {
				t.Fatal("same-request verification recovery", result, calls, err)
			}
			committed := rollbackRows(t, pool)
			var expected ArtifactRecord
			if alias {
				assertFinalizationIntentPrefix(t, before, decodeFencingRows(t, []byte(committed)), request, started, finished)
				expected = *existing
			} else {
				expected = assertVerifiedArtifactPrefix(t, prepared, decodeFencingRows(t, []byte(committed)), request, 3, started, finished)
			}
			actual := *result.Artifact
			actual.VerifiedAt = actual.VerifiedAt.UTC()
			if actual != expected {
				t.Fatal("artifact response changed verified identity", actual, expected)
			}
			forbidden := func(context.Context, ArtifactObject) error {
				t.Fatal("accepted/conflicting replay accessed verification storage")
				return nil
			}
			replay, err := FinalizeUpload(ctx, pool, id, request, forbidden)
			if err != nil || replay.Decision != "ACCEPTED" || replay.State != "FINALIZING" || replay.Artifact == nil || rollbackRows(t, pool) != committed {
				t.Fatal("verified replay changed metadata", replay, err)
			}
			replayed := *replay.Artifact
			replayed.VerifiedAt = replayed.VerifiedAt.UTC()
			if replayed != expected {
				t.Fatal("verified replay changed response", replayed, expected)
			}
			changed := request
			changed.Object.Version = "different-version"
			if rejected, err := FinalizeUpload(ctx, pool, id, changed, forbidden); !errors.Is(err, ErrConflict) || rejected != (FinalizeUploadResult{}) || rollbackRows(t, pool) != committed {
				t.Fatal("conflicting verified version exposed an artifact or changed metadata", rejected, err)
			}
		})
	}
}
