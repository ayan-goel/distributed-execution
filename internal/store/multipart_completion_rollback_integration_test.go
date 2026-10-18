//go:build integration

package store

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

type rollbackAuthorityJSON struct {
	JobID      string `json:"jobId"`
	AttemptID  string `json:"attemptId"`
	Generation int64  `json:"generation"`
	WorkerID   string `json:"workerId"`
	SessionID  string `json:"sessionId"`
}

type rollbackObjectJSON struct {
	Key     string `json:"key"`
	Version string `json:"version"`
	Bytes   int64  `json:"sizeBytes"`
	SHA256  string `json:"sha256"`
}

func multipartRollbackHash(t *testing.T, r MultipartCompletionRequest) string {
	t.Helper()
	// Keep request, authority, part and object encoding independent of production
	// tags so accidental changes cannot silently redefine persisted replay identity.
	type part struct {
		Number int    `json:"number"`
		ETag   string `json:"etag"`
		SHA256 string `json:"sha256"`
	}
	parts := make([]part, 0, len(r.Parts))
	for _, p := range r.Parts {
		parts = append(parts, part{p.Number, p.ETag, p.SHA256})
	}
	var object *rollbackObjectJSON
	if r.Object != nil {
		object = &rollbackObjectJSON{r.Object.Key, r.Object.Version, r.Object.SizeBytes, r.Object.SHA256}
	}
	a := r.Authority
	body, err := json.Marshal(struct {
		Authority rollbackAuthorityJSON `json:"authority"`
		Upload    string                `json:"uploadId"`
		Parts     []part                `json:"parts"`
		Object    *rollbackObjectJSON   `json:"object,omitempty"`
	}{rollbackAuthorityJSON{a.JobID, a.AttemptID, a.Generation, a.WorkerID, a.SessionID}, r.UploadID, parts, object})
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(append([]byte("dispatch.worker.v1.CompleteMultipartUpload\n"), body...)))
}

func assertMultipartPreparedPrefix(t *testing.T, before string, actual fencingRollbackRows, r MultipartCompletionRequest, started, finished time.Time) {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	intent := fencingIDRow(t, actual, "artifact_multipart_completions", "upload_id", r.UploadID)
	fencingTime(t, intent["created_at"], started, finished)
	var parts []any
	for _, p := range r.Parts {
		parts = append(parts, map[string]any{"number": json.Number(fmt.Sprint(p.Number)), "etag": p.ETag, "sha256": p.SHA256})
	}
	expected["artifact_multipart_completions"] = append(expected["artifact_multipart_completions"], map[string]any{"upload_id": r.UploadID, "worker_id": r.Authority.WorkerID, "session_id": r.Authority.SessionID, "request_id": r.RequestID, "request_hash": multipartRollbackHash(t, r), "parts": parts, "object_version": nil, "created_at": intent["created_at"], "stored_at": nil})
	assertUploadRowsEqual(t, expected, actual)
}

func assertMultipartStoredPrefix(t *testing.T, prepared string, actual fencingRollbackRows, u UploadRecord, step int, started, finished time.Time) {
	t.Helper()
	expected := decodeFencingRows(t, []byte(prepared))
	row := fencingIDRow(t, expected, "artifact_multipart_completions", "upload_id", u.UploadID)
	pending := fencingIDRow(t, actual, "artifact_multipart_completions", "upload_id", u.UploadID)
	fencingTime(t, pending["stored_at"], started, finished)
	row["object_version"], row["stored_at"] = "exact-version", pending["stored_at"]
	job := fencingIDRow(t, expected, "jobs", "id", u.Authority.JobID)
	if step >= 1 {
		job["event_sequence"] = json.Number(fmt.Sprint(fencingInt(t, job["event_sequence"]) + 1))
	}
	if step >= 2 {
		event := fencingRow(t, actual, "job_events", func(row map[string]any) bool {
			return row["job_id"] == u.Authority.JobID && row["type"] == "MULTIPART_STORED" && row["payload"].(map[string]any)["uploadId"] == u.UploadID
		})
		fencingTime(t, event["created_at"], started, finished)
		expected["job_events"] = append(expected["job_events"], map[string]any{"job_id": u.Authority.JobID, "attempt_id": u.Authority.AttemptID, "sequence": job["event_sequence"], "type": "MULTIPART_STORED", "payload": map[string]any{"uploadId": u.UploadID, "initializationId": u.InitializationID}, "created_at": event["created_at"]})
	}
	assertUploadRowsEqual(t, expected, actual)
}

func TestMultipartCompletionRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for _, stage := range []string{"prepare_insert", "prepare_commit", "store_version", "store_job", "store_event", "store_commit"} {
		t.Run(stage, func(t *testing.T) {
			pool, id, declaration := uploadFixture(t)
			ctx := context.Background()
			declaration.SizeBytes, declaration.PartSizeBytes, declaration.PartCount = MinUploadPartBytes+3, MinUploadPartBytes, 2
			create := func(d UploadRequest, backend string) (UploadRecord, MultipartCompletionRequest) {
				bound, err := BindMultipartUpload(ctx, pool, id, d, backend)
				if err != nil || bound.Upload == nil {
					t.Fatal(bound, err)
				}
				request := MultipartCompletionRequest{Authority: d.Authority, RequestID: uuid.NewString(), UploadID: bound.Upload.UploadID, Parts: []MultipartCompletionPart{{Number: 1, ETag: "first-etag", SHA256: d.SHA256}, {Number: 2, ETag: "last-etag", SHA256: strings.Repeat("b", 64)}}, Object: &ArtifactObject{Key: bound.Upload.ObjectKey, SizeBytes: d.SizeBytes, SHA256: d.SHA256}}
				declareMultipartCompletionParts(t, pool, id, request)
				return *bound.Upload, request
			}
			upload, request := create(declaration, "target-backend")
			other := declaration
			other.RequestID = uuid.NewString()
			_, unrelated := create(other, "unrelated-backend")
			unavailable := errors.New("fixture storage unavailable")
			if _, err := CompleteMultipartUpload(ctx, pool, id, unrelated, func(context.Context, UploadRecord, []MultipartCompletionPart) (string, error) { return "", unavailable }); !errors.Is(err, unavailable) {
				t.Fatal("unrelated prepared fixture", err)
			}
			verifiedCatalogArtifact(t, pool, id, declaration.Authority, "LOG", "stdout")
			// Separate active and queued jobs expose overbroad sequence updates and
			// ensure storage completion preserves another attempt's live authority.
			active := queueAcquisitionJob(t, pool, nil)
			acquireSchedulerJob(t, pool, id, declaration.Authority.SessionID, active.ID)
			queueAcquisitionJob(t, pool, nil)
			before := rollbackRows(t, pool)
			predicate := fmt.Sprintf("NEW.upload_id='%s'::uuid AND NEW.worker_id='%s'::uuid AND NEW.session_id='%s'::uuid AND NEW.request_id='%s'::uuid", request.UploadID, id.WorkerID, request.Authority.SessionID, request.RequestID)
			boundary := uploadRollbackBoundary{name: stage, table: "artifact_multipart_completions", operation: "INSERT", predicate: predicate, deferred: stage == "prepare_commit"}
			storing := strings.HasPrefix(stage, "store_")
			step := 0
			if storing {
				boundary.operation = "UPDATE"
				switch stage {
				case "store_job":
					step = 1
					boundary.table = "jobs"
					boundary.predicate = fmt.Sprintf("NEW.id='%s'::uuid", request.Authority.JobID)
				case "store_event":
					step = 2
					boundary.table, boundary.operation = "job_events", "INSERT"
					boundary.predicate = fmt.Sprintf("NEW.job_id='%s'::uuid AND NEW.type='MULTIPART_STORED' AND NEW.payload->>'uploadId'='%s'", request.Authority.JobID, request.UploadID)
				case "store_commit":
					step = 3
					boundary.deferred = true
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
			var prepared string
			calls := 0
			started := clock()
			complete := func(_ context.Context, u UploadRecord, parts []MultipartCompletionPart) (string, error) {
				calls++
				if u != upload || !slices.Equal(parts, request.Parts) {
					t.Fatal("storage callback changed upload or part evidence", u, parts)
				}
				snapshot := rollbackRows(t, pool)
				if prepared == "" {
					assertMultipartPreparedPrefix(t, before, decodeFencingRows(t, []byte(snapshot)), request, started, clock())
					prepared = snapshot
				} else if snapshot != prepared {
					t.Fatal("storage retry changed durable intent or unrelated rows")
				}
				return "exact-version", nil
			}
			result, err := CompleteMultipartUpload(ctx, pool, id, request, complete)
			finished := clock()
			var failure *pgconn.PgError
			if !errors.As(err, &failure) || failure.Code != "PZ011" || failure.Message != "fixture upload rollback" || result != (MultipartCompletionResult{}) {
				t.Fatal("multipart completion missed boundary or exposed result", result, err)
			}
			var pending struct {
				Table, Operation string
				Pending          json.RawMessage
			}
			if err := json.Unmarshal([]byte(failure.Detail), &pending); err != nil {
				t.Fatal(err)
			}
			if pending.Table != boundary.table || pending.Operation != boundary.operation {
				t.Fatal("wrong completion fault", pending.Table, pending.Operation, boundary)
			}
			retained := before
			if storing {
				if calls != 1 || prepared == "" {
					t.Fatal("stored fault did not follow durable intent/storage callback", calls)
				}
				retained = prepared
				assertMultipartStoredPrefix(t, prepared, decodeFencingRows(t, pending.Pending), upload, step, started, finished)
			} else {
				if calls != 0 {
					t.Fatal("storage ran before prepared intent committed", calls)
				}
				assertMultipartPreparedPrefix(t, before, decodeFencingRows(t, pending.Pending), request, started, finished)
			}
			if rollbackRows(t, pool) != retained {
				t.Fatal("completion rollback lost intent or mutated authority/history")
			}
			remove()
			started = clock()
			result, err = CompleteMultipartUpload(ctx, pool, id, request, complete)
			finished = clock()
			wantedCalls := 1
			if storing {
				wantedCalls = 2
			}
			if err != nil || result.Decision != "ACCEPTED" || result.State != "FINALIZING" || result.Version != "exact-version" || result.Upload == nil || *result.Upload != upload || calls != wantedCalls {
				t.Fatal("same-request completion recovery", result, calls, err)
			}
			committed := rollbackRows(t, pool)
			assertMultipartStoredPrefix(t, prepared, decodeFencingRows(t, []byte(committed)), upload, 3, started, finished)
			forbidden := func(context.Context, UploadRecord, []MultipartCompletionPart) (string, error) {
				t.Fatal("replay/conflict repeated storage mutation")
				return "", nil
			}
			if replay, err := CompleteMultipartUpload(ctx, pool, id, request, forbidden); err != nil || replay.Decision != "ACCEPTED" || replay.Version != result.Version || replay.Upload == nil || *replay.Upload != upload || rollbackRows(t, pool) != committed {
				t.Fatal("completion replay changed version, authority or history", replay, err)
			}
			changed := request
			changed.Parts = slices.Clone(request.Parts)
			changed.Parts[1].ETag = "different-etag"
			if _, err := CompleteMultipartUpload(ctx, pool, id, changed, forbidden); !errors.Is(err, ErrConflict) || rollbackRows(t, pool) != committed {
				t.Fatal("conflicting multipart completion changed intent", err)
			}
		})
	}
}
