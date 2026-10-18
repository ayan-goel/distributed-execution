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

func uploadRollbackHash(t *testing.T, r UploadRequest) string {
	t.Helper()
	// Encode the persisted contract independently of UploadRequest.hash and tags.
	// Transport request UUIDs identify retries but are excluded from content identity.
	type authority struct {
		JobID      string `json:"jobId"`
		AttemptID  string `json:"attemptId"`
		Generation int64  `json:"generation"`
		WorkerID   string `json:"workerId"`
		SessionID  string `json:"sessionId"`
	}
	body, err := json.Marshal(struct {
		Authority authority `json:"authority"`
		Kind      string    `json:"kind"`
		Name      string    `json:"logicalName"`
		Bytes     int64     `json:"sizeBytes"`
		SHA256    string    `json:"sha256"`
		Parts     int       `json:"partCount"`
		PartBytes int64     `json:"partSizeBytes,omitempty"`
	}{authority{r.Authority.JobID, r.Authority.AttemptID, r.Authority.Generation, r.Authority.WorkerID, r.Authority.SessionID}, r.Kind, r.LogicalName, r.SizeBytes, r.SHA256, r.PartCount, r.PartSizeBytes})
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(append([]byte("dispatch.worker.v1.CreateUpload\n"), body...)))
}

func uploadDeclarationBoundaries(mode string, r UploadRequest, sequence int64) []uploadRollbackBoundary {
	own := fmt.Sprintf("NEW.worker_id='%s'::uuid AND NEW.session_id='%s'::uuid AND NEW.request_id='%s'::uuid", r.Authority.WorkerID, r.Authority.SessionID, r.RequestID)
	multipart := fmt.Sprintf("EXISTS(SELECT 1 FROM artifact_uploads u WHERE u.upload_id=NEW.upload_id AND u.request_id='%s'::uuid AND u.worker_id='%s'::uuid AND u.session_id='%s'::uuid)", r.RequestID, r.Authority.WorkerID, r.Authority.SessionID)
	event := func(kind string) string {
		return fmt.Sprintf("NEW.job_id='%s'::uuid AND NEW.type='%s' AND EXISTS(SELECT 1 FROM artifact_uploads u WHERE u.upload_id=(NEW.payload->>'uploadId')::uuid AND u.request_id='%s'::uuid)", r.Authority.JobID, kind, r.RequestID)
	}
	job := func(delta int64) string {
		return fmt.Sprintf("NEW.id='%s'::uuid AND NEW.event_sequence=%d", r.Authority.JobID, sequence+delta)
	}
	var steps []uploadRollbackBoundary
	if mode != "bind_existing" {
		steps = append(steps, uploadRollbackBoundary{"declaration", "artifact_uploads", "INSERT", own, false})
		if mode != "single" {
			steps = append(steps, uploadRollbackBoundary{"multipart", "artifact_multipart_uploads", "INSERT", multipart, false})
		}
		steps = append(steps, uploadRollbackBoundary{"created_job", "jobs", "UPDATE", job(1), false}, uploadRollbackBoundary{"created_event", "job_events", "INSERT", event("UPLOAD_CREATED"), false})
	}
	if strings.HasPrefix(mode, "bind_") {
		delta := int64(2)
		if mode == "bind_existing" {
			delta = 1
		}
		steps = append(steps, uploadRollbackBoundary{"backend", "artifact_multipart_uploads", "UPDATE", multipart, false}, uploadRollbackBoundary{"initialized_job", "jobs", "UPDATE", job(delta), false}, uploadRollbackBoundary{"initialized_event", "job_events", "INSERT", event("MULTIPART_INITIALIZED"), false})
	}
	commit := uploadRollbackBoundary{"commit", "artifact_uploads", "INSERT", own, true}
	if mode == "bind_existing" {
		commit.table, commit.operation, commit.predicate = "artifact_multipart_uploads", "UPDATE", multipart
	}
	return append(steps, commit)
}

func assertUploadDeclarationPrefix(t *testing.T, before string, actual fencingRollbackRows, mode string, r UploadRequest, steps []uploadRollbackBoundary, step int, started, finished time.Time) UploadRecord {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	reached := func(name string) bool {
		index := slices.IndexFunc(steps, func(b uploadRollbackBoundary) bool { return b.name == name })
		return index >= 0 && index <= step
	}
	number := func(value int64) json.Number { return json.Number(fmt.Sprint(value)) }
	job := fencingIDRow(t, expected, "jobs", "id", r.Authority.JobID)
	project := job["project_id"].(string)
	row := fencingRow(t, actual, "artifact_uploads", func(row map[string]any) bool {
		return row["request_id"] == r.RequestID && row["worker_id"] == r.Authority.WorkerID && row["session_id"] == r.Authority.SessionID
	})
	uploadID, ok := row["upload_id"].(string)
	if !ok || !canonicalUUID(uploadID) {
		t.Fatal("invalid generated upload UUID", row)
	}
	key := fmt.Sprintf("projects/%s/jobs/%s/attempts/%s/uploads/%s", project, r.Authority.JobID, r.Authority.AttemptID, uploadID)
	var created time.Time
	if mode != "bind_existing" {
		created = fencingTime(t, row["created_at"], started, finished)
		expected["artifact_uploads"] = append(expected["artifact_uploads"], map[string]any{"upload_id": uploadID, "project_id": project, "job_id": r.Authority.JobID, "attempt_id": r.Authority.AttemptID, "worker_id": r.Authority.WorkerID, "session_id": r.Authority.SessionID, "generation": number(r.Authority.Generation), "request_id": r.RequestID, "request_hash": uploadRollbackHash(t, r), "kind": r.Kind, "logical_name": r.LogicalName, "size_bytes": number(r.SizeBytes), "sha256": r.SHA256, "part_count": number(int64(r.PartCount)), "part_size_bytes": number(r.PartSizeBytes), "object_key": key, "created_at": row["created_at"]})
	} else {
		original := fencingIDRow(t, expected, "artifact_uploads", "upload_id", uploadID)
		var err error
		created, err = time.Parse(time.RFC3339Nano, original["created_at"].(string))
		if err != nil {
			t.Fatal(err)
		}
	}
	result := UploadRecord{UploadID: uploadID, ProjectID: project, ObjectKey: key, Authority: r.Authority, Kind: r.Kind, LogicalName: r.LogicalName, SHA256: r.SHA256, SizeBytes: r.SizeBytes, PartCount: r.PartCount, PartSizeBytes: r.PartSizeBytes, CreatedAt: created.UTC()}
	if reached("multipart") || mode == "bind_existing" {
		multipart := fencingIDRow(t, actual, "artifact_multipart_uploads", "upload_id", uploadID)
		initialization, ok := multipart["initialization_id"].(string)
		if !ok || !canonicalUUID(initialization) {
			t.Fatal("invalid multipart initialization UUID", multipart)
		}
		result.InitializationID = initialization
		if mode != "bind_existing" {
			fencingTime(t, multipart["created_at"], started, finished)
			expected["artifact_multipart_uploads"] = append(expected["artifact_multipart_uploads"], map[string]any{"upload_id": uploadID, "initialization_id": initialization, "backend_upload_id": nil, "created_at": multipart["created_at"]})
		}
		if reached("backend") {
			result.BackendUploadID = "fixture-bound-backend"
			target := fencingIDRow(t, expected, "artifact_multipart_uploads", "upload_id", uploadID)
			target["backend_upload_id"] = result.BackendUploadID
		}
	}
	for _, transition := range []struct {
		job, event, kind string
		payload          map[string]any
	}{
		{"created_job", "created_event", "UPLOAD_CREATED", map[string]any{"uploadId": uploadID, "kind": r.Kind, "logicalName": r.LogicalName, "sizeBytes": number(r.SizeBytes), "sha256": r.SHA256}},
		{"initialized_job", "initialized_event", "MULTIPART_INITIALIZED", map[string]any{"uploadId": uploadID, "initializationId": result.InitializationID}},
	} {
		if reached(transition.job) {
			job["event_sequence"] = number(fencingInt(t, job["event_sequence"]) + 1)
		}
		if reached(transition.event) {
			event := fencingRow(t, actual, "job_events", func(row map[string]any) bool {
				return row["job_id"] == r.Authority.JobID && row["type"] == transition.kind && row["payload"].(map[string]any)["uploadId"] == uploadID
			})
			fencingTime(t, event["created_at"], started, finished)
			expected["job_events"] = append(expected["job_events"], map[string]any{"job_id": r.Authority.JobID, "sequence": job["event_sequence"], "attempt_id": r.Authority.AttemptID, "type": transition.kind, "payload": transition.payload, "created_at": event["created_at"]})
		}
	}
	assertUploadRowsEqual(t, expected, actual)
	return result
}

func TestUploadDeclarationRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for _, mode := range []string{"single", "multipart", "bind_new", "bind_existing"} {
		// Enumerate names before fixture creation; concrete predicates bind its UUIDs
		// and original event sequence only after unrelated history is established.
		for index, b := range uploadDeclarationBoundaries(mode, UploadRequest{}, 0) {
			t.Run(mode+"/"+b.name, func(t *testing.T) {
				pool, id, request := uploadFixture(t, MaxMultipartUploadBytes)
				ctx := context.Background()
				if mode != "single" {
					request.SizeBytes, request.PartSizeBytes, request.PartCount = MaxUploadBytes+3, 8<<20, 9
				}
				verifiedCatalogArtifact(t, pool, id, request.Authority, "LOG", "stdout")
				queueAcquisitionJob(t, pool, nil)
				// A second unbound row makes an overbroad backend UPDATE observable;
				// single-part history alone cannot expose a missing upload predicate.
				unrelated := request
				unrelated.RequestID = uuid.NewString()
				unrelated.SizeBytes, unrelated.PartSizeBytes, unrelated.PartCount = MinUploadPartBytes+3, MinUploadPartBytes, 2
				if prior, err := CreateUpload(ctx, pool, id, unrelated); err != nil || prior.Upload == nil || prior.Upload.BackendUploadID != "" {
					t.Fatal("unrelated unbound multipart fixture", prior, err)
				}
				var existing *UploadRecord
				if mode == "bind_existing" {
					prior, err := CreateUpload(ctx, pool, id, request)
					if err != nil || prior.Upload == nil {
						t.Fatal(prior, err)
					}
					existing = prior.Upload
				}
				before := rollbackRows(t, pool)
				baseline := decodeFencingRows(t, []byte(before))
				job := fencingIDRow(t, baseline, "jobs", "id", request.Authority.JobID)
				attempt := fencingIDRow(t, baseline, "attempts", "id", request.Authority.AttemptID)
				lease, err := time.Parse(time.RFC3339Nano, attempt["lease_expires_at"].(string))
				if err != nil {
					t.Fatal(err)
				}
				phase, err := time.Parse(time.RFC3339Nano, attempt["phase_deadline"].(string))
				if err != nil {
					t.Fatal(err)
				}
				steps := uploadDeclarationBoundaries(mode, request, fencingInt(t, job["event_sequence"]))
				boundary := steps[index]
				remove := installUploadRollbackFault(t, pool, boundary)
				call := func(r UploadRequest, backend string) (UploadResult, error) {
					if strings.HasPrefix(mode, "bind_") {
						return BindMultipartUpload(ctx, pool, id, r, backend)
					}
					return CreateUpload(ctx, pool, id, r)
				}
				clock := func() time.Time {
					var now time.Time
					if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
						t.Fatal(err)
					}
					return now
				}
				started := clock()
				result, err := call(request, "fixture-bound-backend")
				finished := clock()
				var failure *pgconn.PgError
				if !errors.As(err, &failure) || failure.Code != "PZ011" || failure.Message != "fixture upload rollback" || result != (UploadResult{}) {
					t.Fatal("upload missed boundary or exposed a declaration", result, err)
				}
				var pending struct {
					Table, Operation string
					Pending          json.RawMessage
				}
				if err := json.Unmarshal([]byte(failure.Detail), &pending); err != nil {
					t.Fatal(err)
				}
				if pending.Table != boundary.table || pending.Operation != boundary.operation {
					t.Fatal("wrong upload fault", pending.Table, pending.Operation, boundary)
				}
				assertUploadDeclarationPrefix(t, before, decodeFencingRows(t, pending.Pending), mode, request, steps, index, started, finished)
				if rollbackRows(t, pool) != before {
					t.Fatal("failed upload changed authority, history or declarations")
				}
				remove()
				started = clock()
				result, err = call(request, "fixture-bound-backend")
				finished = clock()
				if err != nil || result.Decision != "ACCEPTED" || result.State != "FINALIZING" || result.Upload == nil || !result.LeaseExpiresAt.Equal(lease) || !result.PhaseDeadline.Equal(phase) {
					t.Fatal("upload recovery changed authority", result, err)
				}
				fencingTime(t, result.ServerTime.UTC().Format(time.RFC3339Nano), started, finished)
				committed := rollbackRows(t, pool)
				expected := assertUploadDeclarationPrefix(t, before, decodeFencingRows(t, []byte(committed)), mode, request, steps, len(steps)-1, started, finished)
				actual := *result.Upload
				actual.CreatedAt = actual.CreatedAt.UTC()
				if actual != expected {
					t.Fatal("upload response disagrees with independently checked declaration", actual, expected)
				}
				if existing != nil && (actual.UploadID != existing.UploadID || actual.InitializationID != existing.InitializationID || !actual.CreatedAt.Equal(existing.CreatedAt)) {
					t.Fatal("binding replaced durable initialization", actual, existing)
				}
				started = clock()
				replay, err := call(request, "fixture-bound-backend")
				finished = clock()
				if err != nil || replay.Decision != "ACCEPTED" || replay.State != "FINALIZING" || replay.Upload == nil || !replay.LeaseExpiresAt.Equal(lease) || !replay.PhaseDeadline.Equal(phase) || rollbackRows(t, pool) != committed {
					t.Fatal("upload replay changed rows or authority", replay, err)
				}
				replayed := *replay.Upload
				replayed.CreatedAt = replayed.CreatedAt.UTC()
				if replayed != expected {
					t.Fatal("upload replay changed response identity", replayed, expected)
				}
				fencingTime(t, replay.ServerTime.UTC().Format(time.RFC3339Nano), started, finished)
				changed := request
				changed.SHA256 = strings.Repeat("b", 64)
				if _, err := call(changed, "fixture-bound-backend"); !errors.Is(err, ErrConflict) || rollbackRows(t, pool) != committed {
					t.Fatal("conflicting declaration changed metadata", err)
				}
				if strings.HasPrefix(mode, "bind_") {
					if _, err := call(request, "different-backend"); !errors.Is(err, ErrConflict) || rollbackRows(t, pool) != committed {
						t.Fatal("binding changed its immutable backend", err)
					}
				}
			})
		}
	}
}
