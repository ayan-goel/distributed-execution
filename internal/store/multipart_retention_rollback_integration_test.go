//go:build integration

package store

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func assertMultipartRetentionRows(t *testing.T, before string, actual fencingRollbackRows, upload UploadRecord, started, finished time.Time) MultipartCleanupTombstone {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	binding := fencingIDRow(t, expected, "artifact_multipart_uploads", "upload_id", upload.UploadID)
	attempt := fencingIDRow(t, expected, "attempts", "id", upload.Authority.AttemptID)
	inactive := fencingTime(t, attempt["finished_at"], time.Unix(0, 0), started)
	row := fencingIDRow(t, actual, "multipart_cleanup_tombstones", "upload_id", upload.UploadID)
	expires := fencingTime(t, row["expires_at"], time.Unix(0, 0), started)
	if !expires.Equal(inactive.Add(24 * time.Hour)) {
		t.Fatal("multipart expiry differs from frozen default orphan policy")
	}
	created := fencingTime(t, row["created_at"], started, finished)
	expected["multipart_cleanup_tombstones"] = append(expected["multipart_cleanup_tombstones"], map[string]any{"upload_id": upload.UploadID, "backend_upload_id": binding["backend_upload_id"], "retention_seconds": json.Number("86400"), "inactive_at": attempt["finished_at"], "expires_at": row["expires_at"], "created_at": row["created_at"]})
	assertUploadRowsEqual(t, expected, actual)
	backend, _ := binding["backend_upload_id"].(string)
	return MultipartCleanupTombstone{UploadID: upload.UploadID, ObjectKey: upload.ObjectKey, InitializationID: binding["initialization_id"].(string), BackendUploadID: backend, RetentionSeconds: 86400, InactiveAt: inactive.UTC(), ExpiresAt: expires.UTC(), CreatedAt: created.UTC()}
}

func TestMultipartRetentionRollsBackInsertAndDeferredCommit(t *testing.T) {
	for _, bound := range []bool{false, true} {
		for _, deferred := range []bool{false, true} {
			t.Run(fmt.Sprintf("bound-%v/deferred-%v", bound, deferred), func(t *testing.T) {
				pool, worker, request, first := multipartRetentionFixture(t, bound)
				ctx := context.Background()
				request.RequestID = uuid.NewString()
				var second UploadResult
				var err error
				if bound {
					second, err = BindMultipartUpload(ctx, pool, worker, request, "second-backend")
				} else {
					second, err = CreateUpload(ctx, pool, worker, request)
				}
				if err != nil || second.Upload == nil {
					t.Fatal("second multipart declaration fixture", second, err)
				}
				finishMultipartRetentionAttempt(t, pool, worker, request, "OUTPUT_INVALID", "25 hours")
				owners := []UploadRecord{first, *second.Upload}
				slices.SortFunc(owners, func(a, b UploadRecord) int { return strings.Compare(a.UploadID, b.UploadID) })
				// Seal only the earlier identity, leaving a real prior cleanup decision
				// that must survive every later pending/rollback/recovery snapshot.
				if prior, err := TombstoneAbandonedMultipartUploads(ctx, pool, first.ProjectID, 1); err != nil || len(prior) != 1 || prior[0].UploadID != owners[0].UploadID {
					t.Fatal("preexisting multipart seal fixture", prior, err)
				}
				target := owners[1]
				local := nonUTCFixturePool(t, pool)
				boundary := uploadRollbackBoundary{name: "multipart", table: "multipart_cleanup_tombstones", operation: "INSERT", predicate: fmt.Sprintf("NEW.upload_id='%s'::uuid", target.UploadID), deferred: deferred}
				remove := installUploadRollbackFault(t, pool, boundary)
				if _, err := pool.Exec(ctx, "ALTER FUNCTION fixture_upload_rollback() SET timezone='UTC'"); err != nil {
					t.Fatal(err)
				}
				before := rollbackRows(t, pool)
				started := datasetRollbackClock(t, pool)
				targets, err := TombstoneAbandonedMultipartUploads(ctx, local, target.ProjectID, 10)
				finished := datasetRollbackClock(t, pool)
				if len(targets) != 0 {
					t.Fatal("failed multipart seal exposed uncommitted abort authority")
				}
				pending := datasetRollbackPending(t, err, boundary)
				assertMultipartRetentionRows(t, before, pending, target, started, finished)
				if rollbackRows(t, pool) != before {
					t.Fatal("failed multipart seal changed prior decisions or binding authority")
				}
				remove()
				started = datasetRollbackClock(t, pool)
				targets, err = TombstoneAbandonedMultipartUploads(ctx, local, target.ProjectID, 10)
				finished = datasetRollbackClock(t, pool)
				if err != nil {
					t.Fatal("multipart sealing did not recover", err)
				}
				committed := rollbackRows(t, pool)
				want := assertMultipartRetentionRows(t, before, decodeFencingRows(t, []byte(committed)), target, started, finished)
				if !slices.Equal(targets, []MultipartCleanupTombstone{want}) {
					t.Fatal("multipart target lost exact key/initializer/backend or UTC policy clocks")
				}
				if repeated, err := TombstoneAbandonedMultipartUploads(ctx, local, target.ProjectID, 10); err != nil || len(repeated) != 0 || rollbackRows(t, pool) != committed {
					t.Fatal("multipart sealing repeated or rewrote frozen authority", repeated, err)
				}
			})
		}
	}
}
