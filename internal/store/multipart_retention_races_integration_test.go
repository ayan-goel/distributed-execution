//go:build integration

package store

import (
	"context"
	"testing"
	"time"
)

func TestMultipartRetentionShortPolicyFloorAndFrozenPolicy(t *testing.T) {
	pool, id, request, upload := multipartRetentionFixture(t, false)
	ctx := context.Background()
	finishMultipartRetentionAttempt(t, pool, id, request, "OUTPUT_INVALID", "90 seconds")
	policy := DefaultRetentionPolicy()
	policy.OrphanUploadSeconds = 1
	if err := SetRetentionPolicy(ctx, pool, upload.ProjectID, policy); err != nil {
		t.Fatal(err)
	}
	if created, err := TombstoneAbandonedMultipartUploads(ctx, pool, upload.ProjectID, 1); err != nil || len(created) != 0 {
		t.Fatal("short policy bypassed grant delivery floor", created, err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO multipart_cleanup_tombstones(upload_id) VALUES($1)", upload.UploadID); err == nil {
		t.Fatal("direct insertion bypassed grant delivery floor")
	}
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '3 minutes' WHERE id=$1", request.Authority.AttemptID); err != nil {
		t.Fatal(err)
	}
	created, err := TombstoneAbandonedMultipartUploads(ctx, pool, upload.ProjectID, 1)
	if err != nil || len(created) != 1 || created[0].RetentionSeconds != 1 || !created[0].ExpiresAt.Equal(created[0].InactiveAt.Add(2*time.Minute)) {
		t.Fatal("floor or policy evidence changed", created, err)
	}
	policy.OrphanUploadSeconds = 72 * 3600
	if err := SetRetentionPolicy(ctx, pool, upload.ProjectID, policy); err != nil {
		t.Fatal(err)
	}
	var seconds int64
	if err := pool.QueryRow(ctx, "SELECT retention_seconds FROM multipart_cleanup_tombstones WHERE upload_id=$1", upload.UploadID).Scan(&seconds); err != nil || seconds != 1 {
		t.Fatal("later policy replaced a committed decision", seconds, err)
	}
}

func TestMultipartRetentionRejectsMissingAndNonfiniteCompletionTime(t *testing.T) {
	for _, value := range []string{"NULL", "'infinity'::timestamptz", "'-infinity'::timestamptz"} {
		t.Run(value, func(t *testing.T) {
			pool, id, request, upload := multipartRetentionFixture(t, false)
			ctx := context.Background()
			finishMultipartRetentionAttempt(t, pool, id, request, "OUTPUT_INVALID", "25 hours")
			// Fixed SQL literals exercise corrupt clock evidence only in the
			// disposable fixture; missing timestamps cannot authorize an abort.
			if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at="+value+" WHERE id=$1", request.Authority.AttemptID); err != nil {
				t.Fatal(err)
			}
			if created, err := TombstoneAbandonedMultipartUploads(ctx, pool, upload.ProjectID, 1); err != nil || len(created) != 0 {
				t.Fatal("invalid completion time authorized cleanup", created, err)
			}
			if _, err := pool.Exec(ctx, "INSERT INTO multipart_cleanup_tombstones(upload_id) VALUES($1)", upload.UploadID); err == nil {
				t.Fatal("direct insertion accepted invalid completion time")
			}
		})
	}
}

func TestMultipartRetentionSerializesPolicyExtension(t *testing.T) {
	pool, id, request, upload := multipartRetentionFixture(t, false)
	ctx := context.Background()
	finishMultipartRetentionAttempt(t, pool, id, request, "OUTPUT_INVALID", "25 hours")
	policy := DefaultRetentionPolicy()
	policy.OrphanUploadSeconds = 48 * 3600
	start, policyDone := make(chan struct{}), make(chan error, 1)
	go func() {
		<-start
		policyDone <- SetRetentionPolicy(ctx, pool, upload.ProjectID, policy)
	}()
	close(start)
	created, err := TombstoneAbandonedMultipartUploads(ctx, pool, upload.ProjectID, 1)
	if policyErr := <-policyDone; policyErr != nil {
		t.Fatal(policyErr)
	}
	if err != nil || len(created) > 1 || len(created) == 1 && created[0].RetentionSeconds != 86400 {
		t.Fatal("policy and eligibility did not serialize", created, err)
	}
	if again, err := TombstoneAbandonedMultipartUploads(ctx, pool, upload.ProjectID, 1); err != nil || len(again) != 0 {
		t.Fatal("cleanup ignored extended policy or replayed decision", again, err)
	}
}

func TestMultipartRetentionSerializesLateBinding(t *testing.T) {
	for range 4 {
		pool, id, request, upload := multipartRetentionFixture(t, false)
		ctx := context.Background()
		finishMultipartRetentionAttempt(t, pool, id, request, "OUTPUT_INVALID", "25 hours")
		start, bindingDone := make(chan struct{}), make(chan error, 1)
		go func() {
			<-start
			_, err := pool.Exec(ctx, "UPDATE artifact_multipart_uploads SET backend_upload_id='race-winner' WHERE upload_id=$1", upload.UploadID)
			bindingDone <- err
		}()
		close(start)
		created, err := TombstoneAbandonedMultipartUploads(ctx, pool, upload.ProjectID, 1)
		bindingErr := <-bindingDone
		if err != nil || len(created) != 1 {
			t.Fatal(created, err)
		}
		var backend string
		if err := pool.QueryRow(ctx, "SELECT COALESCE(backend_upload_id,'') FROM artifact_multipart_uploads WHERE upload_id=$1", upload.UploadID).Scan(&backend); err != nil {
			t.Fatal(err)
		}
		// Either binding wins before sealing, or sealing rejects the binding.
		// A committed winner must never be absent from cleanup's frozen identity.
		if created[0].BackendUploadID != backend || bindingErr == nil && backend != "race-winner" || bindingErr != nil && backend != "" {
			t.Fatal("binding raced past immutable cleanup identity", created, bindingErr)
		}
	}
}
