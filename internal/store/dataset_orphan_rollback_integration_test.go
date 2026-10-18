//go:build integration

package store

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
)

func assertDatasetOrphanRows(t *testing.T, before string, actual fencingRollbackRows, ids []string, started, finished time.Time) []DatasetOrphanUploadTombstone {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	ordered := slices.Clone(ids)
	slices.Sort(ordered)
	targets := make([]DatasetOrphanUploadTombstone, 0, len(ids))
	for _, id := range ordered {
		upload := fencingIDRow(t, expected, "dataset_uploads", "id", id)
		inactive := fencingTime(t, upload["created_at"], time.Unix(0, 0), started)
		row := fencingIDRow(t, actual, "dataset_orphan_upload_tombstones", "upload_id", id)
		expires := fencingTime(t, row["expires_at"], time.Unix(0, 0), started)
		created := fencingTime(t, row["created_at"], started, finished)
		cleanup, err := time.Parse(time.RFC3339Nano, row["cleanup_after"].(string))
		if err != nil || !expires.Equal(inactive.Add(120*time.Second)) || !cleanup.Equal(created.Add(120*time.Second)) {
			t.Fatal("dataset orphan seal changed policy floor or post-seal grant grace", err)
		}
		if _, offset := cleanup.Zone(); offset != 0 {
			t.Fatal("dataset cleanup grace is not UTC")
		}
		var protected any
		for _, dataset := range expected["datasets"] {
			if dataset["upload_id"] == id {
				protected = dataset["object_version"]
			}
		}
		expected["dataset_orphan_upload_tombstones"] = append(expected["dataset_orphan_upload_tombstones"], map[string]any{"upload_id": id, "protected_version": protected, "retention_seconds": json.Number("43"), "inactive_at": upload["created_at"], "expires_at": row["expires_at"], "created_at": row["created_at"], "cleanup_after": row["cleanup_after"]})
		version, _ := protected.(string)
		targets = append(targets, DatasetOrphanUploadTombstone{UploadID: id, ObjectKey: upload["object_key"].(string), ProtectedVersion: version, RetentionSeconds: 43, InactiveAt: inactive.UTC(), ExpiresAt: expires.UTC(), CreatedAt: created.UTC(), CleanupAfter: cleanup.UTC()})
	}
	assertUploadRowsEqual(t, expected, actual)
	return targets
}

func TestDatasetOrphanRetentionRollsBackEachInsertAndDeferredCommit(t *testing.T) {
	for index, name := range []string{"registered", "unregistered", "commit"} {
		t.Run(name, func(t *testing.T) {
			pool, principal, registered, request, _ := datasetRemovalFixture(t)
			ctx := context.Background()
			request.RequestID, request.Name = uuid.NewString(), "unregistered"
			unregistered, err := CreateDatasetUpload(ctx, pool, request)
			if err != nil {
				t.Fatal(err)
			}
			var foreign string
			if err := pool.QueryRow(ctx, "INSERT INTO projects(name,cpu_quota,memory_quota_mib,concurrency_quota) VALUES('foreign',4000,8192,4) RETURNING id::text").Scan(&foreign); err != nil {
				t.Fatal(err)
			}
			other := request
			other.ProjectID, other.RequestID, other.Name = foreign, uuid.NewString(), "foreign"
			if _, err := CreateDatasetUpload(ctx, pool, other); err != nil {
				t.Fatal(err)
			}
			// Age declarations before the fresh one; registered and foreign old
			// declarations remain real eligibility candidates with distinct scopes.
			ageDatasetUploadFixture(t, pool)
			request.RequestID, request.Name = uuid.NewString(), "fresh"
			if _, err := CreateDatasetUpload(ctx, pool, request); err != nil {
				t.Fatal(err)
			}
			policy := DefaultRetentionPolicy()
			policy.OrphanUploadSeconds = 43
			if err := SetRetentionPolicy(ctx, pool, principal.ProjectID, policy); err != nil {
				t.Fatal(err)
			}
			ids := []string{registered.UploadID, unregistered.ID}
			local := nonUTCFixturePool(t, pool)
			boundary := uploadRollbackBoundary{name: name, table: "dataset_orphan_upload_tombstones", operation: "INSERT", predicate: fmt.Sprintf("NEW.upload_id='%s'::uuid", ids[index%2]), deferred: index == 2}
			remove := installUploadRollbackFault(t, pool, boundary)
			if _, err := pool.Exec(ctx, "ALTER FUNCTION fixture_upload_rollback() SET timezone='UTC'"); err != nil {
				t.Fatal(err)
			}
			before := rollbackRows(t, pool)
			started := datasetRollbackClock(t, pool)
			targets, err := TombstoneDatasetOrphanUploads(ctx, local, principal.ProjectID, 10)
			finished := datasetRollbackClock(t, pool)
			if len(targets) != 0 {
				t.Fatal("failed dataset seal exposed uncommitted cleanup authority")
			}
			pending := datasetRollbackPending(t, err, boundary)
			assertDatasetOrphanRows(t, before, pending, ids, started, finished)
			if rollbackRows(t, pool) != before {
				t.Fatal("failed dataset seal changed registration, grants or other scopes")
			}
			remove()
			started = datasetRollbackClock(t, pool)
			targets, err = TombstoneDatasetOrphanUploads(ctx, local, principal.ProjectID, 10)
			finished = datasetRollbackClock(t, pool)
			if err != nil {
				t.Fatal("dataset sealing did not recover", err)
			}
			committed := rollbackRows(t, pool)
			want := assertDatasetOrphanRows(t, before, decodeFencingRows(t, []byte(committed)), ids, started, finished)
			if !slices.Equal(targets, want) {
				t.Fatal("dataset target changed exact key, exclusion, policy or UTC grace")
			}
			if repeated, err := TombstoneDatasetOrphanUploads(ctx, local, principal.ProjectID, 10); err != nil || len(repeated) != 0 || rollbackRows(t, pool) != committed {
				t.Fatal("dataset sealing repeated or changed frozen decisions", repeated, err)
			}
		})
	}
}
