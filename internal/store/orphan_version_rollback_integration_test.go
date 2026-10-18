//go:build integration

package store

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"
)

func assertOrphanVersionRows(t *testing.T, before string, actual fencingRollbackRows, upload OrphanUploadTombstone, versions []string, started, finished time.Time) []OrphanVersionTombstone {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	targets := make([]OrphanVersionTombstone, 0, len(versions))
	for _, version := range versions {
		row := fencingRow(t, actual, "orphan_version_tombstones", func(row map[string]any) bool {
			return row["upload_id"] == upload.UploadID && row["object_version"] == version
		})
		created := fencingTime(t, row["created_at"], started, finished)
		expected["orphan_version_tombstones"] = append(expected["orphan_version_tombstones"], map[string]any{"upload_id": upload.UploadID, "object_version": version, "created_at": row["created_at"], "deleted_at": nil, "last_attempt_at": nil})
		targets = append(targets, OrphanVersionTombstone{UploadID: upload.UploadID, ObjectKey: upload.ObjectKey, Version: version, CreatedAt: created.UTC()})
	}
	assertUploadRowsEqual(t, expected, actual)
	return targets
}

func TestOrphanVersionsRollBackEachInsertAndDeferredCommit(t *testing.T) {
	for _, protected := range []bool{false, true} {
		for index, name := range []string{"alpha", "omega", "commit"} {
			t.Run(fmt.Sprintf("protected-%v/%s", protected, name), func(t *testing.T) {
				pool, project, _ := orphanRetentionRollbackFixture(t)
				ctx := context.Background()
				uploads, err := TombstoneOrphanUploads(ctx, pool, project, 10)
				if err != nil || len(uploads) != 6 {
					t.Fatal("sealed version owner fixture", len(uploads), err)
				}
				var target OrphanUploadTombstone
				for _, upload := range uploads {
					if (upload.ProtectedVersion != "") == protected {
						target = upload
						break
					}
				}
				if target.UploadID == "" {
					t.Fatal("missing verified/null exclusion fixture")
				}
				// Existing same-owner and other-owner receipts make conflict handling
				// and upload scoping observable without reclassifying verified bytes.
				for _, upload := range uploads {
					if prior, err := TombstoneOrphanVersions(ctx, pool, upload.UploadID, []string{"retained-version"}); err != nil || len(prior) != 1 {
						t.Fatal("preexisting version receipt fixture", prior, err)
					}
				}
				versions := []string{"alpha+/version=", "omega/version"}
				request := []string{versions[1], "retained-version", versions[0], versions[1]}
				if protected {
					request = append(request, target.ProtectedVersion)
				}
				local := nonUTCFixturePool(t, pool)
				boundary := uploadRollbackBoundary{name: name, table: "orphan_version_tombstones", operation: "INSERT", predicate: fmt.Sprintf("NEW.upload_id='%s'::uuid AND NEW.object_version='%s'", target.UploadID, versions[index%2]), deferred: index == 2}
				remove := installUploadRollbackFault(t, pool, boundary)
				if _, err := pool.Exec(ctx, "ALTER FUNCTION fixture_upload_rollback() SET timezone='UTC'"); err != nil {
					t.Fatal(err)
				}
				before := rollbackRows(t, pool)
				started := datasetRollbackClock(t, pool)
				targets, err := TombstoneOrphanVersions(ctx, local, target.UploadID, request)
				finished := datasetRollbackClock(t, pool)
				if len(targets) != 0 {
					t.Fatal("failed version sealing exposed uncommitted deletion targets")
				}
				pending := datasetRollbackPending(t, err, boundary)
				assertOrphanVersionRows(t, before, pending, target, versions, started, finished)
				if rollbackRows(t, pool) != before {
					t.Fatal("failed version sealing changed prior targets, exclusions or live work")
				}
				remove()
				started = datasetRollbackClock(t, pool)
				targets, err = TombstoneOrphanVersions(ctx, local, target.UploadID, request)
				finished = datasetRollbackClock(t, pool)
				if err != nil {
					t.Fatal("version sealing did not recover", err)
				}
				committed := rollbackRows(t, pool)
				want := assertOrphanVersionRows(t, before, decodeFencingRows(t, []byte(committed)), target, versions, started, finished)
				if !slices.Equal(targets, want) {
					t.Fatal("version targets changed exact owner, key, versions or UTC clocks")
				}
				slices.Reverse(request)
				if repeated, err := TombstoneOrphanVersions(ctx, local, target.UploadID, request); err != nil || len(repeated) != 0 || rollbackRows(t, pool) != committed {
					t.Fatal("version replay changed existing or protected targets", repeated, err)
				}
			})
		}
	}
}
