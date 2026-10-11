//go:build integration

package main

import (
	"context"
	"dispatch.local/dispatch/internal/store"
	"fmt"
	"github.com/jackc/pgx/v5/pgxpool"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestServerDatasetOrphanRetentionRetriesRestartsAndCancels(t *testing.T) {
	configureServerTestDatabase(t)
	ctx := context.Background()
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	p, dataset := seedServerRetentionDataset(t, pool, nil, "orphan-input")
	protected := dataset.Object
	ageServerDatasetUploadFixture(t, pool)
	t.Setenv("DISPATCH_S3_ACCESS_KEY", "fixture-access")
	t.Setenv("DISPATCH_S3_SECRET_KEY", "fixture-secret")
	t.Setenv("DISPATCH_S3_SESSION_TOKEN", "")
	var mode, deletes atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("versioning") {
			_, _ = fmt.Fprint(w, `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`)
			return
		}
		if r.URL.Query().Has("versions") {
			if r.URL.Query().Get("prefix") != protected.Key {
				t.Error("inventory changed exact scope")
			}
			_, _ = fmt.Fprintf(w, `<ListVersionsResult><IsTruncated>false</IsTruncated><Version><Key>%s</Key><VersionId>%s</VersionId></Version><Version><Key>%s</Key><VersionId>orphan-version</VersionId></Version></ListVersionsResult>`, protected.Key, protected.Version, protected.Key)
			return
		}
		if r.URL.Path != "/dispatch-test/"+protected.Key || r.URL.Query().Get("versionId") != "orphan-version" {
			t.Error("cleanup targeted protected bytes or changed immutable identity")
			w.WriteHeader(400)
			return
		}
		if r.Method == http.MethodDelete {
			deletes.Add(1)
			switch mode.Load() {
			case 0:
				w.WriteHeader(503)
				_, _ = fmt.Fprint(w, "private-storage-diagnostic")
			case 1:
				<-r.Context().Done()
			case 2:
				w.WriteHeader(204)
			}
			return
		}
		w.WriteHeader(404)
	}))
	defer backend.Close()
	args := []string{"--object-endpoint", backend.URL, "--object-region", "us-east-1", "--object-bucket", "dispatch-test", "--object-dev-loopback", "--retention-batch", "1"}
	logs, stop := startRetentionServer(t, args...)
	defer stop()
	waitForRetention(t, func() bool {
		var sealed bool
		if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM dataset_orphan_upload_tombstones WHERE upload_id=$1)", dataset.UploadID).Scan(&sealed); err != nil {
			t.Fatal(err)
		}
		return sealed
	})
	// Observe another maintenance interval before aging the separate post-seal
	// grace; old declaration age alone must never authorize immediate deletion.
	time.Sleep(1200 * time.Millisecond)
	if deletes.Load() != 0 {
		t.Fatal("server bypassed dataset orphan grant grace")
	}
	ageServerDatasetOrphanSealFixture(t, pool)
	waitForRetention(t, func() bool { return strings.Contains(logs.String(), "dataset_orphan_cleanup_pending") })
	stop()
	var pending int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM dataset_orphan_version_tombstones WHERE deleted_at IS NULL").Scan(&pending); err != nil || pending != 1 {
		t.Fatal("failure lost durable pending version", pending, err)
	}
	for _, private := range []string{"private-storage-diagnostic", protected.Key, protected.Version, "orphan-version", "fixture-secret"} {
		if strings.Contains(logs.String(), private) {
			t.Fatal("orphan logs exposed private storage data")
		}
	}
	mode.Store(1)
	before := deletes.Load()
	_, stopBlocked := startRetentionServer(t, args...)
	defer stopBlocked()
	waitForRetention(t, func() bool { return deletes.Load() > before })
	stopBlocked()
	mode.Store(2)
	_, stopHealthy := startRetentionServer(t, args...)
	defer stopHealthy()
	waitForRetention(t, func() bool {
		var confirmed bool
		if err := pool.QueryRow(ctx, "SELECT deleted_at IS NOT NULL FROM dataset_orphan_version_tombstones WHERE object_version='orphan-version'").Scan(&confirmed); err != nil {
			t.Fatal(err)
		}
		return confirmed
	})
	if bindings, err := store.ResolveDatasetNames(ctx, pool, p.ProjectID, []string{dataset.Name}); err != nil || len(bindings) != 1 || bindings[0].Object.Version != protected.Version {
		t.Fatal("server orphan cleanup changed registered dataset", bindings, err)
	}
}

func ageServerDatasetUploadFixture(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	// Age disposable declarations while keeping production identity protection
	// active outside this fixture setup.
	if _, err := pool.Exec(context.Background(), `ALTER TABLE dataset_uploads DISABLE TRIGGER protect_dataset_upload;
 UPDATE dataset_uploads SET created_at=clock_timestamp()-interval '25 hours';
 ALTER TABLE dataset_uploads ENABLE TRIGGER protect_dataset_upload`); err != nil {
		t.Fatal(err)
	}
}

func ageServerDatasetOrphanSealFixture(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	// Preserve the seal/grace relationship while advancing only fixture clocks.
	if _, err := pool.Exec(context.Background(), `ALTER TABLE dataset_orphan_upload_tombstones DISABLE TRIGGER protect_dataset_orphan_tombstone;
 UPDATE dataset_orphan_upload_tombstones SET created_at=clock_timestamp()-interval '3 minutes',cleanup_after=clock_timestamp()-interval '1 minute';
 ALTER TABLE dataset_orphan_upload_tombstones ENABLE TRIGGER protect_dataset_orphan_tombstone`); err != nil {
		t.Fatal(err)
	}
}
