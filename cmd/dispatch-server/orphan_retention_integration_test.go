//go:build integration

package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestServerOrphanRetentionRetriesRestartsAndCancels(t *testing.T) {
	configureServerTestDatabase(t)
	ctx := context.Background()
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	id, protected := seedServerRetentionArtifact(t, pool, nil)
	// Expire orphan retention while preserving the verified artifact's longer
	// failed-attempt policy; the independent artifact loop must not delete it.
	if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '25 hours'"); err != nil {
		t.Fatal(err)
	}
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
	waitForRetention(t, func() bool { return strings.Contains(logs.String(), "orphan_cleanup_pending") })
	stop()
	var pending int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM orphan_version_tombstones WHERE deleted_at IS NULL").Scan(&pending); err != nil || pending != 1 {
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
		if err := pool.QueryRow(ctx, "SELECT deleted_at IS NOT NULL FROM orphan_version_tombstones WHERE object_version='orphan-version'").Scan(&confirmed); err != nil {
			t.Fatal(err)
		}
		return confirmed
	})
	var expired bool
	if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM artifact_tombstones WHERE artifact_id=$1)", id).Scan(&expired); err != nil || expired {
		t.Fatal("orphan cleanup expired verified artifact", expired, err)
	}
}
