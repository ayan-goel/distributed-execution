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

func TestServerArtifactRetentionRetriesRestartsAndCancels(t *testing.T) {
	configureServerTestDatabase(t)
	pool, err := openPool(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	id, object := seedServerRetentionArtifact(t, pool, nil)
	t.Setenv("DISPATCH_S3_ACCESS_KEY", "fixture-access")
	t.Setenv("DISPATCH_S3_SECRET_KEY", "fixture-secret")
	t.Setenv("DISPATCH_S3_SESSION_TOKEN", "")
	var mode, deletes atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("versioning") {
			_, _ = fmt.Fprint(w, `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`)
			return
		}
		if r.URL.Query().Has("versions") && r.URL.Query().Get("prefix") == object.Key {
			_, _ = fmt.Fprintf(w, `<ListVersionsResult><IsTruncated>false</IsTruncated><Version><Key>%s</Key><VersionId>%s</VersionId></Version></ListVersionsResult>`, object.Key, object.Version)
			return
		}
		if r.URL.Path != "/dispatch-test/"+object.Key || r.URL.Query().Get("versionId") != object.Version {
			t.Error("cleanup changed exact storage identity")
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
		var count int
		if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM artifact_tombstones WHERE artifact_id=$1", id).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count == 1
	})
	if deletes.Load() != 0 {
		t.Fatal("server bypassed download grace")
	}
	ageServerRetentionFixture(t, pool)
	waitForRetention(t, func() bool { return strings.Contains(logs.String(), "artifact_cleanup_pending") })
	stop()
	if strings.Contains(logs.String(), "private-storage-diagnostic") || strings.Contains(logs.String(), object.Key) || strings.Contains(logs.String(), "fixture-secret") {
		t.Fatal("retention logs exposed storage diagnostics or capabilities")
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
		var deleted bool
		if err := pool.QueryRow(context.Background(), "SELECT deleted_at IS NOT NULL FROM artifact_tombstones WHERE artifact_id=$1", id).Scan(&deleted); err != nil {
			t.Fatal(err)
		}
		return deleted
	})
}
