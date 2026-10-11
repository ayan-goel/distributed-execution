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

func TestServerMultipartRetentionRetriesRestartsAndCancels(t *testing.T) {
	configureServerTestDatabase(t)
	pool, err := openPool(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	upload, backendUpload := seedServerMultipartRetention(t, pool, nil)
	t.Setenv("DISPATCH_S3_ACCESS_KEY", "fixture-access")
	t.Setenv("DISPATCH_S3_SECRET_KEY", "fixture-secret")
	t.Setenv("DISPATCH_S3_SESSION_TOKEN", "")
	var mode, deletes atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("versioning") {
			_, _ = fmt.Fprint(w, `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`)
			return
		}
		if r.URL.Query().Has("versions") && r.URL.Query().Get("prefix") == upload.ObjectKey {
			_, _ = fmt.Fprint(w, `<ListVersionsResult><IsTruncated>false</IsTruncated></ListVersionsResult>`)
			return
		}
		if r.URL.Query().Has("uploads") {
			if r.URL.Query().Get("prefix") != upload.ObjectKey {
				t.Error("inventory changed exact scope")
			}
			_, _ = fmt.Fprint(w, `<ListMultipartUploadsResult><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>`)
			return
		}
		if r.URL.Path != "/dispatch-test/"+upload.ObjectKey || r.URL.Query().Get("uploadId") != backendUpload.UploadID {
			t.Error("abort changed immutable storage identity")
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
		_, _ = fmt.Fprint(w, `<Error><Code>NoSuchUpload</Code></Error>`)
	}))
	defer backend.Close()
	args := []string{"--object-endpoint", backend.URL, "--object-region", "us-east-1", "--object-bucket", "dispatch-test", "--object-dev-loopback", "--retention-batch", "1"}
	logs, stop := startRetentionServer(t, args...)
	defer stop()
	waitForRetention(t, func() bool { return strings.Contains(logs.String(), "multipart_cleanup_pending") })
	stop()
	var pending int
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM multipart_cleanup_aborts WHERE confirmed_at IS NULL").Scan(&pending); err != nil || pending != 1 {
		t.Fatal("failure lost durable pending upload", pending, err)
	}
	for _, private := range []string{"private-storage-diagnostic", upload.ObjectKey, backendUpload.UploadID, "fixture-secret"} {
		if strings.Contains(logs.String(), private) {
			t.Fatal("multipart logs exposed private storage data")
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
		if err := pool.QueryRow(context.Background(), "SELECT confirmed_at IS NOT NULL FROM multipart_cleanup_aborts WHERE upload_id=$1", upload.UploadID).Scan(&confirmed); err != nil {
			t.Fatal(err)
		}
		return confirmed
	})
}
