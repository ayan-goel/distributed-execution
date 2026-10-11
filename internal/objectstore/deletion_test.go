package objectstore

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestDeleteVersionRequiresExactIdentityBeforeIO(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1) }))
	defer server.Close()
	store, err := New(config(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	for _, identity := range [][2]string{
		{"", "v"}, {"../escape", "v"}, {"outputs/result", ""},
		{"outputs/result", "null"}, {"outputs/result", "bad\nversion"},
		{"outputs/result", strings.Repeat("v", 1025)},
	} {
		if err := store.DeleteVersion(context.Background(), identity[0], identity[1]); !errors.Is(err, ErrInvalid) {
			t.Fatal("unsafe deletion identity accepted", err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := store.DeleteVersion(ctx, "outputs/result", "v"); !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled deletion reached storage", err)
	}
	if calls.Load() != 0 {
		t.Fatal("invalid or cancelled deletion performed I/O")
	}
}

func TestDeleteVersionConfirmsAbsenceAndRejectsUncertainOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		deleteStatus, headStatus  int
		deleteVersion, deleteCode string
		marker                    bool
		want                      error
	}{
		{name: "deleted", deleteStatus: 204, headStatus: 404},
		{name: "already-absent", deleteStatus: 404, deleteCode: "NoSuchVersion", headStatus: 404},
		{name: "still-present", deleteStatus: 204, headStatus: 200, want: ErrUnavailable},
		{name: "head-outage", deleteStatus: 204, headStatus: 503, want: ErrUnavailable},
		{name: "head-forbidden", deleteStatus: 204, headStatus: 403, want: ErrUnavailable},
		{name: "delete-outage", deleteStatus: 503, headStatus: 404, want: ErrUnavailable},
		{name: "missing-bucket", deleteStatus: 404, deleteCode: "NoSuchBucket", headStatus: 404, want: ErrUnavailable},
		{name: "substituted-version", deleteStatus: 204, deleteVersion: "other", headStatus: 404, want: ErrIntegrity},
		{name: "delete-marker", deleteStatus: 204, marker: true, headStatus: 404, want: ErrIntegrity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var deletes, heads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/dispatch-test/outputs/result" || r.URL.Query().Get("versionId") != "v+/opaque=" || r.Header.Get("X-Amz-Bypass-Governance-Retention") != "" {
					t.Error("deletion escaped its exact version or bypassed retention")
				}
				switch r.Method {
				case http.MethodDelete:
					deletes.Add(1)
					if tc.deleteVersion != "" {
						w.Header().Set("X-Amz-Version-Id", tc.deleteVersion)
					}
					if tc.marker {
						w.Header().Set("X-Amz-Delete-Marker", "true")
					}
					w.WriteHeader(tc.deleteStatus)
					if tc.deleteCode != "" {
						fmt.Fprintf(w, "<Error><Code>%s</Code></Error>", tc.deleteCode)
					}
				case http.MethodHead:
					heads.Add(1)
					w.WriteHeader(tc.headStatus)
				default:
					t.Error("unexpected cleanup method", r.Method)
				}
			}))
			defer server.Close()
			store, err := New(config(server.URL))
			if err != nil {
				t.Fatal(err)
			}
			err = store.DeleteVersion(context.Background(), "outputs/result", "v+/opaque=")
			if !errors.Is(err, tc.want) || deletes.Load() != 1 || tc.want == nil && heads.Load() != 1 {
				t.Fatal("incorrect deletion acknowledgement", err, deletes.Load(), heads.Load())
			}
		})
	}
}

func TestDeleteVersionHonorsCallerDeadline(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer server.Close()
	store, err := New(config(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := store.DeleteVersion(ctx, "outputs/result", "v"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("stalled deletion ignored caller deadline", err)
	}
}
