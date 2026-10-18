package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

type fixtureTransport func(*http.Request) (*http.Response, error)

func (f fixtureTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestRuntimeFaultGuardRejectsForeignAndUnboundedCreatesBeforeDaemon(t *testing.T) {
	root := t.TempDir()
	worker, attempt := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
	for name, value := range map[string]string{"worker-id": worker, "runtime-proxy-enabled": "reject-start\n"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	var forwarded atomic.Int32
	proxy := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: "fixture"})
	proxy.Transport = fixtureTransport(func(r *http.Request) (*http.Response, error) {
		forwarded.Add(1)
		return &http.Response{StatusCode: 503, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("")), Request: r}, nil
	})
	handler, err := configureRuntimeFaults(proxy, root)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, owner, id, container string }{
		{"foreign_worker", attempt, attempt, "dispatch-" + attempt},
		{"invalid_attempt", worker, "../escape", "dispatch-../escape"},
		{"foreign_name", worker, attempt, "another-container"},
		{"oversized_body", worker, attempt, "dispatch-" + attempt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, _ := json.Marshal(map[string]any{"Labels": map[string]string{"dev.dispatch.worker": tc.owner, "dev.dispatch.attempt": tc.id}})
			if tc.name == "oversized_body" {
				body = append(body, []byte(strings.Repeat(" ", 4<<20))...)
			}
			request := httptest.NewRequest(http.MethodPost, "/v1.45/containers/create?name="+url.QueryEscape(tc.container), strings.NewReader(string(body)))
			reply := httptest.NewRecorder()
			handler.ServeHTTP(reply, request)
			if reply.Code != http.StatusForbidden || forwarded.Load() != 0 {
				t.Fatal("unsafe create reached Docker", reply.Code, forwarded.Load())
			}
		})
	}
	if handler.state.CreateRequests != 0 {
		t.Fatal("rejected requests became owned mutation evidence")
	}
}

func TestRuntimeFaultGuardRefusesUnknownModeBeforeStateCreation(t *testing.T) {
	root := t.TempDir()
	for name, value := range map[string]string{"worker-id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "runtime-proxy-enabled": "unsupported"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := configureRuntimeFaults(&httputil.ReverseProxy{}, root); err == nil {
		t.Fatal("unsupported fault silently became transparent forwarding")
	}
	if _, err := os.Stat(filepath.Join(root, "runtime-proxy-state.json")); !os.IsNotExist(err) {
		t.Fatal("invalid configuration created readiness evidence", err)
	}
}
