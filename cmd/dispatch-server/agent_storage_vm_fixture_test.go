//go:build integration

package main

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/client"
	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
)

type vmStorageFront struct {
	before atomic.Value
	gets   atomic.Int32
}

func newVMStorageFront(t *testing.T) *vmStorageFront {
	t.Helper()
	upstream, err := url.Parse(os.Getenv("DISPATCH_TEST_S3_ENDPOINT"))
	if err != nil || upstream.Scheme != "http" || upstream.Hostname() != "127.0.0.1" || upstream.Port() == "" || upstream.User != nil || upstream.Path != "" || upstream.RawQuery != "" {
		t.Fatal("requires an explicit isolated loopback storage origin")
	}
	front := &vmStorageFront{}
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy, transport.DisableCompression = nil, true
	transport.ResponseHeaderTimeout = 10 * time.Second
	proxy.Transport = transport
	t.Cleanup(transport.CloseIdleConnections)
	// Preserve Host and signed headers while forwarding real object bytes. Neither
	// proxy errors nor hook failures may log signed URLs or storage credentials.
	proxy.ErrorLog = log.New(io.Discard, "", 0)
	proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) { w.WriteHeader(http.StatusServiceUnavailable) }
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodGet && !request.URL.Query().Has("versioning") {
			front.gets.Add(1)
		}
		if hook := front.before.Load(); hook != nil {
			if err := hook.(func(*http.Request) error)(request); err != nil {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		}
		proxy.ServeHTTP(w, request)
	}))
	t.Cleanup(server.Close)
	t.Setenv("DISPATCH_TEST_S3_ENDPOINT", server.URL)
	return front
}

const vmDatasetContents = "frozen VM dataset\n"

func newVMDataFixture(t *testing.T) (*sweepDaemonFixture, *vmStorageFront, client.DatasetRegistration) {
	t.Helper()
	front := newVMStorageFront(t)
	f := newIndependentSweepDaemonFixture(t)
	f.vms = f.vms[:1]
	directory := filepath.Join(f.root, "input-source")
	if err := os.Mkdir(directory, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, "input.txt")
	if err := os.WriteFile(path, []byte(vmDatasetContents), 0600); err != nil {
		t.Fatal(err)
	}
	var dataset client.DatasetRegistration
	if err := json.Unmarshal(f.runCLI(t, "dataset", "upload", directory, "--name", "disk-input", "--json"), &dataset); err != nil {
		t.Fatal(err)
	}
	f.job.Spec.Command, f.job.Spec.Args = []string{"sh", "-c", "cat /inputs/data/input.txt > /outputs/result.txt"}, nil
	f.job.Spec.Inputs = []spec.Input{{Dataset: dataset.Name, MountPath: "/inputs/data"}}
	f.job.Spec.Outputs = []spec.Output{{Name: "result", Path: "/outputs/result.txt", Required: true, MaxBytes: 64}}
	f.job.Spec.Timeouts.StartupSeconds, f.job.Spec.Timeouts.ExecutionSeconds, f.job.Spec.Timeouts.FinalizationSeconds = 30, 30, 15
	return f, front, dataset
}

func submitVMFixtureJob(t *testing.T, f *sweepDaemonFixture) store.JobRecord {
	t.Helper()
	body, _, err := f.job.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(f.root, "staging-job.json")
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	var submitted store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "submit", path, "--json"), &submitted); err != nil {
		t.Fatal(err)
	}
	return submitted
}
