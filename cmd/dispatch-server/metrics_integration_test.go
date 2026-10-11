//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestServerMetricsListenerScrapesAndClosesWithServer(t *testing.T) {
	configureServerTestDatabase(t)
	logs, stop := startRetentionServer(t, "--metrics-listen", "127.0.0.1:0")
	defer stop()
	waitForRetention(t, func() bool { return strings.Contains(logs.String(), "metrics_listening") })
	decoder := json.NewDecoder(strings.NewReader(logs.String()))
	var address string
	for decoder.More() {
		var event struct{ Msg, Address string }
		if err := decoder.Decode(&event); err != nil {
			t.Fatal(err)
		}
		if event.Msg == "metrics_listening" {
			address = event.Address
		}
	}
	client := &http.Client{Timeout: 2 * time.Second}
	response, err := client.Get("http://" + address + "/metrics")
	if err != nil {
		t.Fatal("configured metrics listener unavailable", err)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	_ = response.Body.Close()
	if err != nil || response.StatusCode != 200 || !bytes.Contains(body, []byte("dispatch_server_start_time_seconds ")) || !bytes.Contains(body, []byte("go_goroutines ")) {
		t.Fatal("actual metrics scrape failed", response.StatusCode, err)
	}
	stop()
	if response, err := client.Get("http://" + address + "/metrics"); err == nil {
		_ = response.Body.Close()
		t.Fatal("metrics listener survived server shutdown")
	}
}

func TestServerMetricsBindFailureDoesNotAdvertiseHTTP(t *testing.T) {
	configureServerTestDatabase(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	var logs bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err = run(ctx, []string{"serve", "--dev-insecure", "--listen", "127.0.0.1:0", "--allow-registry", "index.docker.io", "--metrics-listen", listener.Addr().String()}, &logs)
	if err == nil || strings.Contains(logs.String(), "http_listening") || strings.Contains(logs.String(), "metrics_listening") {
		t.Fatal("partial startup was advertised after metrics bind failure", logs.String(), err)
	}
}
