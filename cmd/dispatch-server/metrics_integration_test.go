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
	pool, err := openPool(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	seedServerReaperAttempt(t, pool)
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
	if !bytes.Contains(body, []byte(`dispatch_attempts{state="ASSIGNED"} 1`)) || !bytes.Contains(body, []byte(`dispatch_worker_slots{kind="reserved"} 1`)) || !bytes.Contains(body, []byte(`dispatch_queue_jobs{state="QUEUED"} 0`)) {
		t.Fatal("actual metrics listener omitted durable state", string(body))
	}
	for _, want := range []string{
		`dispatch_storage_cleanup_pending{kind="artifact_versions"} 0`,
		`dispatch_storage_cleanup_pending{kind="dataset_versions"} 0`,
		`dispatch_storage_cleanup_pending{kind="multipart_aborts"} 0`,
		`dispatch_storage_cleanup_pending{kind="artifact_orphan_versions"} 0`,
		`dispatch_storage_cleanup_pending{kind="dataset_orphan_versions"} 0`,
		`dispatch_cleanup_inventory_due{kind="multipart"} 0`,
		`dispatch_cleanup_inventory_due{kind="artifact_orphans"} 0`,
		`dispatch_cleanup_inventory_due{kind="dataset_orphans"} 0`,
		`dispatch_metadata_compactions_pending 0`,
		`dispatch_log_gap_records{stream="stdout"} 0`,
		`dispatch_log_gap_records{stream="stderr"} 0`,
		`dispatch_log_finished_attempts{status="complete"} 0`,
		`dispatch_log_finished_attempts{status="incomplete"} 0`,
		`dispatch_log_finished_attempts{status="unreported"} 0`,
	} {
		if !bytes.Contains(body, []byte(want)) {
			t.Fatal("actual listener omitted platform metric", want)
		}
	}
	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(context.Background(), "LOCK TABLE jobs IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	response, err = client.Get("http://" + address + "/metrics")
	if err != nil {
		t.Fatal("database failure did not produce a bounded response", err)
	}
	_ = response.Body.Close()
	if response.StatusCode != 500 {
		t.Fatal("blocked database was advertised as healthy", response.StatusCode)
	}
	if err := tx.Rollback(context.Background()); err != nil {
		t.Fatal(err)
	}
	response, err = client.Get("http://" + address + "/metrics")
	if err != nil {
		t.Fatal("listener did not recover after failed scrape", err)
	}
	_ = response.Body.Close()
	if response.StatusCode != 200 {
		t.Fatal("failed snapshot poisoned subsequent scrapes", response.StatusCode)
	}
	for _, table := range []string{"artifact_tombstones", "log_segments"} {
		tx, err = pool.Begin(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(context.Background())
		if _, err := tx.Exec(context.Background(), "LOCK TABLE "+table+" IN ACCESS EXCLUSIVE MODE"); err != nil {
			t.Fatal(err)
		}
		response, err = client.Get("http://" + address + "/metrics")
		if err != nil {
			t.Fatal("platform snapshot escaped scrape budget", table, err)
		}
		body, err = io.ReadAll(io.LimitReader(response.Body, 1<<20))
		_ = response.Body.Close()
		if err != nil || response.StatusCode != 500 || bytes.Contains(body, []byte("dispatch_storage_cleanup_pending{")) || bytes.Contains(body, []byte("dispatch_log_gap_records{")) || bytes.Contains(body, []byte("dispatch_queue_jobs{")) {
			t.Fatal("platform read failure published partial or stale state", table, response.StatusCode, err, string(body))
		}
		if err := tx.Rollback(context.Background()); err != nil {
			t.Fatal(err)
		}
		response, err = client.Get("http://" + address + "/metrics")
		if err != nil {
			t.Fatal("listener did not recover after blocked platform snapshot", table, err)
		}
		_ = response.Body.Close()
		if response.StatusCode != 200 {
			t.Fatal("platform read failure poisoned subsequent scrapes", table, response.StatusCode)
		}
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
