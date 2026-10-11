//go:build integration

package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestLifecycleMetricsPreserveStartupReapingAcrossDisabledMonitoringAndRestart(t *testing.T) {
	configureServerTestDatabase(t)
	ctx := context.Background()
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	attempt := seedServerReaperAttempt(t, pool)
	if _, err := pool.Exec(ctx, "UPDATE attempts SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", attempt); err != nil {
		t.Fatal(err)
	}
	stopUnmonitored := startReaperServer(t)
	stopUnmonitored()
	client := &http.Client{Timeout: 2 * time.Second}
	defer client.CloseIdleConnections()
	for range 2 {
		logs, stop := startRetentionServer(t, "--metrics-listen", "127.0.0.1:0")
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
		response, err := client.Get("http://" + address + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
		_ = response.Body.Close()
		if err != nil || response.StatusCode != 200 {
			t.Fatal(response.StatusCode, err, string(body))
		}
		for _, want := range []string{
			"dispatch_attempts_finished_total{reason=\"WORKER_LOST\"} 1\n",
			"dispatch_retries_scheduled_total{reason=\"WORKER_LOST\"} 1\n",
			"dispatch_expired_leases_total{reason=\"WORKER_LOST\"} 1\n",
			"dispatch_expired_leases_pending 0\n",
			"dispatch_lifecycle_counters_start_time_seconds ",
		} {
			if !strings.Contains(string(body), want) {
				t.Fatal("restart lost or duplicated startup transition", want, string(body))
			}
		}
		stop()
	}
}
