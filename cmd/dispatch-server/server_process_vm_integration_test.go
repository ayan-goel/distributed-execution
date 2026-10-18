//go:build integration

package main

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/client"
	"dispatch.local/dispatch/internal/store"
)

func TestIndependentLinuxServerProcessPreservesQueuedWork(t *testing.T) {
	f := newIndependentSweepDaemonFixture(t)
	f.job.Spec.Command, f.job.Spec.Args, f.job.Spec.Inputs, f.job.Spec.Outputs = []string{"true"}, nil, nil, nil
	submitted := submitVMFixtureJob(t, f)
	p := newVMServerProcess(t, f, testWorkerPKI(t))
	address := "http://" + p.http
	useServerProcessHTTP(f, p)
	client := &http.Client{Timeout: time.Second}
	defer client.CloseIdleConnections()
	read := func() {
		t.Helper()
		response, err := client.Get(address + "/healthz")
		if err != nil {
			t.Fatal("actual server health request failed", err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatal("actual server not healthy", response.StatusCode)
		}
		var job store.JobRecord
		if err := json.Unmarshal(f.runCLI(t, "jobs", "get", submitted.ID, "--json"), &job); err != nil || job.ID != submitted.ID || job.State != "QUEUED" || job.SpecHash != submitted.SpecHash || job.AcceptedAttemptID != nil {
			t.Fatal("server process changed durable queued identity", err, job.State)
		}
		var count int
		if err := f.pool.QueryRow(f.ctx, "SELECT count(*) FROM attempts WHERE job_id=$1", job.ID).Scan(&count); err != nil || count != 0 {
			t.Fatal("unassigned job acquired invented execution history", count, err)
		}
	}
	read()
	p.restart(t)
	read()
	t.Log("actual race-enabled server process survived SIGKILL/restart with the same HTTP/mTLS endpoints and queued job identity; no attempts fabricated")
}

func TestIndependentLinuxWorkerExecutesThroughServerProcess(t *testing.T) {
	testIndependentLinuxWorkerExecutesThroughServerProcess(t, false)
}

func TestIndependentLinuxWorkerExecutesThroughServerProcessBridge(t *testing.T) {
	testIndependentLinuxWorkerExecutesThroughServerProcess(t, true)
}

func testIndependentLinuxWorkerExecutesThroughServerProcess(t *testing.T, bridge bool) {
	t.Helper()
	f, _, _ := newVMDataFixture(t)
	submitted := submitVMFixtureJob(t, f)
	pki := testWorkerPKI(t)
	p := newVMServerProcess(t, f, pki)
	useServerProcessHTTP(f, p)
	endpoint := ""
	if bridge {
		endpoint = newServerProcessBridge(t, p, pki, nil)
	}
	daemon := startVMForServerProcess(t, f, p, pki, endpoint)
	var completed store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "wait", submitted.ID, "--timeout", "45s", "--poll-interval", "100ms", "--json"), &completed); err != nil || completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil {
		t.Fatal("actual child server did not execute the strict VM's registered input", completed.State, err, daemon.logs())
	}
	destination := filepath.Join(f.root, "process-result.txt")
	var receipt client.DownloadReceipt
	if err := json.Unmarshal(f.runCLI(t, "artifacts", "download", completed.ID, "result", "--output", destination, "--json"), &receipt); err != nil {
		t.Fatal(err)
	}
	if body, err := os.ReadFile(destination); err != nil || string(body) != vmDatasetContents || receipt.AttemptID != *completed.AcceptedAttemptID || receipt.Version == "" || receipt.Version == "null" {
		t.Fatal("actual server process changed exact registered/accepted bytes", err)
	}
	var valid bool
	if err := f.pool.QueryRow(f.ctx, `SELECT a.worker_id=$2 AND a.state='SUCCEEDED' AND r.state='released' AND w.capabilities ? 'scratch.quota' AND NOT w.capabilities ? 'scratch.soft'
		AND (SELECT count(*) FROM attempts WHERE job_id=a.job_id)=1 AND (SELECT count(*) FROM attempt_completions WHERE attempt_id=a.id)=1
		FROM attempts a JOIN reservations r ON r.attempt_id=a.id JOIN workers w ON w.id=a.worker_id WHERE a.id=$1`, *completed.AcceptedAttemptID, daemon.workerID).Scan(&valid); err != nil || !valid {
		t.Fatal("actual server bypassed strict identity or duplicated execution", valid, err)
	}
	for f.vms[0].command(f.ctx, "cleanup-status "+daemon.vmRoot+" "+*completed.AcceptedAttemptID).Run() != nil {
		time.Sleep(100 * time.Millisecond)
		if f.ctx.Err() != nil {
			t.Fatal("actual server job retained physical execution state")
		}
	}
	t.Log("actual race-enabled server executable handled mTLS registration, assignment, input staging, execution and accepted exact-version output on a strict Linux VM")
}
