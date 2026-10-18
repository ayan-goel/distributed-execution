//go:build integration

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"dispatch.local/dispatch/internal/client"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
)

func TestIndependentLinuxWorkerStagesThroughRealStorageProxy(t *testing.T) {
	f, front, _ := newVMDataFixture(t)
	submitted := submitVMFixtureJob(t, f)
	f.startWorkers(t, workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects))
	var completed store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "wait", submitted.ID, "--timeout", "60s", "--poll-interval", "100ms", "--json"), &completed); err != nil || completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil {
		t.Fatal("strict VM staging through real storage proxy failed", completed.State, err)
	}
	destination := filepath.Join(f.root, "result.txt")
	var receipt client.DownloadReceipt
	if err := json.Unmarshal(f.runCLI(t, "artifacts", "download", completed.ID, "result", "--output", destination, "--json"), &receipt); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(destination)
	if err != nil || string(data) != vmDatasetContents || receipt.AttemptID != *completed.AcceptedAttemptID || receipt.Version == "" || receipt.Version == "null" || front.gets.Load() < 2 {
		t.Fatal("storage proxy changed exact registered or accepted bytes", err)
	}
	t.Log("strict VM registered-input download and verified accepted-output retrieval pass through the real versioned storage proxy with unchanged signed origins")
}
