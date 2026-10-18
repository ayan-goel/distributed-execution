//go:build integration

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
)

func TestIndependentLinuxWorkerExecutesThroughRuntimeProxy(t *testing.T) {
	f := newIndependentSweepDaemonFixture(t)
	f.vms, f.vmRuntimeProxy = f.vms[:1], true
	f.job.Spec.Command = []string{"sh", "-c", `printf 'runtime stdout\n'; printf 'runtime stderr\n' >&2; printf 'proxied\n' > /outputs/result.txt; sleep 3`}
	f.job.Spec.Outputs = []spec.Output{{Name: "result", Path: "/outputs/result.txt", Required: true, MaxBytes: 64}}
	f.job.Spec.Timeouts.StartupSeconds, f.job.Spec.Timeouts.ExecutionSeconds, f.job.Spec.Timeouts.FinalizationSeconds = 30, 30, 30
	submitted := submitVMFixtureJob(t, f)
	daemon := f.startWorkers(t, workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects))[0]
	var completed store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "wait", submitted.ID, "--timeout", "45s", "--poll-interval", "100ms", "--json"), &completed); err != nil || completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil {
		t.Fatal("actual worker could not execute through its private runtime proxy", err, completed.State, daemon.logs())
	}
	logs := string(f.runCLI(t, "logs", completed.ID))
	if !strings.Contains(logs, "runtime stdout") || !strings.Contains(logs, "runtime stderr") || strings.Contains(logs, "[logs incomplete") {
		t.Fatal("runtime proxy broke upgraded Docker attachment or complete log delivery")
	}
	destination := filepath.Join(f.root, "proxied-result.txt")
	f.runCLI(t, "artifacts", "download", completed.ID, "result", "--output", destination, "--json")
	if body, err := os.ReadFile(destination); err != nil || string(body) != "proxied\n" {
		t.Fatal("runtime proxy changed exact workload output", err)
	}
	if output, err := f.vms[0].command(f.ctx, "cleanup-status "+daemon.vmRoot+" "+*completed.AcceptedAttemptID).CombinedOutput(); err != nil {
		t.Fatal("proxied worker retained physical state", err, string(output))
	}
}
