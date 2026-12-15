//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/api"
	"dispatch.local/dispatch/internal/cli"
	"dispatch.local/dispatch/internal/client"
	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
)

// TestWorkerDaemonRunsGPUJobOnReservedDevice drives CLI submission through the
// real Rust agent and Docker. The agent uses static development devices and
// environment-only isolation because CI hosts have no NVIDIA hardware; Docker
// DeviceRequests are covered by the worker's container-contract unit tests.
func TestWorkerDaemonRunsGPUJobOnReservedDevice(t *testing.T) {
	configureServerTestDatabase(t)
	objects := publicationStorage(t, "agent", &publicationEvidence{})
	pki := testWorkerPKI(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	docker := func(args ...string) string {
		t.Helper()
		output, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("Docker fixture failed: %v: %s", err, output)
		}
		return strings.TrimSpace(string(output))
	}
	architecture := docker("version", "--format", "{{.Server.Arch}}")
	socket := strings.TrimPrefix(docker("context", "inspect", "--format", "{{.Endpoints.docker.Host}}"), "unix://")
	image := "rust@sha256:38bc5a86d998772d4aec2348656ed21438d20fcdce2795b56ca434cf21430d89"
	if exec.CommandContext(ctx, "docker", "image", "inspect", image).Run() != nil {
		docker("pull", image)
	}
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := run(ctx, []string{"project", "gpu-quota", "--name", "research", "--gpus", "2"}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	resources := spec.Resources{CPUMillis: 500, MemoryMiB: 128, ScratchMiB: 64}
	labels := map[string]string{"os": "linux", "architecture": architecture}
	worker, err := store.ProvisionWorker(ctx, pool, store.WorkerProvision{
		Name: "gpu-worker", CertificateSHA256: sha256.Sum256(pki.client.Certificate[0]),
		Resources: resources, Slots: 1, Labels: labels, Projects: []string{"research"}, GPULimit: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		output, _ := exec.Command("docker", "ps", "-aq", "--filter", "label=dev.dispatch.worker="+worker.WorkerID).Output()
		for _, container := range strings.Fields(string(output)) {
			_ = exec.Command("docker", "rm", "-f", container).Run()
		}
	})
	devices := []map[string]any{
		{"uuid": "GPU-0f0f0f0f-1111-2222-3333-444444444444", "index": 0, "model": "NVIDIA L4", "memory_mib": 23034, "compute_capability": "8.9"},
		{"uuid": "GPU-a0a0a0a0-5555-6666-7777-888888888888", "index": 1, "model": "NVIDIA A100-SXM4-80GB", "memory_mib": 81920, "compute_capability": "8.0"},
	}
	token, _, err := store.IssueToken(ctx, pool, "research", store.RoleSubmit)
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(api.New(pool, fixtureImageResolver(image), objects))
	t.Cleanup(httpServer.Close)
	cliEnv := func(key string) string {
		return map[string]string{"DISPATCH_URL": httpServer.URL, "DISPATCH_TOKEN": token, "DISPATCH_DEV_INSECURE": "1"}[key]
	}
	cliRun := func(args ...string) []byte {
		t.Helper()
		var output, diagnostic bytes.Buffer
		if code := cli.Run(ctx, args, cliEnv, &output, &diagnostic); code != 0 {
			t.Fatalf("CLI failed with code %d: %s", code, diagnostic.String())
		}
		return output.Bytes()
	}
	submit := func(name string, gpu *spec.GPURequest) store.JobRecord {
		t.Helper()
		file, err := os.Open("../../schema/examples/job.yaml")
		if err != nil {
			t.Fatal(err)
		}
		job, err := spec.DecodeJob(file)
		_ = file.Close()
		if err != nil {
			t.Fatal(err)
		}
		job.Metadata.Name = name
		job.Spec.Image = image
		job.Spec.Inputs, job.Spec.Args = nil, nil
		// Record exactly what the container saw. ${VAR-unset} distinguishes an
		// absent variable from an empty one.
		job.Spec.Command = []string{"sh", "-c", `printf '%s|%s' "${CUDA_VISIBLE_DEVICES-unset}" "${NVIDIA_VISIBLE_DEVICES-unset}" > /outputs/result`}
		job.Spec.Outputs = []spec.Output{{Name: "result", Path: "/outputs/result", Required: true, MaxBytes: 512}}
		job.Spec.Retry.MaxAttempts = 1
		job.Spec.Resources = resources
		job.Spec.Resources.GPU = gpu
		job.Spec.Placement.Labels["architecture"] = architecture
		canonical, _, err := job.Canonical()
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "job.json")
		if err := os.WriteFile(path, canonical, 0600); err != nil {
			t.Fatal(err)
		}
		var record store.JobRecord
		if err := json.Unmarshal(cliRun("submit", path, "--idempotency-key", name, "--json"), &record); err != nil || record.State != "QUEUED" {
			t.Fatal("submission did not queue", err, record.State)
		}
		return record
	}
	// The A100 selector must skip device index 0 even though it is free.
	gpuJob := submit("gpu-job", &spec.GPURequest{Count: 1, Models: []string{"NVIDIA A100-SXM4-80GB"}, MinComputeCapability: "8.0"})
	cpuJob := submit("cpu-job", nil)

	certificate, err := tls.LoadX509KeyPair(pki.serverCert, pki.serverKey)
	if err != nil {
		t.Fatal(err)
	}
	server, err := workerapi.NewServer(pool, certificate, pki.roots, workerapi.NewService(pool, store.AcquisitionPolicy{AllowSoftScratch: true}, objects))
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); <-served })
	root := t.TempDir()
	for _, name := range []string{"state", "work"} {
		if err := os.Mkdir(filepath.Join(root, name), 0700); err != nil {
			t.Fatal(err)
		}
	}
	config, err := json.Marshal(map[string]any{
		"worker_id": worker.WorkerID, "server_url": "https://" + listener.Addr().String(),
		"ca_cert": pki.ca, "client_cert": pki.clientCert, "client_key": pki.clientKey,
		"journal_dir": filepath.Join(root, "state"), "workspace_root": filepath.Join(root, "work"),
		"docker_socket": socket, "cpu_millis": 500, "memory_mib": 128, "scratch_mib": 64,
		"execution_slots": 1, "labels": labels,
		"gpus": map[string]any{"discovery": "static", "isolation": "development-env", "devices": devices},
	})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "worker.json")
	if err := os.WriteFile(path, config, 0600); err != nil {
		t.Fatal(err)
	}
	binary, err := filepath.Abs("../../.local/cargo-target/debug/dispatch-worker")
	if err != nil {
		t.Fatal(err)
	}
	// INVARIANT: the strict production profile refuses environment-only isolation.
	if output, err := exec.CommandContext(ctx, binary, "run", "--config", path).CombinedOutput(); err == nil || !strings.Contains(string(output), "invalid worker configuration") {
		t.Fatalf("strict agent accepted development GPU isolation: %v: %s", err, output)
	}
	command := exec.CommandContext(ctx, binary, "run", "--config", path, "--dev-soft-scratch")
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var diagnostic bytes.Buffer
	command.Stderr = &diagnostic
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = command.Process.Kill(); _ = command.Wait() })
	decoder := json.NewDecoder(stdout)
	terminal := 0
	for terminal < 2 {
		var event struct {
			Event string   `json:"event"`
			GPUs  []string `json:"gpus"`
		}
		if err := decoder.Decode(&event); err != nil {
			t.Fatal("worker stopped before both jobs finished", err, diagnostic.String())
		}
		if event.Event == "gpus_discovered" && len(event.GPUs) != 2 {
			t.Fatal("agent did not register both static devices", event.GPUs)
		}
		if event.Event == "attempt_terminal" {
			terminal++
		}
	}
	read := func(job store.JobRecord) string {
		t.Helper()
		var completed store.JobRecord
		if err := json.Unmarshal(cliRun("jobs", "get", job.ID, "--json"), &completed); err != nil || completed.State != "SUCCEEDED" {
			t.Fatal("job did not succeed", job.ID, err, completed.State, diagnostic.String())
		}
		download := filepath.Join(t.TempDir(), "result")
		cliRun("artifacts", "download", job.ID, "result", "--output", download, "--json")
		body, err := os.ReadFile(download)
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}
	var reserved string
	if err := pool.QueryRow(ctx, `SELECT rg.gpu_uuid FROM reservation_gpus rg JOIN attempts a ON a.id=rg.attempt_id WHERE a.job_id=$1`, gpuJob.ID).Scan(&reserved); err != nil {
		t.Fatal("GPU job has no device reservation", err)
	}
	if reserved != devices[1]["uuid"] {
		t.Fatal("selector ignored: reserved", reserved)
	}
	if got, want := read(gpuJob), reserved+"|"+reserved; got != want {
		t.Fatalf("GPU container saw %q, want %q", got, want)
	}
	// CPU work on a GPU host sees no CUDA devices and an explicit void runtime hint.
	if got := read(cpuJob); got != "unset|void" {
		t.Fatalf("CPU container saw device visibility %q", got)
	}
	// The listing reports both devices and none still reserved once the work ends.
	var page client.WorkerPage
	if err := json.Unmarshal(cliRun("workers", "list", "--json"), &page); err != nil || len(page.Workers) != 1 {
		t.Fatal("worker listing unavailable", err)
	}
	listed := page.Workers[0]
	if listed.Capacity.GPUs != 2 || listed.Reserved.GPUs != 0 || listed.Available.GPUs != 2 || len(listed.GPUDevices) != 2 {
		t.Fatal("listing did not report released GPU capacity", listed.Capacity, listed.Reserved, listed.GPUDevices)
	}
}
