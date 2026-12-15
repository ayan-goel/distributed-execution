//go:build integration && bench

package main

// Control-plane benchmark for spec §22. Run with `make bench`; it is excluded
// from the integration suite because its offered load is deliberately sustained.
//
// It measures the control plane only, with an image resolver that returns the
// pinned digest and no container runtime, as §22 requires ("benchmark
// control-plane admission with a fake runtime separately"). Results are written
// as JSON to DISPATCH_BENCH_OUT for docs/verification/benchmarks.md.

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/api"
	"dispatch.local/dispatch/internal/client"
	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"github.com/google/uuid"
)

type latencySummary struct {
	Samples int     `json:"samples"`
	P50ms   float64 `json:"p50Ms"`
	P95ms   float64 `json:"p95Ms"`
	P99ms   float64 `json:"p99Ms"`
	MaxMs   float64 `json:"maxMs"`
}

// summarize uses nearest-rank percentiles over every sample. Medians and tails
// are reported together so one slow outlier cannot hide behind an average.
func summarize(samples []time.Duration) latencySummary {
	slices.Sort(samples)
	rank := func(p float64) float64 {
		index := int(float64(len(samples))*p+0.999999) - 1
		return float64(samples[max(0, min(index, len(samples)-1))].Microseconds()) / 1000
	}
	return latencySummary{Samples: len(samples), P50ms: rank(0.50), P95ms: rank(0.95), P99ms: rank(0.99), MaxMs: rank(1)}
}

func TestControlPlaneBenchmark(t *testing.T) {
	configureServerTestDatabase(t)
	ctx := context.Background()
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	// Raise quotas so the benchmark measures admission and placement, not
	// deliberate PROJECT_QUOTA blocking.
	if _, err := pool.Exec(ctx, "UPDATE projects SET cpu_quota=1024000,memory_quota_mib=16777216,concurrency_quota=1000"); err != nil {
		t.Fatal(err)
	}
	if err := store.SetProjectGPUQuota(ctx, pool, "research", 4096); err != nil {
		t.Fatal(err)
	}
	image := "registry.example.org/bench@sha256:" + fmt.Sprintf("%064x", 1)
	httpServer := httptest.NewServer(api.New(pool, fixtureImageResolver(image), nil))
	defer httpServer.Close()
	token, _, err := store.IssueToken(ctx, pool, "research", store.RoleSubmit)
	if err != nil {
		t.Fatal(err)
	}
	c, err := client.New(httpServer.URL, token, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	document := func(gpus int64) []byte {
		file, err := os.Open("../../schema/examples/job.yaml")
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		job, err := spec.DecodeJob(file)
		if err != nil {
			t.Fatal(err)
		}
		job.Spec.Image, job.Spec.Inputs = image, nil
		job.Spec.Resources = spec.Resources{CPUMillis: 100, MemoryMiB: 64, ScratchMiB: 64}
		job.Spec.Placement.Labels = map[string]string{"architecture": "amd64"}
		if gpus > 0 {
			job.Spec.Resources.GPU = &spec.GPURequest{Count: gpus}
		}
		body, _, err := job.Canonical()
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	cpuJob, gpuJob := document(0), document(1)

	// §22 row 1: submission at a fixed offered rate. Each request is issued on
	// its own schedule tick so a slow reply cannot reduce the offered load.
	const rate, duration = 20, 30 * time.Second
	var mu sync.Mutex
	var submit []time.Duration
	var failures int
	var issued atomic.Int64
	var wg sync.WaitGroup
	ticker := time.NewTicker(time.Second / rate)
	deadline := time.Now().Add(duration)
	for now := range ticker.C {
		if now.After(deadline) {
			break
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			// One in ten submissions requests a GPU, exercising both admission paths.
			body := cpuJob
			if issued.Add(1)%10 == 0 {
				body = gpuJob
			}
			started := time.Now()
			_, err := c.Submit(ctx, body, uuid.NewString())
			elapsed := time.Since(started)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failures++
				return
			}
			submit = append(submit, elapsed)
		}()
	}
	ticker.Stop()
	wg.Wait()
	if failures > 0 {
		t.Fatal("submissions failed under offered load", failures)
	}
	// Top up to 1,000 queued jobs (§22 control-plane scale) before placement.
	var queued int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM jobs WHERE state='QUEUED'").Scan(&queued); err != nil {
		t.Fatal(err)
	}
	for i := queued; i < 1000; i++ {
		body := cpuJob
		if i%10 == 0 {
			body = gpuJob
		}
		if _, err := c.Submit(ctx, body, uuid.NewString()); err != nil {
			t.Fatal(err)
		}
	}

	// §22 rows 2 and 4: twenty ready workers poll concurrently against the
	// 1,000-job queue. Every fourth host has four devices so GPU jobs place too.
	const workers = 20
	type poller struct {
		identity store.WorkerIdentity
		session  string
	}
	pollers := make([]poller, workers)
	for i := range pollers {
		resources := spec.Resources{CPUMillis: 64000, MemoryMiB: 262144, ScratchMiB: 1048576}
		labels := map[string]string{"os": "linux", "architecture": "amd64"}
		gpuLimit := 0
		var devices []store.GPUDevice
		capabilities := []string{"docker.v1", "cpu.hard", "memory.hard", "pids.hard", "scratch.quota"}
		if i%4 == 0 {
			gpuLimit = 4
			capabilities = append(capabilities, "gpu.nvidia")
			for d := range 4 {
				devices = append(devices, store.GPUDevice{UUID: "GPU-" + uuid.NewString(), Index: d, Model: "NVIDIA L4", MemoryMiB: 23034, ComputeCapability: 89})
			}
		}
		id, err := store.ProvisionWorker(ctx, pool, store.WorkerProvision{Name: fmt.Sprintf("bench-%02d", i), CertificateSHA256: sha256.Sum256([]byte(fmt.Sprint("bench", i))),
			Resources: resources, Slots: 64, Labels: labels, Projects: []string{"research"}, GPULimit: gpuLimit})
		if err != nil {
			t.Fatal(err)
		}
		registration := store.Registration{RequestID: uuid.NewString(), SessionID: uuid.NewString(), ProtocolVersion: 1, Resources: resources, Slots: 64, Labels: labels, Capabilities: capabilities, GPUs: devices}
		if _, err := store.RegisterSession(ctx, pool, id, registration); err != nil {
			t.Fatal(err)
		}
		pollers[i] = poller{id, registration.SessionID}
	}
	heartbeat := func() {
		for i, p := range pollers {
			if _, err := store.RecordHeartbeat(ctx, pool, p.identity, store.HeartbeatReport{RequestID: uuid.NewString(), SessionID: p.session, Sequence: time.Now().UnixNano() + int64(i), RuntimeHealthy: true, ReconciliationComplete: true}); err != nil {
				t.Fatal(err)
			}
		}
	}
	heartbeat()
	var assign, gpuAssign []time.Duration
	var assigned, gpuAssigned int
	policy := store.AcquisitionPolicy{}
	started := time.Now()
	for round := 0; round < 40; round++ {
		if round%10 == 9 {
			heartbeat() // Stay inside the 15-second suspect window.
		}
		wg = sync.WaitGroup{}
		for _, p := range pollers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				begin := time.Now()
				result, err := store.AcquireWork(ctx, pool, p.identity, store.AcquisitionRequest{SessionID: p.session, RequestID: uuid.NewString()}, policy)
				elapsed := time.Since(begin)
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					failures++
					return
				}
				if result.Assignment == nil {
					return
				}
				assign = append(assign, elapsed)
				assigned++
				if len(result.Assignment.GPUDeviceUUIDs) > 0 {
					gpuAssign = append(gpuAssign, elapsed)
					gpuAssigned++
				}
			}()
		}
		wg.Wait()
	}
	placement := time.Since(started)
	if failures > 0 {
		t.Fatal("acquisition errors under concurrent polling", failures)
	}
	// Correctness under load: no device or attempt is double-booked.
	var doubleBooked int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM (SELECT worker_id,gpu_uuid FROM reservation_gpus GROUP BY 1,2 HAVING count(*)>1) d`).Scan(&doubleBooked); err != nil || doubleBooked != 0 {
		t.Fatal("device double-booked under load", doubleBooked, err)
	}
	host, _ := os.Hostname()
	results := map[string]any{
		"measuredAt": time.Now().UTC().Format(time.RFC3339),
		"host":       map[string]any{"name": host, "goos": runtime.GOOS, "goarch": runtime.GOARCH, "cpus": runtime.NumCPU(), "go": runtime.Version()},
		"submission": map[string]any{"offeredPerSecond": rate, "seconds": duration.Seconds(), "latency": summarize(submit)},
		"assignment": map[string]any{"workers": workers, "queuedJobs": 1000, "assigned": assigned, "gpuAssigned": gpuAssigned,
			"assignmentsPerSecond": float64(assigned) / placement.Seconds(), "latency": summarize(assign), "gpuLatency": summarize(gpuAssign)},
	}
	encoded, _ := json.MarshalIndent(results, "", "  ")
	t.Log(string(encoded))
	if out := os.Getenv("DISPATCH_BENCH_OUT"); out != "" {
		if err := os.WriteFile(out, append(encoded, '\n'), 0600); err != nil {
			t.Fatal(err)
		}
	}
}
