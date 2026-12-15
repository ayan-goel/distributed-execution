//go:build integration

package store

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func fakeGPUs(models ...string) []GPUDevice {
	devices := make([]GPUDevice, len(models))
	for i, model := range models {
		devices[i] = GPUDevice{UUID: "GPU-" + uuid.NewString(), Index: i, Model: model, MemoryMiB: 24576, ComputeCapability: 89}
	}
	return devices
}

// readyGPUWorker provisions a host authorized for len(devices) GPUs, registers
// it with that inventory and makes it READY. The project gets quota GPUs.
func readyGPUWorker(t *testing.T, quota int, devices []GPUDevice) (*pgxpool.Pool, WorkerIdentity, Registration) {
	t.Helper()
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO projects(name,cpu_quota,memory_quota_mib,concurrency_quota) VALUES('research',100000,100000,100)"); err != nil {
		t.Fatal(err)
	}
	if quota > 0 {
		if err := SetProjectGPUQuota(ctx, pool, "research", quota); err != nil {
			t.Fatal(err)
		}
	}
	p := workerProvision()
	p.Resources = spec.Resources{CPUMillis: 64000, MemoryMiB: 65536, ScratchMiB: 65536}
	p.Slots = 16
	p.GPULimit = len(devices)
	id, err := ProvisionWorker(ctx, pool, p)
	if err != nil {
		t.Fatal(err)
	}
	r := Registration{RequestID: uuid.NewString(), SessionID: uuid.NewString(), ProtocolVersion: 1, Resources: p.Resources, Slots: p.Slots, Labels: p.Labels,
		Capabilities: []string{"docker.v1", "cpu.hard", "memory.hard", "pids.hard", "scratch.quota", "gpu.nvidia"}, GPUs: devices}
	if _, err := RegisterSession(ctx, pool, id, r); err != nil {
		t.Fatal(err)
	}
	if _, err := RecordHeartbeat(ctx, pool, id, HeartbeatReport{RequestID: uuid.NewString(), SessionID: r.SessionID, Sequence: 1, RuntimeHealthy: true, ReconciliationComplete: true}); err != nil {
		t.Fatal(err)
	}
	return pool, id, r
}

func queueGPUJob(t *testing.T, pool *pgxpool.Pool, request spec.GPURequest) JobRecord {
	t.Helper()
	return queueAcquisitionJob(t, pool, func(j *spec.Job) {
		j.Spec.Resources = spec.Resources{CPUMillis: 100, MemoryMiB: 64, ScratchMiB: 64, GPU: &request}
	})
}

func acquire(t *testing.T, pool *pgxpool.Pool, id WorkerIdentity, session string) AcquisitionResult {
	t.Helper()
	result, err := AcquireWork(context.Background(), pool, id, AcquisitionRequest{SessionID: session, RequestID: uuid.NewString()}, AcquisitionPolicy{})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func TestGPURegistrationRequiresAuthorizationAndConsistentCapability(t *testing.T) {
	ctx := context.Background()
	pool, id, r := sessionFixture(t)
	r.Capabilities = append(r.Capabilities, "gpu.nvidia")
	r.GPUs = fakeGPUs("NVIDIA L4")
	// The fixture host has no GPU ceiling, so any reported device is rejected.
	if _, err := RegisterSession(ctx, pool, id, r); !errors.Is(err, ErrInvalid) {
		t.Fatal("unauthorized GPU inventory accepted", err)
	}
	for name, change := range map[string]func(*Registration){
		"capability without devices": func(r *Registration) { r.GPUs = nil },
		"devices without capability": func(r *Registration) { r.Capabilities = r.Capabilities[:len(r.Capabilities)-1] },
		"duplicate uuid":             func(r *Registration) { r.GPUs = append(r.GPUs, r.GPUs[0]); r.GPUs[1].Index = 1 },
		"duplicate index":            func(r *Registration) { r.GPUs = append(r.GPUs, fakeGPUs("NVIDIA L4")...) },
		"malformed uuid":             func(r *Registration) { r.GPUs[0].UUID = "0" },
		"control model":              func(r *Registration) { r.GPUs[0].Model = "bad\nmodel" },
		"zero memory":                func(r *Registration) { r.GPUs[0].MemoryMiB = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			changed := r
			changed.RequestID, changed.SessionID = uuid.NewString(), uuid.NewString()
			changed.Capabilities = slices.Clone(r.Capabilities)
			changed.GPUs = slices.Clone(r.GPUs)
			change(&changed)
			if _, err := changed.hash(); !errors.Is(err, ErrInvalid) {
				t.Fatal("invalid GPU registration hashed", err)
			}
		})
	}
	if _, err := pool.Exec(ctx, "INSERT INTO worker_gpu_limits(worker_id,gpu_limit) VALUES($1,1)", id.WorkerID); err != nil {
		t.Fatal(err)
	}
	if _, err := RegisterSession(ctx, pool, id, r); err != nil {
		t.Fatal("authorized GPU registration failed", err)
	}
	var present int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM worker_gpus WHERE worker_id=$1 AND present", id.WorkerID).Scan(&present); err != nil || present != 1 {
		t.Fatal("inventory not recorded", present, err)
	}
	// A CPU-only registration hash is unchanged by GPU support: the field is omitted.
	cpu := r
	cpu.Capabilities, cpu.GPUs = cpu.Capabilities[:len(cpu.Capabilities)-1], nil
	withEmpty := cpu
	withEmpty.GPUs = []GPUDevice{}
	a, errA := cpu.hash()
	b, errB := withEmpty.hash()
	if errA != nil || errB != nil || a != b {
		t.Fatal("empty inventory changed CPU registration identity")
	}
}

func TestGPUAssignmentReservesDistinctDevicesUnderContention(t *testing.T) {
	pool, id, r := readyGPUWorker(t, 8, fakeGPUs("NVIDIA L4", "NVIDIA L4", "NVIDIA L4", "NVIDIA L4"))
	ctx := context.Background()
	for range 6 {
		queueGPUJob(t, pool, spec.GPURequest{Count: 1})
	}
	// Concurrent polls with distinct request IDs must never share a device.
	results := make(chan AcquisitionResult, 6)
	failures := make(chan error, 6)
	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := AcquireWork(ctx, pool, id, AcquisitionRequest{SessionID: r.SessionID, RequestID: uuid.NewString()}, AcquisitionPolicy{})
			results <- result
			failures <- err
		}()
	}
	wg.Wait()
	close(results)
	close(failures)
	for err := range failures {
		if err != nil {
			t.Fatal(err)
		}
	}
	seen := map[string]bool{}
	assigned := 0
	for result := range results {
		if result.Assignment == nil {
			if result.NoWorkReason != "NO_RESOURCE_FIT" {
				t.Fatal("unexpected blocker", result.NoWorkReason)
			}
			continue
		}
		assigned++
		if len(result.Assignment.GPUDeviceUUIDs) != 1 || seen[result.Assignment.GPUDeviceUUIDs[0]] {
			t.Fatal("device shared or missing", result.Assignment.GPUDeviceUUIDs)
		}
		seen[result.Assignment.GPUDeviceUUIDs[0]] = true
	}
	if assigned != 4 {
		t.Fatal("expected one assignment per device", assigned)
	}
	// INVARIANT check at the database: a direct double grant is refused.
	var attemptB, device string
	if err := pool.QueryRow(ctx, `SELECT b.attempt_id::text,a.gpu_uuid FROM reservation_gpus a
		JOIN reservation_gpus b ON b.attempt_id<>a.attempt_id LIMIT 1`).Scan(&attemptB, &device); err != nil {
		t.Fatal(err)
	}
	_, err := pool.Exec(ctx, "INSERT INTO reservation_gpus(attempt_id,worker_id,gpu_uuid) VALUES($1,$2,$3)", attemptB, id.WorkerID, device)
	var dbErr *pgconn.PgError
	if !errors.As(err, &dbErr) || dbErr.Code != "23505" {
		t.Fatal("trigger allowed a double device grant", err)
	}
	// A terminal attempt releases its reservation through the normal completion
	// path; exactly its device becomes free for the next poll.
	var holder AttemptAuthority
	if err := pool.QueryRow(ctx, `SELECT a.job_id::text,a.id::text,a.generation,a.worker_id::text,a.session_id::text
		FROM attempts a JOIN reservation_gpus g ON g.attempt_id=a.id WHERE g.gpu_uuid=$1`, device).Scan(&holder.JobID, &holder.AttemptID, &holder.Generation, &holder.WorkerID, &holder.SessionID); err != nil {
		t.Fatal(err)
	}
	failGPUAttempt(t, pool, id, holder)
	next := acquire(t, pool, id, r.SessionID)
	if next.Assignment == nil || !slices.Equal(next.Assignment.GPUDeviceUUIDs, []string{device}) {
		t.Fatal("released device not reassigned", next)
	}
}

// failGPUAttempt drives an attempt to an application failure through the real
// phase and completion transitions, which release its reservation.
func failGPUAttempt(t *testing.T, pool *pgxpool.Pool, id WorkerIdentity, a AttemptAuthority) {
	t.Helper()
	ctx := context.Background()
	code := int32(1)
	for _, r := range []PhaseReport{
		{Authority: a, EventID: uuid.NewString(), Phase: "STARTING"},
		{Authority: a, EventID: uuid.NewString(), Phase: "FINALIZING", ContainerID: strings.Repeat("b", 64), ExitCode: &code},
	} {
		if result, err := ReportPhase(ctx, pool, id, r); err != nil || result.Decision != "ACCEPTED" {
			t.Fatal(result, err)
		}
	}
	completion := CompletionRequest{Authority: a, CompletionID: uuid.NewString(), ExitCode: &code, Reason: "APPLICATION_EXIT", Stopped: true, LogsComplete: true}
	signCompletion(t, &completion)
	if result, err := CompleteAttempt(ctx, pool, id, completion); err != nil || result.Decision != "ACCEPTED" {
		t.Fatal("failure completion not accepted", result, err)
	}
}

func TestGPUAssignmentReplayAndRecoveryReturnSameDevices(t *testing.T) {
	pool, id, r := readyGPUWorker(t, 8, fakeGPUs("NVIDIA L4", "NVIDIA L4", "NVIDIA L4"))
	ctx := context.Background()
	queueGPUJob(t, pool, spec.GPURequest{Count: 2})
	request := AcquisitionRequest{SessionID: r.SessionID, RequestID: uuid.NewString()}
	first, err := AcquireWork(ctx, pool, id, request, AcquisitionPolicy{})
	if err != nil || first.Assignment == nil || len(first.Assignment.GPUDeviceUUIDs) != 2 {
		t.Fatal(first, err)
	}
	if !slices.IsSorted(first.Assignment.GPUDeviceUUIDs) {
		t.Fatal("device list is not canonical", first.Assignment.GPUDeviceUUIDs)
	}
	replay, err := AcquireWork(ctx, pool, id, request, AcquisitionPolicy{})
	if err != nil || replay.Assignment == nil || !slices.Equal(replay.Assignment.GPUDeviceUUIDs, first.Assignment.GPUDeviceUUIDs) {
		t.Fatal("replay moved devices", replay, err)
	}
	page, err := ListAssignments(ctx, pool, id, r.SessionID, "", 0)
	if err != nil || len(page.Assignments) != 1 || !slices.Equal(page.Assignments[0].GPUDeviceUUIDs, first.Assignment.GPUDeviceUUIDs) {
		t.Fatal("recovery scan moved devices", page, err)
	}
}

func TestGPUSelectorsAndProjectQuotaBlockAssignment(t *testing.T) {
	devices := fakeGPUs("NVIDIA L4", "NVIDIA A100-SXM4-80GB")
	devices[1].MemoryMiB, devices[1].ComputeCapability = 81920, 80
	t.Run("model selector picks the matching device", func(t *testing.T) {
		pool, id, r := readyGPUWorker(t, 8, devices)
		queueGPUJob(t, pool, spec.GPURequest{Count: 1, Models: []string{"NVIDIA A100-SXM4-80GB"}})
		result := acquire(t, pool, id, r.SessionID)
		if result.Assignment == nil || result.Assignment.GPUDeviceUUIDs[0] != devices[1].UUID {
			t.Fatal("selector ignored", result)
		}
	})
	for name, request := range map[string]spec.GPURequest{
		"unknown model":        {Count: 1, Models: []string{"NVIDIA H100 80GB HBM3"}},
		"memory floor":         {Count: 1, MinMemoryMiB: 90000},
		"compute capability":   {Count: 1, MinComputeCapability: "9.0"},
		"more than the host":   {Count: 3},
		"two matching devices": {Count: 2, MinMemoryMiB: 30000},
	} {
		t.Run(name, func(t *testing.T) {
			pool, id, r := readyGPUWorker(t, 8, devices)
			queueGPUJob(t, pool, request)
			if result := acquire(t, pool, id, r.SessionID); result.Assignment != nil || result.NoWorkReason != "NO_RESOURCE_FIT" {
				t.Fatal("unsatisfiable request assigned", result)
			}
		})
	}
	t.Run("project quota", func(t *testing.T) {
		pool, id, r := readyGPUWorker(t, 1, devices)
		queueGPUJob(t, pool, spec.GPURequest{Count: 1})
		queueGPUJob(t, pool, spec.GPURequest{Count: 1})
		if result := acquire(t, pool, id, r.SessionID); result.Assignment == nil {
			t.Fatal("first job within quota not assigned", result)
		}
		if result := acquire(t, pool, id, r.SessionID); result.Assignment != nil || result.NoWorkReason != "PROJECT_QUOTA" {
			t.Fatal("GPU quota ignored", result)
		}
	})
	t.Run("no quota means no GPU access", func(t *testing.T) {
		pool, id, r := readyGPUWorker(t, 0, devices)
		queueGPUJob(t, pool, spec.GPURequest{Count: 1})
		if result := acquire(t, pool, id, r.SessionID); result.Assignment != nil || result.NoWorkReason != "PROJECT_QUOTA" {
			t.Fatal("GPU job ran without a project grant", result)
		}
	})
	t.Run("CPU jobs still fit on a GPU host", func(t *testing.T) {
		pool, id, r := readyGPUWorker(t, 0, devices)
		queueAcquisitionJob(t, pool, func(j *spec.Job) { j.Spec.Resources = spec.Resources{CPUMillis: 100, MemoryMiB: 64, ScratchMiB: 64} })
		result := acquire(t, pool, id, r.SessionID)
		if result.Assignment == nil || len(result.Assignment.GPUDeviceUUIDs) != 0 {
			t.Fatal("CPU job blocked or given devices on a GPU host", result)
		}
	})
}

func TestGPUInventoryChangeKeepsHeldDevicesBusy(t *testing.T) {
	devices := fakeGPUs("NVIDIA L4", "NVIDIA L4")
	pool, id, r := readyGPUWorker(t, 8, devices)
	ctx := context.Background()
	queueGPUJob(t, pool, spec.GPURequest{Count: 1})
	held := acquire(t, pool, id, r.SessionID)
	if held.Assignment == nil {
		t.Fatal(held)
	}
	// Restart reporting only the other device. The held device becomes absent,
	// stays referenced, and must not be offered even after its job is released.
	next := r
	next.RequestID, next.SessionID = uuid.NewString(), uuid.NewString()
	for _, d := range devices {
		if d.UUID != held.Assignment.GPUDeviceUUIDs[0] {
			next.GPUs = []GPUDevice{d}
		}
	}
	if err := ApproveSessionTakeover(ctx, pool, id.WorkerID, r.SessionID, next.SessionID); err != nil {
		t.Fatal(err)
	}
	if _, err := RegisterSession(ctx, pool, id, next); err != nil {
		t.Fatal(err)
	}
	var present, total int
	if err := pool.QueryRow(ctx, "SELECT count(*) FILTER (WHERE present),count(*) FROM worker_gpus WHERE worker_id=$1", id.WorkerID).Scan(&present, &total); err != nil || present != 1 || total != 2 {
		t.Fatal("absent device deleted or still present", present, total, err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback(tx)
	free, err := freeWorkerGPUs(ctx, tx, id.WorkerID)
	if err != nil || len(free) != 1 || free[0].UUID == held.Assignment.GPUDeviceUUIDs[0] {
		t.Fatal("absent or held device offered", free, err)
	}
}
