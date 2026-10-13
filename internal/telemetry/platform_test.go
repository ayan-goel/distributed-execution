package telemetry

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/store"
)

func TestPlatformCollectorExportsFiniteLabelsAndRefreshesState(t *testing.T) {
	snapshot := store.PlatformSnapshot{AsOf: time.Unix(100, 0), LifecycleSince: time.Unix(50, 0),
		Finished: map[string]int64{"NONE": 3, "private-reason": 99}, Retries: map[string]int64{"WORKER_LOST": 2}, LeaseExpirations: map[string]int64{"STARTUP_TIMEOUT": 1},
		Queue:    map[string]int64{"QUEUED": 3, "private-project": 99},
		Attempts: map[string]int64{"STARTING": 2}, Workers: map[string]int64{"READY": 1},
		Capacity:       store.WorkerCapacity{CPUMillis: 4000, MemoryMiB: 8192, ScratchMiB: 16384, Slots: 4},
		Reserved:       store.WorkerCapacity{CPUMillis: 2000, MemoryMiB: 4096, ScratchMiB: 8192, Slots: 1},
		CleanupPending: 1, ExpiredLeases: 2, DiskPressure: 1}
	snapshot.StorageCleanup = map[string]int64{"artifact_versions": 3, "private-key": 99}
	snapshot.CleanupInventory = map[string]int64{"dataset_orphans": 2, "private-key": 99}
	snapshot.MetadataCompactionsPending = 1
	snapshot.Logs = store.LogSnapshot{GapRecords: map[string]float64{"stdout": 7, "stderr": 3, "private-stream": 99},
		Finished: map[string]int64{"complete": 2, "incomplete": 1, "unreported": 4, "private-status": 99}}
	collector := &platformCollector{ctx: context.Background(), load: func(context.Context) (store.PlatformSnapshot, error) { return snapshot, nil }}
	handler := New(collector).Handler()
	scrape := func() string {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
		return w.Body.String()
	}
	body := scrape()
	for _, want := range []string{
		`dispatch_queue_jobs{state="QUEUED"} 3`, `dispatch_queue_jobs{state="RETRY_WAIT"} 0`,
		`dispatch_attempts{state="STARTING"} 2`, `dispatch_attempts{state="FINALIZING"} 0`,
		`dispatch_workers{state="READY"} 1`, `dispatch_workers{state="OFFLINE"} 0`,
		`dispatch_worker_health_flags{flag="disk_pressure"} 1`,
		`dispatch_worker_cpu_millicores{kind="capacity"} 4000`, `dispatch_worker_cpu_millicores{kind="reserved"} 2000`,
		`dispatch_worker_memory_bytes{kind="reserved"} 4.294967296e+09`,
		`dispatch_worker_scratch_bytes{kind="capacity"} 1.7179869184e+10`,
		`dispatch_worker_slots{kind="reserved"} 1`, `dispatch_attempt_cleanup_pending 1`,
		`dispatch_expired_leases_pending 2`, `dispatch_platform_snapshot_timestamp_seconds 100`,
		`# TYPE dispatch_attempts_finished_total counter`,
		`dispatch_attempts_finished_total{reason="NONE"} 3`,
		`dispatch_attempts_finished_total{reason="WORKER_LOST"} 0`,
		`dispatch_retries_scheduled_total{reason="WORKER_LOST"} 2`,
		`dispatch_retries_scheduled_total{reason="TRANSFER_FAILED"} 0`,
		`dispatch_expired_leases_total{reason="STARTUP_TIMEOUT"} 1`,
		`dispatch_expired_leases_total{reason="WORKER_LOST"} 0`,
		`dispatch_lifecycle_counters_start_time_seconds 50`,
		`# TYPE dispatch_storage_cleanup_pending gauge`,
		`dispatch_storage_cleanup_pending{kind="artifact_versions"} 3`,
		`dispatch_storage_cleanup_pending{kind="dataset_versions"} 0`,
		`dispatch_storage_cleanup_pending{kind="multipart_aborts"} 0`,
		`dispatch_storage_cleanup_pending{kind="artifact_orphan_versions"} 0`,
		`dispatch_storage_cleanup_pending{kind="dataset_orphan_versions"} 0`,
		`dispatch_cleanup_inventory_due{kind="dataset_orphans"} 2`,
		`dispatch_cleanup_inventory_due{kind="artifact_orphans"} 0`,
		`dispatch_cleanup_inventory_due{kind="multipart"} 0`,
		`dispatch_metadata_compactions_pending 1`,
		`dispatch_log_gap_records{stream="stdout"} 7`,
		`dispatch_log_gap_records{stream="stderr"} 3`,
		`dispatch_log_finished_attempts{status="complete"} 2`,
		`dispatch_log_finished_attempts{status="incomplete"} 1`,
		`dispatch_log_finished_attempts{status="unreported"} 4`,
	} {
		if !strings.Contains(body, want) {
			t.Fatal("missing metric", want, body)
		}
	}
	if strings.Contains(body, "private-") {
		t.Fatal("unbounded input became a label")
	}
	snapshot.Queue["QUEUED"] = 0
	snapshot.Attempts = nil
	snapshot.StorageCleanup = nil
	snapshot.CleanupInventory = nil
	snapshot.MetadataCompactionsPending = 0
	snapshot.Logs = store.LogSnapshot{}
	if body = scrape(); !strings.Contains(body, `dispatch_queue_jobs{state="QUEUED"} 0`) || !strings.Contains(body, `dispatch_attempts{state="STARTING"} 0`) {
		t.Fatal("old snapshot survived next scrape", body)
	}
	if !strings.Contains(body, `dispatch_attempts_finished_total{reason="NONE"} 3`) || !strings.Contains(body, `dispatch_retries_scheduled_total{reason="WORKER_LOST"} 2`) {
		t.Fatal("repeated scrape changed durable totals", body)
	}
	for _, want := range []string{`dispatch_storage_cleanup_pending{kind="artifact_versions"} 0`, `dispatch_cleanup_inventory_due{kind="dataset_orphans"} 0`, `dispatch_metadata_compactions_pending 0`} {
		if !strings.Contains(body, want) {
			t.Fatal("completed cleanup remained in snapshot", want)
		}
	}
	for _, want := range []string{`dispatch_log_gap_records{stream="stdout"} 0`, `dispatch_log_gap_records{stream="stderr"} 0`,
		`dispatch_log_finished_attempts{status="complete"} 0`, `dispatch_log_finished_attempts{status="incomplete"} 0`, `dispatch_log_finished_attempts{status="unreported"} 0`} {
		if !strings.Contains(body, want) {
			t.Fatal("expired log evidence remained in snapshot", want)
		}
	}
}

func TestPlatformCollectorFailsScrapeWithoutLeakingDatabaseError(t *testing.T) {
	collector := &platformCollector{ctx: context.Background(), load: func(context.Context) (store.PlatformSnapshot, error) {
		return store.PlatformSnapshot{}, errors.New("database-url-with-private-credentials")
	}}
	w := httptest.NewRecorder()
	New(collector).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if w.Code != 500 || strings.Contains(w.Body.String(), "private-credentials") || strings.Contains(w.Body.String(), "dispatch_queue_jobs{") {
		t.Fatal("failed scrape leaked source or published zero capacity", w.Code, w.Body.String())
	}
}
