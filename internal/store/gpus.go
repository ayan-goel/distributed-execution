package store

import (
	"context"
	"errors"
	"regexp"
	"slices"
	"strings"

	"dispatch.local/dispatch/internal/spec"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// MaxWorkerGPUs bounds one host's advertised inventory and the operator ceiling.
const MaxWorkerGPUs = 64

// GPUDevice is one whole NVIDIA device as reported at registration. JSON tags
// are part of the registration hash, so they must not be renamed.
type GPUDevice struct {
	UUID              string `json:"uuid"`
	Index             int    `json:"index"`
	Model             string `json:"model"`
	MemoryMiB         int64  `json:"memoryMiB"`
	ComputeCapability int64  `json:"computeCapability"`
}

var gpuUUIDPattern = regexp.MustCompile(`^GPU-[0-9A-Fa-f-]{8,64}$`)
var gpuModelPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9 _.()/+-]{0,127}$`)

// validateGPUInventory mirrors the worker_gpus CHECK constraints so malformed
// reports fail as ErrInvalid before SQL instead of surfacing driver errors.
func validateGPUInventory(devices []GPUDevice) error {
	if len(devices) > MaxWorkerGPUs {
		return ErrInvalid
	}
	uuids, indexes := map[string]bool{}, map[int]bool{}
	for _, d := range devices {
		key := strings.ToLower(d.UUID)
		if !gpuUUIDPattern.MatchString(d.UUID) || uuids[key] || d.Index < 0 || d.Index >= MaxWorkerGPUs || indexes[d.Index] ||
			!gpuModelPattern.MatchString(d.Model) || d.MemoryMiB < 1 || d.MemoryMiB > 16_777_216 || d.ComputeCapability < 10 || d.ComputeCapability > 999 {
			return ErrInvalid
		}
		uuids[key], indexes[d.Index] = true, true
	}
	return nil
}

// sortedGPUs gives registration hashing one encoding regardless of report order.
func sortedGPUs(devices []GPUDevice) []GPUDevice {
	sorted := slices.Clone(devices)
	slices.SortFunc(sorted, func(a, b GPUDevice) int { return strings.Compare(a.UUID, b.UUID) })
	return sorted
}

func workerGPULimit(ctx context.Context, tx pgx.Tx, workerID string) (int, error) {
	var limit int
	err := tx.QueryRow(ctx, "SELECT gpu_limit FROM worker_gpu_limits WHERE worker_id=$1", workerID).Scan(&limit)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return limit, err
}

// syncWorkerGPUs records a new session's inventory. Devices missing from the
// report stay as rows with present=false so older reservations keep their
// foreign key until cleanup; they are never offered to new attempts.
func syncWorkerGPUs(ctx context.Context, tx pgx.Tx, workerID string, devices []GPUDevice) error {
	if _, err := tx.Exec(ctx, "UPDATE worker_gpus SET present=false WHERE worker_id=$1 AND present", workerID); err != nil {
		return err
	}
	for _, d := range devices {
		if _, err := tx.Exec(ctx, `INSERT INTO worker_gpus(worker_id,uuid,device_index,model,memory_mib,compute_capability,present) VALUES($1,$2,$3,$4,$5,$6,true)
			ON CONFLICT(worker_id,uuid) DO UPDATE SET device_index=EXCLUDED.device_index,model=EXCLUDED.model,memory_mib=EXCLUDED.memory_mib,
			compute_capability=EXCLUDED.compute_capability,present=true`, workerID, d.UUID, d.Index, d.Model, d.MemoryMiB, d.ComputeCapability); err != nil {
			return err
		}
	}
	return nil
}

// freeWorkerGPUs lists present devices that no active or quarantined
// reservation holds. Quarantined capacity stays busy, exactly like CPU and
// memory, until cleanup proves the old container released the device.
func freeWorkerGPUs(ctx context.Context, tx pgx.Tx, workerID string) ([]GPUDevice, error) {
	rows, err := tx.Query(ctx, `SELECT g.uuid,g.device_index,g.model,g.memory_mib,g.compute_capability FROM worker_gpus g
		WHERE g.worker_id=$1 AND g.present AND NOT EXISTS (
			SELECT 1 FROM reservation_gpus rg JOIN reservations r ON r.attempt_id=rg.attempt_id
			WHERE rg.worker_id=g.worker_id AND rg.gpu_uuid=g.uuid AND r.state IN ('active','quarantined'))
		ORDER BY g.device_index,g.uuid`, workerID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (GPUDevice, error) {
		var d GPUDevice
		err := row.Scan(&d.UUID, &d.Index, &d.Model, &d.MemoryMiB, &d.ComputeCapability)
		return d, err
	})
}

// gpuMatches applies every selector of one request to one device.
func gpuMatches(request *spec.GPURequest, d GPUDevice) bool {
	if len(request.Models) > 0 && !slices.Contains(request.Models, d.Model) {
		return false
	}
	if d.MemoryMiB < request.MinMemoryMiB {
		return false
	}
	if request.MinComputeCapability != "" {
		minimum, ok := spec.ComputeCapabilityValue(request.MinComputeCapability)
		if !ok || d.ComputeCapability < minimum {
			return false
		}
	}
	return true
}

// chooseGPUs picks the lowest-index matching devices so a host fills from the
// front and larger contiguous groups remain available for later requests. It
// returns nil when the request cannot be satisfied in full.
func chooseGPUs(request *spec.GPURequest, free []GPUDevice) []string {
	if request == nil {
		return nil
	}
	var chosen []string
	for _, d := range free {
		if int64(len(chosen)) == request.Count {
			break
		}
		if gpuMatches(request, d) {
			chosen = append(chosen, d.UUID)
		}
	}
	if int64(len(chosen)) != request.Count {
		return nil
	}
	slices.Sort(chosen)
	return chosen
}

// projectGPUHeadroom returns the project's quota minus devices held by its
// non-terminal attempts. A missing quota row is a zero grant.
func projectGPUHeadroom(ctx context.Context, tx pgx.Tx, projectID string) (int64, error) {
	var quota, used int64
	err := tx.QueryRow(ctx, `SELECT COALESCE((SELECT gpu_quota FROM project_gpu_quotas WHERE project_id=$1 FOR SHARE),0),
		(SELECT count(*) FROM reservation_gpus rg JOIN attempts a ON a.id=rg.attempt_id JOIN jobs j ON j.id=a.job_id
		 WHERE j.project_id=$1 AND a.state IN ('ASSIGNED','STARTING','RUNNING','FINALIZING'))`, projectID).Scan(&quota, &used)
	return quota - used, err
}

func attemptGPUs(ctx context.Context, tx pgx.Tx, attemptID string) ([]string, error) {
	rows, err := tx.Query(ctx, "SELECT gpu_uuid FROM reservation_gpus WHERE attempt_id=$1 ORDER BY gpu_uuid", attemptID)
	if err != nil {
		return nil, err
	}
	devices, err := pgx.CollectRows(rows, pgx.RowTo[string])
	// Normalize empty to nil so a replayed CPU assignment equals the original.
	if len(devices) == 0 {
		devices = nil
	}
	return devices, err
}

// SetProjectGPUQuota replaces a project's whole-device quota; zero removes the
// grant. The change and its audit record commit together. Lowering a quota does
// not stop running attempts; it only blocks new GPU assignments.
func SetProjectGPUQuota(ctx context.Context, pool *pgxpool.Pool, project string, quota int) error {
	if !workerName.MatchString(project) || quota < 0 || quota > 4096 {
		return ErrInvalid
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if _, err = tx.Exec(ctx, "SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='10s'"); err != nil {
		return err
	}
	var projectID string
	err = tx.QueryRow(ctx, "SELECT id::text FROM projects WHERE name=$1 FOR UPDATE", project).Scan(&projectID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if quota == 0 {
		_, err = tx.Exec(ctx, "DELETE FROM project_gpu_quotas WHERE project_id=$1", projectID)
	} else {
		_, err = tx.Exec(ctx, `INSERT INTO project_gpu_quotas(project_id,gpu_quota) VALUES($1,$2)
			ON CONFLICT(project_id) DO UPDATE SET gpu_quota=EXCLUDED.gpu_quota`, projectID, quota)
	}
	if err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, "INSERT INTO audit_events(project_id,action) VALUES($1,'PROJECT_GPU_QUOTA_SET')", projectID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
