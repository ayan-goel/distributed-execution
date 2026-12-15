package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const InitialLease = 30 * time.Second
const WorkerSuspectAfter = 15 * time.Second

// Ten eligible minutes earn one level, so waiting work can reach the highest
// priority without changing its frozen spec. Clamp before casting to avoid
// overflow for old finite timestamps; queue_clock is sampled once per selection.
const effectivePrioritySQL = `LEAST(3, j.priority + LEAST(3,
    FLOOR(GREATEST(0, EXTRACT(EPOCH FROM (queue_clock.now-j.next_eligible_at))) / 600))::integer)`

type AcquisitionRequest struct{ SessionID, RequestID string }
type AcquisitionPolicy struct{ AllowSoftScratch bool }
type WorkAssignment struct {
	Authority     AttemptAuthority
	Job           spec.Job
	Inputs        []JobInputBinding
	CanonicalSpec []byte
	SpecHash      string
	// Reserved device UUIDs, sorted; empty for CPU-only attempts.
	GPUDeviceUUIDs                            []string
	LeaseExpiresAt, PhaseDeadline, ServerTime time.Time
}
type AcquisitionResult struct {
	Assignment             *WorkAssignment
	NoWorkReason, Decision string
	NewAssignment          bool
	QueueWaitSeconds       float64
}

type acquisitionWorker struct {
	current, session                         *string
	fenced, heartbeat                        *time.Time
	state                                    string
	healthy, reconciled, diskPressure, drain bool
	free                                     spec.Resources
	slots                                    int64
	labels, capabilities                     []byte
	freeGPUs                                 []GPUDevice
}

func readAcquisitionWorker(ctx context.Context, tx pgx.Tx, id WorkerIdentity, session string, lock bool) (w acquisitionWorker, err error) {
	query := `SELECT w.current_session_id::text,s.id::text,s.fenced_at,w.last_heartbeat_at,w.state,w.runtime_healthy,w.reconciliation_complete,w.disk_pressure,w.drain_requested,
    w.cpu_millis-COALESCE(r.cpu,0),w.memory_mib-COALESCE(r.memory,0),w.scratch_mib-COALESCE(r.scratch,0),w.slots-COALESCE(r.slots,0),w.labels,w.capabilities
    FROM workers w LEFT JOIN worker_sessions s ON s.worker_id=w.id AND s.id=$2
    LEFT JOIN LATERAL (SELECT sum(cpu_millis) cpu,sum(memory_mib) memory,sum(scratch_mib) scratch,count(*) slots FROM reservations WHERE worker_id=w.id AND state IN ('active','quarantined')) r ON true
    WHERE w.id=$1`
	if lock {
		query += " FOR UPDATE OF w"
	}
	err = tx.QueryRow(ctx, query, id.WorkerID, session).Scan(&w.current, &w.session, &w.fenced, &w.heartbeat, &w.state, &w.healthy, &w.reconciled, &w.diskPressure, &w.drain, &w.free.CPUMillis, &w.free.MemoryMiB, &w.free.ScratchMiB, &w.slots, &w.labels, &w.capabilities)
	if err == nil && (w.current == nil || w.session == nil || *w.current != session || w.fenced != nil) {
		err = ErrFenced
	}
	if err == nil {
		w.freeGPUs, err = freeWorkerGPUs(ctx, tx, id.WorkerID)
	}
	return
}

func (w acquisitionWorker) readiness(now time.Time, policy AcquisitionPolicy) string {
	if w.state != "READY" || !w.healthy || !w.reconciled || w.diskPressure || w.drain || w.heartbeat == nil || now.Sub(*w.heartbeat) >= WorkerSuspectAfter {
		return "WORKER_NOT_READY"
	}
	var caps map[string]bool
	if json.Unmarshal(w.capabilities, &caps) != nil || !caps["docker.v1"] || !caps["cpu.hard"] || !caps["memory.hard"] || !caps["pids.hard"] || (!caps["scratch.quota"] && !(policy.AllowSoftScratch && caps["scratch.soft"])) {
		return "PLACEMENT_MISMATCH"
	}
	return ""
}

// AcquireWork commits job ownership, physical capacity, replay identity and the
// assignment event together. The result is not execution authority until commit.
func AcquireWork(ctx context.Context, pool *pgxpool.Pool, identity WorkerIdentity, request AcquisitionRequest, policy AcquisitionPolicy) (AcquisitionResult, error) {
	if !canonicalUUID(identity.WorkerID) || !canonicalUUID(identity.CredentialID) {
		return AcquisitionResult{}, ErrUnauthorized
	}
	if !canonicalUUID(request.SessionID) || !canonicalUUID(request.RequestID) {
		return AcquisitionResult{}, ErrInvalid
	}
	tx, err := beginTransition(ctx, pool)
	if err != nil {
		return AcquisitionResult{}, err
	}
	defer rollback(tx)
	if err = authorizeWorkerTx(ctx, tx, identity); err != nil {
		return AcquisitionResult{}, err
	}
	// Acquire currently has no mutable payload. The operation tag prevents a
	// future method sharing the replay table from interpreting this request.
	digest := sha256.Sum256([]byte("dispatch.worker.v1.AcquireWork"))
	hash := hex.EncodeToString(digest[:])
	var savedAttempt, savedReason *string
	var savedHash string
	err = tx.QueryRow(ctx, "SELECT attempt_id::text,no_work_reason,request_hash FROM worker_requests WHERE worker_id=$1 AND session_id=$2 AND request_id=$3", identity.WorkerID, request.SessionID, request.RequestID).Scan(&savedAttempt, &savedReason, &savedHash)
	replay := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return AcquisitionResult{}, err
	}
	if replay && savedHash != hash {
		return AcquisitionResult{}, ErrConflict
	}
	if replay && savedAttempt != nil {
		result, err := replayAssignment(ctx, tx, identity, request.SessionID, *savedAttempt)
		if err != nil {
			return AcquisitionResult{}, err
		}
		if err = tx.Commit(ctx); err != nil {
			return AcquisitionResult{}, err
		}
		return result, nil
	}
	w, err := readAcquisitionWorker(ctx, tx, identity, request.SessionID, false)
	if err != nil {
		return AcquisitionResult{}, err
	}
	if replay {
		return AcquisitionResult{NoWorkReason: *savedReason}, nil
	}
	var now time.Time
	if err = tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return AcquisitionResult{}, err
	}
	reason := w.readiness(now, policy)
	jobID := ""
	if reason == "" {
		var cursor *string
		if err = tx.QueryRow(ctx, "SELECT project_cursor::text FROM scheduler_state WHERE singleton").Scan(&cursor); errors.Is(err, pgx.ErrNoRows) {
			return AcquisitionResult{}, ErrInvalid
		} else if err != nil {
			return AcquisitionResult{}, err
		}
		selection, err := selectAcquisitionCandidate(ctx, tx, identity.WorkerID, w, cursor)
		if err != nil {
			return AcquisitionResult{}, err
		}
		jobID, reason = selection.jobID, selection.reason
		// Bound diagnostic writes before issuing a lease. Final readiness/time
		// checks below remain fresh even when observation locks take time.
		if len(selection.blockers) > 0 {
			if err := lockAcquisitionJobs(ctx, tx, selection); err != nil {
				return AcquisitionResult{}, err
			}
			for _, blocker := range selection.blockers {
				if err := recordQueueBlocker(ctx, tx, blocker.JobID, identity.WorkerID, request, blocker.Reason, selection.observedAt); err != nil {
					return AcquisitionResult{}, err
				}
			}
		}
	}
	var job spec.Job
	var projectID, specHash, state string
	var sweepID *string
	var body []byte
	var counter int64
	var cancelled bool
	var eligible time.Time
	if jobID != "" {
		// A selection without diagnostic samples still needs its job lock. With
		// samples, the sorted union is already locked before worker accounting.
		err = tx.QueryRow(ctx, "SELECT project_id::text,spec,spec_hash,state,attempt_counter,cancel_requested,next_eligible_at,sweep_id::text FROM jobs WHERE id=$1 FOR UPDATE", jobID).Scan(&projectID, &body, &specHash, &state, &counter, &cancelled, &eligible, &sweepID)
		if err != nil {
			return AcquisitionResult{}, err
		}
		if json.Unmarshal(body, &job) != nil || job.Validate() != nil {
			return AcquisitionResult{}, ErrInvalid
		}
	}
	w, err = readAcquisitionWorker(ctx, tx, identity, request.SessionID, true)
	if err != nil {
		return AcquisitionResult{}, err
	}
	var gpus []string
	if jobID != "" {
		var cpuQuota, memoryQuota, slotQuota int64
		var enabled bool
		if err = tx.QueryRow(ctx, "SELECT cpu_quota,memory_quota_mib,concurrency_quota,enabled FROM projects WHERE id=$1 FOR SHARE", projectID).Scan(&cpuQuota, &memoryQuota, &slotQuota, &enabled); err != nil {
			return AcquisitionResult{}, err
		}
		var usedCPU, usedMemory, usedSlots int64
		if err = tx.QueryRow(ctx, `SELECT COALESCE(sum(r.cpu_millis),0),COALESCE(sum(r.memory_mib),0),count(*) FROM attempts a JOIN jobs j ON j.id=a.job_id JOIN reservations r ON r.attempt_id=a.id WHERE j.project_id=$1 AND a.state IN ('ASSIGNED','STARTING','RUNNING','FINALIZING')`, projectID).Scan(&usedCPU, &usedMemory, &usedSlots); err != nil {
			return AcquisitionResult{}, err
		}
		if !enabled || job.Spec.Resources.CPUMillis > cpuQuota-usedCPU || job.Spec.Resources.MemoryMiB > memoryQuota-usedMemory || usedSlots >= slotQuota {
			reason = "PROJECT_QUOTA"
		}
		if need := job.Spec.Resources.GPUCount(); need > 0 {
			headroom, err := projectGPUHeadroom(ctx, tx, projectID)
			if err != nil {
				return AcquisitionResult{}, err
			}
			if need > headroom {
				reason = "PROJECT_QUOTA"
			}
		}
		if sweepID != nil {
			var maxConcurrent, active int64
			if err = tx.QueryRow(ctx, `SELECT s.max_concurrent,count(a.id) FROM sweeps s
				LEFT JOIN jobs child ON child.sweep_id=s.id
				LEFT JOIN attempts a ON a.job_id=child.id AND a.state IN ('ASSIGNED','STARTING','RUNNING','FINALIZING')
				WHERE s.id=$1 GROUP BY s.id`, *sweepID).Scan(&maxConcurrent, &active); err != nil {
				return AcquisitionResult{}, err
			}
			// The final check uses committed active attempts, including startup and
			// finalization, so a stale candidate ranking cannot exceed the cap.
			if active >= maxConcurrent {
				reason = "SWEEP_CONCURRENCY"
			}
		}
		if job.Spec.Resources.CPUMillis > w.free.CPUMillis || job.Spec.Resources.MemoryMiB > w.free.MemoryMiB || job.Spec.Resources.ScratchMiB > w.free.ScratchMiB || w.slots < 1 {
			reason = "NO_RESOURCE_FIT"
		}
		// Recompute device choice from the locked inventory. The ranking query ran
		// before the worker lock, so its free-device view may already be stale.
		if job.Spec.Resources.GPUCount() > 0 {
			gpus = chooseGPUs(job.Spec.Resources.GPU, w.freeGPUs)
			if gpus == nil {
				reason = "NO_RESOURCE_FIT"
			}
		}
		var labels map[string]string
		if json.Unmarshal(w.labels, &labels) != nil {
			return AcquisitionResult{}, ErrInvalid
		}
		for key, value := range job.Spec.Placement.Labels {
			if actual, ok := labels[key]; !ok || actual != value {
				reason = "PLACEMENT_MISMATCH"
			}
		}
	}
	// Fresh wall time is taken after locks. An old transaction snapshot must not
	// assign to a host that became suspect while waiting for accounting locks.
	var eligibleAt any
	if jobID != "" {
		eligibleAt = eligible
	}
	var queueWaitSeconds float64
	// PostgreSQL measures from this attempt's eligibility time, excluding earlier
	// execution/backoff. SQL epoch arithmetic also avoids Go duration saturation
	// for old finite timestamps admitted by the schema.
	if err = tx.QueryRow(ctx, `WITH assignment_clock AS MATERIALIZED (SELECT clock_timestamp() AS now)
		SELECT now,GREATEST(0,EXTRACT(EPOCH FROM (now-$1::timestamptz)))::double precision
		FROM assignment_clock`, eligibleAt).Scan(&now, &queueWaitSeconds); err != nil {
		return AcquisitionResult{}, err
	}
	if readiness := w.readiness(now, policy); readiness != "" {
		reason = readiness
	}
	if jobID != "" && (!slices.Contains([]string{"QUEUED", "RETRY_WAIT"}, state) || cancelled || eligible.After(now)) {
		reason = "QUEUE_EMPTY"
	}
	result := AcquisitionResult{NoWorkReason: reason}
	var attemptID *string
	if reason == "" {
		if counter >= int64(job.Spec.Retry.MaxAttempts) || !pinnedImage.MatchString(job.Spec.Image) {
			return AcquisitionResult{}, ErrInvalid
		}
		canonical, computedHash, err := job.Canonical()
		if err != nil || computedHash != specHash {
			return AcquisitionResult{}, ErrInvalid
		}
		inputs, err := loadJobInputs(ctx, tx, projectID, jobID, job.Spec.Inputs)
		if err != nil {
			return AcquisitionResult{}, err
		}
		id := uuid.NewString()
		attemptID = &id
		assignment := &WorkAssignment{Authority: AttemptAuthority{JobID: jobID, AttemptID: id, Generation: counter + 1, WorkerID: identity.WorkerID, SessionID: request.SessionID}, Job: job, Inputs: inputs, CanonicalSpec: canonical, SpecHash: specHash, LeaseExpiresAt: now.Add(InitialLease), PhaseDeadline: now.Add(time.Duration(job.Spec.Timeouts.StartupSeconds) * time.Second), ServerTime: now}
		if _, err = tx.Exec(ctx, `INSERT INTO attempts(id,job_id,attempt_number,generation,worker_id,session_id,lease_expires_at,phase_deadline) VALUES($1,$2,$3,$3,$4,$5,$6,$7)`, id, jobID, counter+1, identity.WorkerID, request.SessionID, assignment.LeaseExpiresAt, assignment.PhaseDeadline); err != nil {
			return AcquisitionResult{}, err
		}
		resources := job.Spec.Resources
		if _, err = tx.Exec(ctx, "INSERT INTO reservations(attempt_id,worker_id,cpu_millis,memory_mib,scratch_mib) VALUES($1,$2,$3,$4,$5)", id, identity.WorkerID, resources.CPUMillis, resources.MemoryMiB, resources.ScratchMiB); err != nil {
			return AcquisitionResult{}, err
		}
		// Devices commit with the reservation they belong to. A rollback leaves
		// no device held, and the exclusivity trigger rejects a double grant.
		for _, device := range gpus {
			if _, err = tx.Exec(ctx, "INSERT INTO reservation_gpus(attempt_id,worker_id,gpu_uuid) VALUES($1,$2,$3)", id, identity.WorkerID, device); err != nil {
				return AcquisitionResult{}, err
			}
		}
		assignment.GPUDeviceUUIDs = gpus
		var sequence int64
		if err = tx.QueryRow(ctx, "UPDATE jobs SET state='ACTIVE',current_attempt_id=$2,attempt_counter=$3,event_sequence=event_sequence+1 WHERE id=$1 RETURNING event_sequence", jobID, id, counter+1).Scan(&sequence); err != nil {
			return AcquisitionResult{}, err
		}
		if _, err = tx.Exec(ctx, "INSERT INTO job_events(job_id,sequence,attempt_id,type,payload) VALUES($1,$2,$3,'ASSIGNED',jsonb_build_object('workerId',$4::text,'sessionId',$5::text,'generation',$6::bigint))", jobID, sequence, id, identity.WorkerID, request.SessionID, counter+1); err != nil {
			return AcquisitionResult{}, err
		}
		// Advance rotation only with a new committed assignment. Replays, no-work
		// polls and rollbacks must not spend another project's turn.
		updated, err := tx.Exec(ctx, "UPDATE scheduler_state SET project_cursor=$1,updated_at=$2 WHERE singleton", projectID, now)
		if err != nil {
			return AcquisitionResult{}, err
		}
		if updated.RowsAffected() != 1 {
			return AcquisitionResult{}, ErrInvalid
		}
		result.Assignment = assignment
	}
	var noWork *string
	if reason != "" {
		noWork = &reason
	}
	if _, err = tx.Exec(ctx, "INSERT INTO worker_requests(worker_id,session_id,request_id,request_hash,attempt_id,no_work_reason) VALUES($1,$2,$3,$4,$5,$6)", identity.WorkerID, request.SessionID, request.RequestID, hash, attemptID, noWork); err != nil {
		return AcquisitionResult{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return AcquisitionResult{}, err
	}
	// INVARIANT: only a new committed assignment carries an observation. Replays,
	// no-work polls, and failed transactions must not inflate queue-wait counts.
	if result.Assignment != nil {
		result.NewAssignment = true
		result.QueueWaitSeconds = queueWaitSeconds
	}
	return result, nil
}

func replayAssignment(ctx context.Context, tx pgx.Tx, identity WorkerIdentity, sessionID, attemptID string) (AcquisitionResult, error) {
	var assignment WorkAssignment
	var body []byte
	var projectID string
	var current *string
	var cancelled bool
	var state string
	if err := tx.QueryRow(ctx, "SELECT j.id::text,j.project_id::text,j.current_attempt_id::text,j.cancel_requested,j.spec,j.spec_hash FROM jobs j JOIN attempts a ON a.job_id=j.id WHERE a.id=$1 FOR UPDATE OF j", attemptID).Scan(&assignment.Authority.JobID, &projectID, &current, &cancelled, &body, &assignment.SpecHash); err != nil {
		return AcquisitionResult{}, err
	}
	if err := tx.QueryRow(ctx, "SELECT id::text,worker_id::text,session_id::text,generation,state,lease_expires_at,phase_deadline FROM attempts WHERE id=$1 FOR UPDATE", attemptID).Scan(&assignment.Authority.AttemptID, &assignment.Authority.WorkerID, &assignment.Authority.SessionID, &assignment.Authority.Generation, &state, &assignment.LeaseExpiresAt, &assignment.PhaseDeadline); err != nil {
		return AcquisitionResult{}, err
	}
	if _, err := readAcquisitionWorker(ctx, tx, identity, sessionID, true); err != nil {
		return AcquisitionResult{}, err
	}
	if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&assignment.ServerTime); err != nil {
		return AcquisitionResult{}, err
	}
	if assignment.Authority.WorkerID != identity.WorkerID || assignment.Authority.SessionID != sessionID {
		return AcquisitionResult{}, ErrFenced
	}
	if !slices.Contains([]string{"ASSIGNED", "STARTING", "RUNNING", "FINALIZING"}, state) {
		return AcquisitionResult{Decision: "ALREADY_TERMINAL"}, nil
	}
	if current == nil || *current != attemptID || !assignment.LeaseExpiresAt.After(assignment.ServerTime) {
		return AcquisitionResult{Decision: "FENCED"}, nil
	}
	if cancelled || !assignment.PhaseDeadline.After(assignment.ServerTime) {
		return AcquisitionResult{Decision: "STOP_REQUESTED"}, nil
	}
	if json.Unmarshal(body, &assignment.Job) != nil {
		return AcquisitionResult{}, ErrInvalid
	}
	canonical, hash, err := assignment.Job.Canonical()
	if err != nil || hash != assignment.SpecHash {
		return AcquisitionResult{}, ErrInvalid
	}
	assignment.CanonicalSpec = canonical
	assignment.Inputs, err = loadJobInputs(ctx, tx, projectID, assignment.Authority.JobID, assignment.Job.Spec.Inputs)
	if err != nil {
		return AcquisitionResult{}, err
	}
	// Replay returns the committed devices, never a fresh choice, so a retried
	// acquisition or recovery scan cannot move a running job to other GPUs.
	if assignment.GPUDeviceUUIDs, err = attemptGPUs(ctx, tx, attemptID); err != nil {
		return AcquisitionResult{}, err
	}
	if int64(len(assignment.GPUDeviceUUIDs)) != assignment.Job.Spec.Resources.GPUCount() {
		return AcquisitionResult{}, ErrInvalid
	}
	return AcquisitionResult{Assignment: &assignment}, nil
}
