//go:build integration

package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type lifecycleAdapter struct {
	demand                    spec.Resources
	jobSpec                   json.RawMessage
	specHash, completionState string
	completionManifest        []byte
	pool                      *pgxpool.Pool
	id                        WorkerIdentity
	acquisition               AcquisitionRequest
	jobID, projectID, probeID string
	authority                 AttemptAuthority
	upload                    UploadRequest
	declared                  *UploadRecord
	artifact                  *ArtifactRecord
	firstRenewal              *LeaseRenewal
	firstGrant                LeaseGrant
	savedCompletion           *CompletionRequest
	terminalSnapshot          string
}

func newLifecycleAdapter(t *testing.T) *lifecycleAdapter {
	t.Helper()
	pool, id, registration := readyAcquisitionWorker(t)
	a := &lifecycleAdapter{pool: pool, id: id, acquisition: AcquisitionRequest{SessionID: registration.SessionID, RequestID: uuid.NewString()}, upload: uploadRequest()}
	a.demand = workerProvision().Resources
	job := queueAcquisitionJob(t, pool, func(j *spec.Job) {
		j.Spec.Resources = a.demand
		j.Spec.Retry.MaxAttempts = 1
		j.Spec.Timeouts = spec.Timeouts{StartupSeconds: 300, ExecutionSeconds: 300, FinalizationSeconds: 300}
		j.Spec.Outputs = []spec.Output{{Name: "result", Path: "/outputs/result", MaxBytes: 32, Required: true}}
		var err error
		a.jobSpec, a.specHash, err = j.Canonical()
		if err != nil {
			t.Fatal(err)
		}
	})
	a.jobID, a.projectID = job.ID, job.ProjectID
	if job.SpecHash != a.specHash {
		t.Fatal("admission changed submitted spec hash")
	}
	var submitted, admitted any
	if err := json.Unmarshal(a.jobSpec, &submitted); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(job.Spec, &admitted); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(submitted, admitted) {
		t.Fatal("admission changed submitted spec")
	}
	return a
}

func lifecycleErrorDecision(t *testing.T, decision string, err error) string {
	t.Helper()
	if err == nil {
		return decision
	}
	if errors.Is(err, ErrConflict) || errors.Is(err, ErrInvalid) {
		return "INVALID"
	}
	t.Fatal(err)
	return ""
}

func (a *lifecycleAdapter) execute(t *testing.T, before lifecycleModel, op, want string) string {
	t.Helper()
	if want == "SKIP" {
		return "SKIP"
	}
	ctx := context.Background()
	switch op {
	case "assign", "probe":
		request := a.acquisition
		if op == "probe" {
			request.RequestID = uuid.NewString()
		}
		result, err := AcquireWork(ctx, a.pool, a.id, request, AcquisitionPolicy{})
		if err != nil {
			t.Fatal(err)
		}
		if result.Assignment != nil {
			if op == "probe" {
				t.Fatal("capacity probe obtained a second assignment", result)
			}
			if a.authority.AttemptID != "" && a.authority != result.Assignment.Authority {
				t.Fatal("acquisition replay replaced authority")
			}
			a.authority = result.Assignment.Authority
			if a.authority.JobID != a.jobID || a.authority.WorkerID != a.id.WorkerID || a.authority.SessionID != a.acquisition.SessionID || a.authority.Generation != 1 {
				t.Fatal("assigned an unexpected job")
			}
			a.upload.Authority = a.authority
			if a.probeID == "" {
				probe := queueAcquisitionJob(t, a.pool, func(j *spec.Job) { j.Spec.Resources = workerProvision().Resources })
				a.probeID = probe.ID
			}
			return "ACCEPTED"
		}
		if op == "probe" {
			return "NO_ASSIGNMENT"
		}
		if result.Decision != "" {
			return result.Decision
		}
		return "NO_WORK"
	case "cancel":
		_, err := RequestCancellation(ctx, a.pool, a.projectID, a.jobID)
		if err != nil {
			t.Fatal(err)
		}
		return "OK"
	case "wait_expired":
		var remaining float64
		if err := a.pool.QueryRow(ctx, "SELECT EXTRACT(EPOCH FROM (lease_expires_at-clock_timestamp()))::float8 FROM attempts WHERE id=$1", a.authority.AttemptID).Scan(&remaining); err != nil {
			t.Fatal(err)
		}
		if remaining > 31 {
			t.Fatal("unexpected original lease duration", remaining)
		}
		// Let real database time pass without rewriting the frozen terminal row.
		// This catches completion replay that incorrectly requires current authority.
		if remaining > 0 {
			if _, err := a.pool.Exec(ctx, "SELECT pg_sleep($1)", remaining+0.02); err != nil {
				t.Fatal(err)
			}
		}
		var expired bool
		if err := a.pool.QueryRow(ctx, "SELECT lease_expires_at<=clock_timestamp() FROM attempts WHERE id=$1", a.authority.AttemptID).Scan(&expired); err != nil || !expired {
			t.Fatal("original lease did not expire", err)
		}
		return "WAITED"
	case "expire":
		// Accelerate only a disposable fixture's DB clock boundary. This is not
		// evidence of natural expiry; production reaping and fencing remain unmodified.
		var schema string
		if err := a.pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(schema, "test_") || schema != a.pool.Config().ConnConfig.RuntimeParams["search_path"] {
			t.Fatal("refusing expiry outside isolated test schema")
		}
		tag, err := a.pool.Exec(ctx, "UPDATE attempts SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1", a.authority.AttemptID)
		if err != nil || tag.RowsAffected() != 1 {
			t.Fatal(tag, err)
		}
		return "EXPIRED"
	case "reap":
		count, err := ReapExpiredAttempts(ctx, a.pool, 1)
		if err != nil {
			t.Fatal(err)
		}
		if count == 0 {
			return "NO_REAP"
		}
		if count == 1 {
			return "REAPED"
		}
		t.Fatal("unexpected reaped count", count)
	case "disconnect":
		// A cancelled DB request must not mutate authority. Transport loss and
		// runtime recovery are covered by the separate server/worker crash gates.
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		_, err := RenewLeases(cancelled, a.pool, a.id, LeaseRenewal{SessionID: a.authority.SessionID, RequestID: uuid.NewString(), Attempts: []AttemptAuthority{a.authority}})
		if !errors.Is(err, context.Canceled) {
			t.Fatal("cancelled request", err)
		}
		return "CONTEXT_CANCELLED"
	case "renew", "renew_replay":
		request := LeaseRenewal{SessionID: a.authority.SessionID, RequestID: uuid.NewString(), Attempts: []AttemptAuthority{a.authority}}
		if op == "renew_replay" {
			request = *a.firstRenewal
		}
		grants, err := RenewLeases(ctx, a.pool, a.id, request)
		if err != nil || len(grants) != 1 {
			t.Fatal(grants, err)
		}
		grant := grants[0]
		if grant.Authority != a.authority {
			t.Fatal("renewal changed authority")
		}
		if grant.Decision == "ACCEPTED" {
			var persistedLease, persistedPhase time.Time
			if err := a.pool.QueryRow(ctx, "SELECT lease_expires_at,phase_deadline FROM attempts WHERE id=$1", a.authority.AttemptID).Scan(&persistedLease, &persistedPhase); err != nil {
				t.Fatal(err)
			}
			if op == "renew" && (!grant.LeaseExpiresAt.Equal(persistedLease) || !grant.PhaseDeadline.Equal(persistedPhase)) {
				t.Fatal("fresh grant disagrees with durable authority", grant, persistedLease, persistedPhase)
			}
			if op == "renew_replay" && (grant.LeaseExpiresAt.After(persistedLease) || grant.PhaseDeadline.After(persistedPhase)) {
				t.Fatal("replay exceeded current authority", grant, persistedLease, persistedPhase)
			}
			if !grant.LeaseExpiresAt.After(grant.ServerTime) || grant.LeaseExpiresAt.After(grant.ServerTime.Add(30*time.Second)) {
				t.Fatal("invalid granted lease", grant)
			}
			if op == "renew_replay" && (grant.LeaseExpiresAt.After(a.firstGrant.LeaseExpiresAt) || grant.PhaseDeadline.After(a.firstGrant.PhaseDeadline)) {
				t.Fatal("replay borrowed a later renewal's bounds", grant, a.firstGrant)
			}
		} else if !grant.LeaseExpiresAt.IsZero() || !grant.PhaseDeadline.IsZero() {
			t.Fatal("rejected renewal carried actionable bounds", grant)
		}
		if a.firstRenewal == nil {
			a.firstRenewal = &request
			a.firstGrant = grant
		}
		return grant.Decision
	case "start", "run", "exit":
		phase := map[string]string{"start": "STARTING", "run": "RUNNING", "exit": "FINALIZING"}[op]
		report := PhaseReport{Authority: a.authority, EventID: uuid.NewString(), Phase: phase}
		if op != "start" {
			report.ContainerID = strings.Repeat("a", 64)
		}
		if op == "exit" {
			zero := int32(0)
			report.ExitCode = &zero
		}
		result, err := ReportPhase(ctx, a.pool, a.id, report)
		return lifecycleErrorDecision(t, result.Decision, err)
	case "declare":
		result, err := CreateUpload(ctx, a.pool, a.id, a.upload)
		if err == nil && result.Decision == "ACCEPTED" {
			if result.Upload == nil {
				t.Fatal("accepted upload missing declaration")
			}
			a.declared = result.Upload
		}
		return lifecycleErrorDecision(t, result.Decision, err)
	case "verify":
		request := FinalizeUploadRequest{Authority: a.authority, RequestID: uuid.NewString(), UploadID: a.declared.UploadID, Object: ArtifactObject{Key: a.declared.ObjectKey, Version: "model-version", SizeBytes: 32, SHA256: a.upload.SHA256}}
		// The callback stands in for verified object metadata, not object bytes.
		// This suite tests durable lifecycle policy; real storage has independent gates.
		result, err := FinalizeUpload(ctx, a.pool, a.id, request, verifiedFixtureObject)
		if err == nil && result.Decision == "ACCEPTED" {
			if result.Artifact == nil {
				t.Fatal("accepted verification missing artifact")
			}
			a.artifact = result.Artifact
		}
		return lifecycleErrorDecision(t, result.Decision, err)
	case "complete", "ack":
		zero := int32(0)
		request := CompletionRequest{Authority: a.authority, CompletionID: uuid.NewString(), ExitCode: &zero, Stopped: true, LogsComplete: true}
		if op == "ack" {
			request.Reason = "USER_CANCELLED"
			if before.phase != "FINALIZING" {
				request.ExitCode = nil
			}
		}
		if op == "complete" && a.artifact != nil {
			request.Outputs = []CompletionOutput{{Name: "result", ArtifactID: a.artifact.ArtifactID}}
		}
		signCompletion(t, &request)
		if a.savedCompletion != nil {
			request = *a.savedCompletion
		}
		result, err := CompleteAttempt(ctx, a.pool, a.id, request)
		if err == nil && result.Decision == "ACCEPTED" && a.savedCompletion == nil {
			a.savedCompletion = &request
			a.completionState = "SUCCEEDED"
			if op == "ack" {
				a.completionState = "CANCELLED"
			}
			a.completionManifest = append([]byte(nil), result.Manifest...)
		}
		if err == nil && result.Decision == "ACCEPTED" {
			a.checkCompletion(t, result)
		}
		return lifecycleErrorDecision(t, result.Decision, err)
	}
	t.Fatal("unhandled lifecycle command", op)
	return ""
}

func (a *lifecycleAdapter) checkCompletion(t *testing.T, result CompletionResult) {
	t.Helper()
	if result.State != a.completionState || !bytes.Equal(result.Manifest, a.completionManifest) {
		t.Fatal("completion reply changed frozen state or bytes")
	}
	if a.completionState == "SUCCEEDED" {
		a.checkManifest(t, result.Manifest)
	} else if len(result.Manifest) != 0 {
		t.Fatal("cancellation reply exposed canonical manifest")
	}
}

func (a *lifecycleAdapter) checkManifest(t *testing.T, body []byte) {
	t.Helper()
	var manifest struct {
		Version   int              `json:"version"`
		Authority AttemptAuthority `json:"authority"`
		ProjectID string           `json:"projectId"`
		Spec      json.RawMessage  `json:"spec"`
		SpecHash  string           `json:"specSha256"`
		State     string           `json:"state"`
		ExitCode  *int32           `json:"exitCode"`
		Reason    string           `json:"reason"`
		Outputs   []struct {
			Name       string         `json:"name"`
			ArtifactID string         `json:"artifactId"`
			Object     ArtifactObject `json:"object"`
		} `json:"outputs"`
	}
	if err := json.Unmarshal(body, &manifest); err != nil {
		t.Fatal(err)
	}
	var submitted, returned any
	if err := json.Unmarshal(a.jobSpec, &submitted); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(manifest.Spec, &returned); err != nil {
		t.Fatal(err)
	}
	if manifest.Version != 1 || manifest.Authority != a.authority || manifest.ProjectID != a.projectID || manifest.SpecHash != a.specHash || !reflect.DeepEqual(submitted, returned) || manifest.State != a.completionState || manifest.Reason != a.savedCompletion.Reason || !reflect.DeepEqual(manifest.ExitCode, a.savedCompletion.ExitCode) {
		t.Fatal("manifest disagrees with submitted job and completion", string(body))
	}
	if a.completionState == "SUCCEEDED" {
		if len(manifest.Outputs) != 1 {
			t.Fatal("manifest omitted or added required outputs")
		}
		output := manifest.Outputs[0]
		expected := ArtifactObject{Key: a.declared.ObjectKey, Version: "model-version", SizeBytes: 32, SHA256: strings.Repeat("a", 64)}
		if output.Name != "result" || output.ArtifactID != a.artifact.ArtifactID || output.Object != expected {
			t.Fatal("manifest output differs from verified fixture", output)
		}
	} else if len(manifest.Outputs) != 0 {
		t.Fatal("cancel acknowledgement published outputs")
	}
}

func (a *lifecycleAdapter) clockGuard(t *testing.T, m lifecycleModel) {
	t.Helper()
	if !m.live() || m.expired {
		return
	}
	var live bool
	if err := a.pool.QueryRow(context.Background(), `SELECT lease_expires_at>clock_timestamp() AND phase_deadline>clock_timestamp() FROM attempts WHERE id=$1`, a.authority.AttemptID).Scan(&live); err != nil {
		t.Fatal(err)
	}
	if !live {
		t.Fatal("unmodeled wall-clock expiry; trace exceeded its issued authority")
	}
	if m.firstRenewal == "ACCEPTED" {
		var liveOriginal bool
		if err := a.pool.QueryRow(context.Background(), `SELECT $1::timestamptz>clock_timestamp() AND $2::timestamptz>clock_timestamp()`, a.firstGrant.LeaseExpiresAt, a.firstGrant.PhaseDeadline).Scan(&liveOriginal); err != nil {
			t.Fatal(err)
		}
		if !liveOriginal {
			t.Fatal("original replay bounds expired outside modeled expiry")
		}
	}
}

func (a *lifecycleAdapter) check(t *testing.T, m lifecycleModel) {
	t.Helper()
	ctx := context.Background()
	var job, phase, reservation, current, accepted string
	var cancelled bool
	var attempts, declarations, verified, completions int
	err := a.pool.QueryRow(ctx, `SELECT j.state,j.cancel_requested,COALESCE(j.current_attempt_id::text,''),COALESCE(j.accepted_attempt_id::text,''),
 COALESCE(a.state,''),COALESCE(r.state,''),
 (SELECT count(*) FROM attempts WHERE job_id=j.id),
 (SELECT count(*) FROM artifact_uploads WHERE job_id=j.id),
 (SELECT count(*) FROM artifacts f JOIN artifact_uploads u USING(upload_id) WHERE u.job_id=j.id),
 (SELECT count(*) FROM attempt_completions WHERE job_id=j.id)
 FROM jobs j LEFT JOIN attempts a ON a.job_id=j.id LEFT JOIN reservations r ON r.attempt_id=a.id WHERE j.id=$1`, a.jobID).Scan(&job, &cancelled, &current, &accepted, &phase, &reservation, &attempts, &declarations, &verified, &completions)
	if err != nil {
		t.Fatal(err)
	}
	wantAttempts, wantDeclarations, wantVerified, wantCompletions := 0, 0, 0, 0
	if m.declared {
		wantDeclarations = 1
	}
	if m.phase != "" {
		wantAttempts = 1
	}
	if m.verified {
		wantVerified = 1
	}
	if m.acknowledged {
		wantCompletions = 1
	}
	if job != m.job || phase != m.phase || reservation != m.reservation || cancelled != m.cancelled || attempts != wantAttempts || declarations != wantDeclarations || verified != wantVerified || completions != wantCompletions {
		t.Fatalf("oracle=%+v database job=%s phase=%s reservation=%s cancel=%v attempts=%d declarations=%d verified=%d completions=%d", m, job, phase, reservation, cancelled, attempts, declarations, verified, completions)
	}
	wantCurrent, wantAccepted := "", ""
	if m.live() {
		wantCurrent = a.authority.AttemptID
	}
	if m.job == "SUCCEEDED" {
		wantAccepted = a.authority.AttemptID
	}
	if current != wantCurrent || accepted != wantAccepted {
		t.Fatal("authority pointers", current, accepted, wantCurrent, wantAccepted)
	}
	var valid bool
	// Check global joins and charged capacity, including quarantine, after every
	// command. A denied probe alone cannot detect an incorrectly released charge.
	err = a.pool.QueryRow(ctx, `SELECT
 NOT EXISTS(SELECT 1 FROM attempts a JOIN jobs j ON j.id=a.job_id LEFT JOIN reservations r ON r.attempt_id=a.id
 WHERE a.state IN ('ASSIGNED','STARTING','RUNNING','FINALIZING') AND
 (j.current_attempt_id IS DISTINCT FROM a.id OR j.attempt_counter<>1 OR a.generation<>1 OR a.attempt_number<>1 OR r.state IS DISTINCT FROM 'active' OR
 (r.worker_id,r.cpu_millis,r.memory_mib,r.scratch_mib) IS DISTINCT FROM (a.worker_id,j.cpu_millis,j.memory_mib,j.scratch_mib)))
 AND NOT EXISTS(SELECT 1 FROM attempts a JOIN jobs j ON j.id=a.job_id LEFT JOIN reservations r ON r.attempt_id=a.id
 WHERE (r.worker_id,r.cpu_millis,r.memory_mib,r.scratch_mib) IS DISTINCT FROM (a.worker_id,j.cpu_millis,j.memory_mib,j.scratch_mib))
 AND NOT EXISTS(SELECT job_id FROM attempts WHERE state IN ('ASSIGNED','STARTING','RUNNING','FINALIZING') GROUP BY job_id HAVING count(*)>1)
 AND NOT EXISTS(SELECT 1 FROM jobs j LEFT JOIN attempt_completions c ON c.attempt_id=j.accepted_attempt_id
 WHERE (j.state='SUCCEEDED' AND (c.state IS DISTINCT FROM 'SUCCEEDED' OR j.accepted_manifest IS DISTINCT FROM convert_from(c.manifest_json,'UTF8')::jsonb))
 OR (j.state<>'SUCCEEDED' AND (j.accepted_attempt_id IS NOT NULL OR j.accepted_manifest IS NOT NULL)))
 AND NOT EXISTS(SELECT 1 FROM workers w LEFT JOIN reservations r ON r.worker_id=w.id AND r.state IN ('active','quarantined')
 GROUP BY w.id HAVING COALESCE(sum(r.cpu_millis),0)>w.cpu_millis OR COALESCE(sum(r.memory_mib),0)>w.memory_mib OR COALESCE(sum(r.scratch_mib),0)>w.scratch_mib OR count(r.attempt_id)>w.slots)
 AND NOT EXISTS(SELECT 1 FROM attempts WHERE job_id=NULLIF($1,'')::uuid)`, a.probeID).Scan(&valid)
	if err != nil || !valid {
		t.Fatal("global lifecycle invariant", valid, err)
	}
	var demandValid bool
	if err := a.pool.QueryRow(ctx, `SELECT cpu_millis=$2 AND memory_mib=$3 AND scratch_mib=$4 AND spec_hash=$5 AND spec=$6::jsonb AND attempt_counter=$7 FROM jobs WHERE id=$1`, a.jobID, a.demand.CPUMillis, a.demand.MemoryMiB, a.demand.ScratchMiB, a.specHash, string(a.jobSpec), wantAttempts).Scan(&demandValid); err != nil || !demandValid {
		t.Fatal("persisted job differs from submitted fixture", demandValid, err)
	}
	if m.phase != "" {
		var identityValid bool
		if err := a.pool.QueryRow(ctx, `SELECT worker_id=$2::uuid AND session_id=$3::uuid AND generation=1 AND attempt_number=1 FROM attempts WHERE id=$1 AND job_id=$4`, a.authority.AttemptID, a.id.WorkerID, a.acquisition.SessionID, a.jobID).Scan(&identityValid); err != nil || !identityValid {
			t.Fatal("persisted attempt identity", identityValid, err)
		}
	}
	if m.acknowledged {
		var savedValid bool
		if err := a.pool.QueryRow(ctx, `SELECT completion_id=$2::uuid AND payload_digest=$3 AND ($5<>'SUCCEEDED' OR manifest_json=$4) AND state=$5 AND worker_id=$6::uuid AND session_id=$7::uuid AND generation=1 FROM attempt_completions WHERE attempt_id=$1 AND job_id=$8`, a.authority.AttemptID, a.savedCompletion.CompletionID, a.savedCompletion.PayloadSHA256, a.completionManifest, a.completionState, a.id.WorkerID, a.acquisition.SessionID, a.jobID).Scan(&savedValid); err != nil || !savedValid {
			t.Fatal("durable completion identity", savedValid, err)
		}
		var body []byte
		if err := a.pool.QueryRow(ctx, "SELECT manifest_json FROM attempt_completions WHERE attempt_id=$1", a.authority.AttemptID).Scan(&body); err != nil {
			t.Fatal(err)
		}
		a.checkManifest(t, body)
	}
	if m.job == "SUCCEEDED" || m.job == "FAILED" || m.job == "CANCELLED" {
		var snapshot string
		err = a.pool.QueryRow(ctx, `SELECT jsonb_build_object('job',to_jsonb(j),'attempt',(SELECT to_jsonb(a) FROM attempts a WHERE a.job_id=j.id),'reservation',(SELECT to_jsonb(r) FROM reservations r JOIN attempts a ON a.id=r.attempt_id WHERE a.job_id=j.id),'completion',(SELECT to_jsonb(c) FROM attempt_completions c WHERE c.job_id=j.id),'uploads',(SELECT jsonb_agg(to_jsonb(u) ORDER BY u.upload_id) FROM artifact_uploads u WHERE u.job_id=j.id),'artifacts',(SELECT jsonb_agg(to_jsonb(f) ORDER BY f.id) FROM artifacts f JOIN artifact_uploads u USING(upload_id) WHERE u.job_id=j.id))::text FROM jobs j WHERE j.id=$1`, a.jobID).Scan(&snapshot)
		if err != nil {
			t.Fatal(err)
		}
		if a.terminalSnapshot != "" && snapshot != a.terminalSnapshot {
			t.Fatal("terminal identity or canonical evidence changed")
		}
		a.terminalSnapshot = snapshot
	}
	a.clockGuard(t, m)
}

func TestGeneratedLifecycleInterleavings(t *testing.T) {
	edges := map[string]int{}
	for seed := int64(0); seed < 32; seed++ {
		t.Run(fmt.Sprintf("seed_%02d", seed), func(t *testing.T) {
			a := newLifecycleAdapter(t)
			m := lifecycleModel{job: "QUEUED"}
			a.check(t, m)
			trace := lifecycleTrace(seed)
			for step, op := range trace {
				next, want := m.step(op)
				t.Run(fmt.Sprintf("step_%02d_%s", step, op), func(t *testing.T) {
					t.Logf("seed=%d trace=%v before=%+v expected=%s", seed, trace, m, want)
					a.clockGuard(t, m)
					var lease, phase time.Time
					if m.phase != "" {
						if err := a.pool.QueryRow(context.Background(), "SELECT lease_expires_at,phase_deadline FROM attempts WHERE id=$1", a.authority.AttemptID).Scan(&lease, &phase); err != nil {
							t.Fatal(err)
						}
					}
					if got := a.execute(t, m, op, want); got != want {
						t.Fatalf("decision=%s expected=%s", got, want)
					}
					if m.phase != "" {
						var afterLease, afterPhase time.Time
						if err := a.pool.QueryRow(context.Background(), "SELECT lease_expires_at,phase_deadline FROM attempts WHERE id=$1", a.authority.AttemptID).Scan(&afterLease, &afterPhase); err != nil {
							t.Fatal(err)
						}
						if op != "expire" && !(op == "renew" && want == "ACCEPTED") && !afterLease.Equal(lease) {
							t.Fatal("non-renewal changed issued lease", lease, afterLease)
						}
						if op == "renew" && want == "ACCEPTED" && !afterLease.After(lease) {
							t.Fatal("fresh renewal did not advance current lease")
						}
						if next.phase == m.phase && !afterPhase.Equal(phase) {
							t.Fatal("unchanged phase restarted deadline")
						}
					}
					a.check(t, next)
				})
				if t.Failed() {
					t.FailNow()
				}
				edges[m.phase+"/"+op+"/"+want]++
				if m.expired {
					edges[m.phase+"/"+op+"/"+want+"/expired"]++
				}
				m = next
			}
		})
	}
	// Prefixes guarantee these edges; random tails broaden ordering without
	// allowing a lucky seed to silently replace an essential contract boundary.
	for _, edge := range []string{
		"ASSIGNED/probe/NO_ASSIGNMENT", "ASSIGNED/disconnect/CONTEXT_CANCELLED", "ASSIGNED/renew_replay/ACCEPTED",
		"ASSIGNED/renew/FENCED", "FINALIZING/complete/FENCED", "FINALIZING/complete/STOP_REQUESTED",
		"SUCCEEDED/cancel/OK", "STARTING/run/STOP_REQUESTED", "STARTING/run/FENCED",
		"RUNNING/exit/STOP_REQUESTED", "RUNNING/exit/FENCED", "FINALIZING/declare/STOP_REQUESTED",
		"FINALIZING/declare/FENCED", "FINALIZING/verify/STOP_REQUESTED", "FINALIZING/verify/FENCED",
		"SUCCEEDED/wait_expired/WAITED", "SUCCEEDED/complete/ACCEPTED/expired", "ASSIGNED/ack/FENCED", "FINALIZING/complete/ACCEPTED", "/assign/NO_WORK",
	} {
		if edges[edge] == 0 {
			t.Error("missing required edge", edge)
		}
	}
	t.Logf("32 reproducible seeds, 768 commands, %d distinct phase/command/decision edges", len(edges))
}
