//go:build integration

package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/jackc/pgx/v5/pgxpool"
)

func workerAdminRollbackFixture(t *testing.T) (*pgxpool.Pool, WorkerIdentity) {
	t.Helper()
	pool, id, registration := readyAcquisitionWorker(t)
	job := queueAcquisitionJob(t, pool, nil)
	acquireSchedulerJob(t, pool, id, registration.SessionID, job.ID)
	queueAcquisitionJob(t, pool, nil)
	addSchedulerProject(t, pool, id)
	other := workerProvision()
	other.Name, other.CertificateSHA256, other.Projects = "unrelated-linux", sha256.Sum256([]byte("unrelated public certificate")), []string{"second"}
	if _, err := ProvisionWorker(context.Background(), pool, other); err != nil {
		t.Fatal("unrelated worker credential fixture", err)
	}
	if _, _, err := IssueToken(context.Background(), pool, "research", RoleOperator); err != nil {
		t.Fatal(err)
	}
	return pool, id
}

func appendWorkerRollbackAudit(t *testing.T, expected, rows fencingRollbackRows, worker string, credential any, action string, started, finished time.Time) {
	t.Helper()
	event := fencingRow(t, rows, "worker_audit_events", func(row map[string]any) bool { return row["worker_id"] == worker && row["action"] == action })
	var previous int64
	for _, row := range expected["worker_audit_events"] {
		previous = max(previous, fencingInt(t, row["id"]))
	}
	// Rollback does not restore identity sequences. Fresh audit identity and exact
	// preservation of existing rows matter; contiguous numbering does not.
	if fencingInt(t, event["id"]) <= previous {
		t.Fatal("worker administration reused an existing audit identity")
	}
	fencingTime(t, event["created_at"], started, finished)
	expected["worker_audit_events"] = append(expected["worker_audit_events"], map[string]any{"id": event["id"], "worker_id": worker, "credential_id": credential, "action": action, "created_at": event["created_at"]})
}

func assertWorkerProvisionPrefix(t *testing.T, before string, rows fencingRollbackRows, request WorkerProvision, projects []string, step int, started, finished time.Time) WorkerIdentity {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	host := fencingRow(t, rows, "workers", func(row map[string]any) bool { return row["name"] == request.Name })
	id := WorkerIdentity{WorkerID: host["id"].(string)}
	if !canonicalUUID(id.WorkerID) {
		t.Fatal("provisioning lacks a server-allocated host UUID")
	}
	fencingTime(t, host["created_at"], started, finished)
	expected["workers"] = append(expected["workers"], map[string]any{"id": id.WorkerID, "name": request.Name, "state": "REGISTERING", "labels": request.Labels, "capabilities": map[string]any{}, "cpu_millis": request.Resources.CPUMillis, "memory_mib": request.Resources.MemoryMiB, "scratch_mib": request.Resources.ScratchMiB, "slots": request.Slots, "current_session_id": nil, "drain_requested": false, "last_heartbeat_at": nil, "created_at": host["created_at"], "runtime_healthy": false, "disk_pressure": false, "reconciliation_complete": false})
	if step >= 1 {
		expected["worker_authorizations"] = append(expected["worker_authorizations"], map[string]any{"worker_id": id.WorkerID, "cpu_limit": request.Resources.CPUMillis, "memory_limit_mib": request.Resources.MemoryMiB, "scratch_limit_mib": request.Resources.ScratchMiB, "slot_limit": request.Slots, "labels": request.Labels})
	}
	if step >= 2 {
		credential := fencingIDRow(t, rows, "worker_credentials", "worker_id", id.WorkerID)
		id.CredentialID = credential["id"].(string)
		if !canonicalUUID(id.CredentialID) {
			t.Fatal("provisioning lacks a server-allocated credential UUID")
		}
		fencingTime(t, credential["created_at"], started, finished)
		expected["worker_credentials"] = append(expected["worker_credentials"], map[string]any{"id": id.CredentialID, "worker_id": id.WorkerID, "certificate_sha256": fmt.Sprintf(`\x%x`, request.CertificateSHA256), "created_at": credential["created_at"], "revoked_at": nil})
	}
	for index, project := range projects {
		if step >= 3+index {
			expected["worker_projects"] = append(expected["worker_projects"], map[string]any{"worker_id": id.WorkerID, "project_id": project})
		}
	}
	if step >= 5 {
		appendWorkerRollbackAudit(t, expected, rows, id.WorkerID, id.CredentialID, "WORKER_PROVISIONED", started, finished)
	}
	assertUploadRowsEqual(t, expected, rows)
	return id
}

func TestWorkerProvisionRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for index, name := range []string{"host", "authorization", "credential", "research_binding", "second_binding", "audit", "commit"} {
		t.Run(name, func(t *testing.T) {
			pool, _ := workerAdminRollbackFixture(t)
			ctx := context.Background()
			request := WorkerProvision{Name: "rollback-linux", CertificateSHA256: sha256.Sum256([]byte("rollback public certificate")), Resources: spec.Resources{CPUMillis: 6000, MemoryMiB: 12288, ScratchMiB: 24576}, Slots: 3, Projects: []string{"second", "research"}, Labels: map[string]string{"os": "linux", "architecture": "arm64", "role": "batch"}}
			// Keep independent expectation storage before passing mutable labels and
			// project names to production; request mutation cannot rewrite the oracle.
			expectedRequest := request
			expectedRequest.Labels, expectedRequest.Projects = maps.Clone(request.Labels), slices.Clone(request.Projects)
			var research string
			if err := pool.QueryRow(ctx, "SELECT id::text FROM projects WHERE name='research'").Scan(&research); err != nil {
				t.Fatal(err)
			}
			projects := []string{research, lastSchedulerProject}
			boundary := uploadRollbackBoundary{name: name, table: "workers", operation: "INSERT", predicate: "NEW.name='rollback-linux'", deferred: name == "commit"}
			switch name {
			case "authorization":
				boundary.table, boundary.predicate = "worker_authorizations", "NEW.worker_id=(SELECT id FROM workers WHERE name='rollback-linux')"
			case "credential":
				boundary.table, boundary.predicate = "worker_credentials", fmt.Sprintf("NEW.certificate_sha256=decode('%x','hex')", request.CertificateSHA256)
			case "research_binding", "second_binding":
				boundary.table = "worker_projects"
				boundary.predicate = fmt.Sprintf("NEW.worker_id=(SELECT id FROM workers WHERE name='rollback-linux') AND NEW.project_id='%s'::uuid", projects[index-3])
			case "audit":
				boundary.table, boundary.predicate = "worker_audit_events", "NEW.action='WORKER_PROVISIONED' AND NEW.worker_id=(SELECT id FROM workers WHERE name='rollback-linux')"
			}
			remove := installUploadRollbackFault(t, pool, boundary)
			before := rollbackRows(t, pool)
			started := datasetRollbackClock(t, pool)
			result, err := ProvisionWorker(ctx, pool, request)
			finished := datasetRollbackClock(t, pool)
			if result != (WorkerIdentity{}) {
				t.Fatal("failed provision exposed a host or credential identity")
			}
			pending := datasetRollbackPending(t, err, boundary)
			assertWorkerProvisionPrefix(t, before, pending, expectedRequest, projects, index, started, finished)
			if rollbackRows(t, pool) != before {
				t.Fatal("failed provision changed hosts, permissions, credentials or existing work")
			}
			if id, err := AuthenticateWorker(ctx, pool, expectedRequest.CertificateSHA256); !errors.Is(err, ErrUnauthorized) || id != (WorkerIdentity{}) {
				t.Fatal("rolled-back worker credential authenticated", err)
			}
			remove()
			started = datasetRollbackClock(t, pool)
			result, err = ProvisionWorker(ctx, pool, request)
			finished = datasetRollbackClock(t, pool)
			committed := rollbackRows(t, pool)
			want := assertWorkerProvisionPrefix(t, before, decodeFencingRows(t, []byte(committed)), expectedRequest, projects, 6, started, finished)
			if err != nil || result != want {
				t.Fatal("provision recovery lost exact identity or configuration", result, err)
			}
			if id, err := AuthenticateWorker(ctx, pool, expectedRequest.CertificateSHA256); err != nil || id != want || rollbackRows(t, pool) != committed {
				t.Fatal("provisioned certificate lookup lost committed scope", id, err)
			}
			if duplicate, err := ProvisionWorker(ctx, pool, request); !errors.Is(err, ErrConflict) || duplicate != (WorkerIdentity{}) || rollbackRows(t, pool) != committed {
				t.Fatal("duplicate certificate exposed identity or left a partial host", duplicate, err)
			}
		})
	}
}

func assertWorkerRevocationPrefix(t *testing.T, before string, rows fencingRollbackRows, id WorkerIdentity, audit bool, started, finished time.Time) {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	credential := fencingIDRow(t, rows, "worker_credentials", "id", id.CredentialID)
	fencingTime(t, credential["revoked_at"], started, finished)
	fencingIDRow(t, expected, "worker_credentials", "id", id.CredentialID)["revoked_at"] = credential["revoked_at"]
	if audit {
		appendWorkerRollbackAudit(t, expected, rows, id.WorkerID, id.CredentialID, "WORKER_CREDENTIAL_REVOKED", started, finished)
	}
	assertUploadRowsEqual(t, expected, rows)
}

func TestWorkerCredentialRevocationRollsBackEachWriteAndDeferredCommit(t *testing.T) {
	for index, name := range []string{"credential", "audit", "commit"} {
		t.Run(name, func(t *testing.T) {
			pool, id := workerAdminRollbackFixture(t)
			ctx := context.Background()
			fingerprint := workerProvision().CertificateSHA256
			boundary := uploadRollbackBoundary{name: name, table: "worker_credentials", operation: "UPDATE", predicate: fmt.Sprintf("NEW.id='%s'::uuid", id.CredentialID), deferred: name == "commit"}
			if name == "audit" {
				boundary.table, boundary.operation, boundary.predicate = "worker_audit_events", "INSERT", fmt.Sprintf("NEW.worker_id='%s'::uuid AND NEW.action='WORKER_CREDENTIAL_REVOKED'", id.WorkerID)
			}
			remove := installUploadRollbackFault(t, pool, boundary)
			before := rollbackRows(t, pool)
			started := datasetRollbackClock(t, pool)
			err := RevokeWorkerCredential(ctx, pool, id.WorkerID, id.CredentialID)
			finished := datasetRollbackClock(t, pool)
			pending := datasetRollbackPending(t, err, boundary)
			assertWorkerRevocationPrefix(t, before, pending, id, index >= 1, started, finished)
			if rollbackRows(t, pool) != before {
				t.Fatal("failed credential revocation changed host or execution authority")
			}
			if current, err := AuthenticateWorker(ctx, pool, fingerprint); err != nil || current != id {
				t.Fatal("failed revocation removed certificate lookup", current, err)
			}
			remove()
			started = datasetRollbackClock(t, pool)
			err = RevokeWorkerCredential(ctx, pool, id.WorkerID, id.CredentialID)
			finished = datasetRollbackClock(t, pool)
			if err != nil {
				t.Fatal("credential revocation did not recover", err)
			}
			committed := rollbackRows(t, pool)
			assertWorkerRevocationPrefix(t, before, decodeFencingRows(t, []byte(committed)), id, true, started, finished)
			if current, err := AuthenticateWorker(ctx, pool, fingerprint); !errors.Is(err, ErrUnauthorized) || current != (WorkerIdentity{}) {
				t.Fatal("revoked certificate exposed authenticated identity", current, err)
			}
			if err := RevokeWorkerCredential(ctx, pool, id.WorkerID, id.CredentialID); err != nil || rollbackRows(t, pool) != committed {
				t.Fatal("repeated revocation changed audit, clocks or execution authority", err)
			}
		})
	}
}
