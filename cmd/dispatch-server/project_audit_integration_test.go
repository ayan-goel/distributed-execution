//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestProjectCreateAuditsProvisioningAndPreservesOutputContract(t *testing.T) {
	configureServerTestDatabase(t)
	ctx := context.Background()
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	args := []string{"project", "create", "--name", "audited-project", "--cpu-millis", "2500", "--memory-mib", "4096", "--concurrency", "3"}
	var out bytes.Buffer
	if err := run(ctx, args, &out); err != nil {
		t.Fatal(err)
	}
	var result map[string]string
	if err := json.Unmarshal(out.Bytes(), &result); err != nil || len(result) != 2 || result["id"] == "" || result["name"] != "audited-project" {
		t.Fatal("changed provisioning output", err, result)
	}
	var cpu, memory int64
	var concurrency, audits, allAudits int
	if err := pool.QueryRow(ctx, `SELECT cpu_quota,memory_quota_mib,concurrency_quota,
		(SELECT count(*) FROM audit_events WHERE project_id=p.id AND action='PROJECT_CREATED' AND token_id IS NULL),
		(SELECT count(*) FROM audit_events WHERE project_id=p.id)
		FROM projects p WHERE id=$1`, result["id"]).Scan(&cpu, &memory, &concurrency, &audits, &allAudits); err != nil || cpu != 2500 || memory != 4096 || concurrency != 3 || audits != 1 || allAudits != 1 {
		t.Fatal("project and its single operator audit did not commit", cpu, memory, concurrency, audits, allAudits, err)
	}
	out.Reset()
	if err := run(ctx, args, &out); err == nil || out.Len() != 0 {
		t.Fatal("duplicate project creation changed its error contract", err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM audit_events WHERE project_id=$1", result["id"]).Scan(&audits); err != nil || audits != 1 {
		t.Fatal("failed duplicate produced an audit", audits, err)
	}
	// A broken output stream occurs after the database statement commits. Keep
	// the real provisioning/audit evidence rather than pretending it rolled back.
	wanted := errors.New("output unavailable")
	if err := run(ctx, []string{"project", "create", "--name", "lost-output"}, retentionFailWriter{wanted}); !errors.Is(err, wanted) {
		t.Fatal("output failure was not propagated", err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM projects p JOIN audit_events a ON a.project_id=p.id WHERE p.name='lost-output' AND a.action='PROJECT_CREATED'`).Scan(&audits); err != nil || audits != 1 {
		t.Fatal("lost output erased committed provisioning evidence", audits, err)
	}
}

func TestProjectCreateRollsBackIfItsAuditCannotBeWritten(t *testing.T) {
	configureServerTestDatabase(t)
	ctx := context.Background()
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, `CREATE FUNCTION reject_project_audit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN IF NEW.action='PROJECT_CREATED' THEN RAISE EXCEPTION 'private audit storage failure'; END IF; RETURN NEW; END $$;
		CREATE TRIGGER reject_project_audit BEFORE INSERT ON audit_events FOR EACH ROW EXECUTE FUNCTION reject_project_audit()`); err != nil {
		t.Fatal(err)
	}
	args := []string{"project", "create", "--name", "blocked-audit"}
	var out bytes.Buffer
	err = run(ctx, args, &out)
	if err == nil || out.Len() != 0 || strings.Contains(err.Error(), "private audit") {
		t.Fatal("audit failure did not stop/redact provisioning", err, out.String())
	}
	var projects, audits int
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM projects WHERE name='blocked-audit'),(SELECT count(*) FROM audit_events a JOIN projects p ON p.id=a.project_id WHERE p.name='blocked-audit')`).Scan(&projects, &audits); err != nil || projects != 0 || audits != 0 {
		t.Fatal("audit failure left a partially provisioned project", projects, audits, err)
	}
	if _, err := pool.Exec(ctx, "DROP TRIGGER reject_project_audit ON audit_events"); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := run(ctx, args, &out); err != nil {
		t.Fatal("provisioning did not recover", err)
	}
}
