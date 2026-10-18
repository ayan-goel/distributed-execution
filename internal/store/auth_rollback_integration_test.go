//go:build integration

package store

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/spec"
	"github.com/jackc/pgx/v5/pgxpool"
)

func tokenRollbackFixture(t *testing.T) (*pgxpool.Pool, Principal, string) {
	t.Helper()
	pool, worker, registration := readyAcquisitionWorker(t)
	job := queueAcquisitionJob(t, pool, func(job *spec.Job) { job.Spec.Priority = 2 })
	acquireSchedulerJob(t, pool, worker, registration.SessionID, job.ID)
	queueAcquisitionJob(t, pool, nil)
	addSchedulerProject(t, pool, worker)
	ctx := context.Background()
	for _, pair := range []struct {
		project string
		role    Role
	}{{"research", RoleOperator}, {"second", RoleSubmit}} {
		if _, _, err := IssueToken(ctx, pool, pair.project, pair.role); err != nil {
			t.Fatal("unrelated token fixture", err)
		}
	}
	raw, _, err := IssueToken(ctx, pool, "research", RoleSubmit)
	if err != nil {
		t.Fatal(err)
	}
	p, err := Authenticate(ctx, pool, raw)
	if err != nil || p.Project != "research" || p.Role != RoleSubmit {
		t.Fatal("token identity fixture", err)
	}
	return pool, p, raw
}

func assertTokenRollbackPrefix(t *testing.T, before string, rows fencingRollbackRows, p Principal, revoke, audited bool, raw string, started, finished time.Time) string {
	t.Helper()
	expected := decodeFencingRows(t, []byte(before))
	id, action := p.TokenID, "TOKEN_REVOKED"
	if revoke {
		row := fencingIDRow(t, rows, "api_tokens", "id", id)
		fencingTime(t, row["revoked_at"], started, finished)
		fencingIDRow(t, expected, "api_tokens", "id", id)["revoked_at"] = row["revoked_at"]
	} else {
		action = "TOKEN_CREATED"
		known := map[string]bool{}
		for _, row := range expected["api_tokens"] {
			known[row["id"].(string)] = true
		}
		row := fencingRow(t, rows, "api_tokens", func(r map[string]any) bool { return !known[r["id"].(string)] })
		id = row["id"].(string)
		hash, ok := row["token_hash"].(string)
		if !canonicalUUID(id) || !ok || !strings.HasPrefix(hash, `\x`) || !hashPattern.MatchString(strings.TrimPrefix(hash, `\x`)) {
			t.Fatal("token write lacks canonical UUID or SHA-256 digest")
		}
		for _, old := range expected["api_tokens"] {
			if old["token_hash"] == hash {
				t.Fatal("token creation reused another credential's digest")
			}
		}
		// The failed creation intentionally returns no bearer secret. After recovery,
		// independently hash the returned secret and bind it to the one stored row.
		if raw != "" {
			if len(raw) != 47 || !strings.HasPrefix(raw, "dsp_") || hash != fmt.Sprintf(`\x%x`, sha256.Sum256([]byte(raw))) {
				t.Fatal("returned token does not match its durable digest")
			}
		}
		fencingTime(t, row["created_at"], started, finished)
		expected["api_tokens"] = append(expected["api_tokens"], map[string]any{"id": id, "project_id": p.ProjectID, "role": "submit", "token_hash": hash, "created_at": row["created_at"], "revoked_at": nil})
	}
	if audited {
		row := fencingRow(t, rows, "audit_events", func(r map[string]any) bool { return r["token_id"] == id && r["action"] == action })
		var prior int64
		for _, event := range expected["audit_events"] {
			prior = max(prior, fencingInt(t, event["id"]))
		}
		// Audit sequences are not transactional; preserve history and require a fresh
		// identity without assuming rollback restores the next sequence value.
		if fencingInt(t, row["id"]) <= prior {
			t.Fatal("token action reused an older audit identity")
		}
		fencingTime(t, row["created_at"], started, finished)
		expected["audit_events"] = append(expected["audit_events"], map[string]any{"id": row["id"], "project_id": p.ProjectID, "token_id": id, "action": action, "created_at": row["created_at"]})
	}
	assertUploadRowsEqual(t, expected, rows)
	return id
}

func TestTokenChangesRollBackEachWriteAndDeferredCommit(t *testing.T) {
	for _, revoke := range []bool{false, true} {
		for index, name := range []string{"token", "audit", "commit"} {
			t.Run(fmt.Sprintf("revoke_%t/%s", revoke, name), func(t *testing.T) {
				pool, p, existing := tokenRollbackFixture(t)
				ctx := context.Background()
				boundary := uploadRollbackBoundary{name: name, table: "api_tokens", operation: "INSERT", predicate: fmt.Sprintf("NEW.project_id='%s'::uuid AND NEW.role='submit'", p.ProjectID), deferred: name == "commit"}
				action := "TOKEN_CREATED"
				if revoke {
					boundary.operation, boundary.predicate = "UPDATE", fmt.Sprintf("NEW.id='%s'::uuid", p.TokenID)
					action = "TOKEN_REVOKED"
				}
				if name == "audit" {
					boundary.table, boundary.operation = "audit_events", "INSERT"
					boundary.predicate = fmt.Sprintf("NEW.project_id='%s'::uuid AND NEW.action='%s'", p.ProjectID, action)
				}
				remove := installUploadRollbackFault(t, pool, boundary)
				before := rollbackRows(t, pool)
				started := datasetRollbackClock(t, pool)
				var err error
				if revoke {
					err = RevokeToken(ctx, pool, "research", p.TokenID)
				} else {
					var raw, id string
					raw, id, err = IssueToken(ctx, pool, "research", RoleSubmit)
					if raw != "" || id != "" {
						t.Fatal("failed token creation exposed a bearer secret or identity")
					}
				}
				finished := datasetRollbackClock(t, pool)
				pending := datasetRollbackPending(t, err, boundary)
				assertTokenRollbackPrefix(t, before, pending, p, revoke, index >= 1, "", started, finished)
				if rollbackRows(t, pool) != before {
					t.Fatal("failed token action changed credentials, audits or work authority")
				}
				if current, err := Authenticate(ctx, pool, existing); err != nil || current != p {
					t.Fatal("failed token action altered existing authorization", err)
				}
				remove()
				started = datasetRollbackClock(t, pool)
				var raw, id string
				if revoke {
					err = RevokeToken(ctx, pool, "research", p.TokenID)
				} else {
					raw, id, err = IssueToken(ctx, pool, "research", RoleSubmit)
				}
				finished = datasetRollbackClock(t, pool)
				if err != nil {
					t.Fatal("token action did not recover", err)
				}
				committed := rollbackRows(t, pool)
				storedID := assertTokenRollbackPrefix(t, before, decodeFencingRows(t, []byte(committed)), p, revoke, true, raw, started, finished)
				if revoke {
					if principal, err := Authenticate(ctx, pool, existing); !errors.Is(err, ErrUnauthorized) || principal != (Principal{}) {
						t.Fatal("committed revocation exposed authorization", err)
					}
					if err := RevokeToken(ctx, pool, "research", p.TokenID); err != nil || rollbackRows(t, pool) != committed {
						t.Fatal("repeated revocation changed clocks or audit history", err)
					}
				} else {
					want := Principal{ProjectID: p.ProjectID, Project: "research", TokenID: storedID, Role: RoleSubmit}
					if id != storedID || raw == "" {
						t.Fatal("creation recovery lost committed credential identity")
					}
					if principal, err := Authenticate(ctx, pool, raw); err != nil || principal != want || rollbackRows(t, pool) != committed {
						t.Fatal("created credential did not authenticate exact committed scope", err)
					}
				}
			})
		}
	}
}
