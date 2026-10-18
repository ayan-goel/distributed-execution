//go:build integration

package store

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestProjectTokenPermissionsAndRevocation(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO projects(name,cpu_quota,memory_quota_mib,concurrency_quota) VALUES ('research',4000,8192,4),('other',4000,8192,4)"); err != nil {
		t.Fatal(err)
	}
	for _, role := range []Role{RoleRead, RoleSubmit, RoleOperator} {
		token, id, err := IssueToken(ctx, pool, "research", role)
		if err != nil {
			t.Fatal(err)
		}
		if len(token) != 47 || !strings.HasPrefix(token, "dsp_") {
			t.Fatal("unexpected token format")
		}
		p, err := Authenticate(ctx, pool, token)
		if err != nil || p.Project != "research" || p.TokenID != id || p.Role != role {
			t.Fatal("wrong token identity", err)
		}
		if !p.Allows(RoleRead) || p.Allows(RoleOperator) != (role == RoleOperator) || p.Allows(RoleSubmit) != (role != RoleRead) || p.Allows(Role("unknown")) {
			t.Fatal("incorrect permissions")
		}
		var hash []byte
		if err := pool.QueryRow(ctx, "SELECT token_hash FROM api_tokens WHERE id=$1", id).Scan(&hash); err != nil || len(hash) != 32 || string(hash) == token {
			t.Fatal("token storage must contain only a hash", err)
		}
		if err := RevokeToken(ctx, pool, "other", id); !errors.Is(err, ErrNotFound) {
			t.Fatal("cross-project revocation accepted", err)
		}
		if err := RevokeToken(ctx, pool, "research", id); err != nil {
			t.Fatal(err)
		}
		if err := RevokeToken(ctx, pool, "research", id); err != nil {
			t.Fatal("repeated revocation failed", err)
		}
		if _, err := Authenticate(ctx, pool, token); !errors.Is(err, ErrUnauthorized) {
			t.Fatal("revoked token accepted", err)
		}
	}
	for _, token := range []string{"", "wrong", "dsp_" + strings.Repeat("a", 43)} {
		if _, err := Authenticate(ctx, pool, token); !errors.Is(err, ErrUnauthorized) {
			t.Fatal("invalid token accepted", err)
		}
	}
	if _, _, err := IssueToken(ctx, pool, "research", Role("admin")); !errors.Is(err, ErrInvalid) {
		t.Fatal("unsupported role accepted", err)
	}
	var events int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM audit_events").Scan(&events); err != nil || events != 6 {
		t.Fatal("expected one issuance and revocation event per token", events, err)
	}
}

func TestProjectTokenChangesRollBackIfAuditCannotBeWritten(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO projects(name,cpu_quota,memory_quota_mib,concurrency_quota) VALUES ('research',4000,8192,4)"); err != nil {
		t.Fatal(err)
	}
	token, id, err := IssueToken(ctx, pool, "research", RoleSubmit)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `CREATE FUNCTION reject_token_audit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'injected audit failure'; END $$;
		CREATE TRIGGER reject_token_audit BEFORE INSERT ON audit_events FOR EACH ROW EXECUTE FUNCTION reject_token_audit()`); err != nil {
		t.Fatal(err)
	}
	if raw, created, err := IssueToken(ctx, pool, "research", RoleSubmit); err == nil || raw != "" || created != "" {
		t.Fatal("failed audit published a new token or identity")
	}
	if err := RevokeToken(ctx, pool, "research", id); err == nil {
		t.Fatal("revocation ignored audit failure")
	}
	if p, err := Authenticate(ctx, pool, token); err != nil || p.TokenID != id {
		t.Fatal("failed revocation changed authentication", err)
	}
	var tokens, audits int
	if err := pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM api_tokens),(SELECT count(*) FROM audit_events)").Scan(&tokens, &audits); err != nil || tokens != 1 || audits != 1 {
		t.Fatal("failed audit leaked issuance or revocation writes", tokens, audits, err)
	}
	if _, err := pool.Exec(ctx, "DROP TRIGGER reject_token_audit ON audit_events"); err != nil {
		t.Fatal(err)
	}
	if err := RevokeToken(ctx, pool, "research", id); err != nil {
		t.Fatal("revocation did not recover", err)
	}
	if _, err := Authenticate(ctx, pool, token); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("committed revocation was not enforced", err)
	}
}

func TestDisabledProjectRejectsTokens(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO projects(name,cpu_quota,memory_quota_mib,concurrency_quota) VALUES ('research',4000,8192,4)"); err != nil {
		t.Fatal(err)
	}
	token, _, err := IssueToken(ctx, pool, "research", RoleSubmit)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE projects SET enabled=false WHERE name='research'"); err != nil {
		t.Fatal(err)
	}
	if _, err := Authenticate(ctx, pool, token); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("disabled project authenticated", err)
	}
	if _, _, err := IssueToken(ctx, pool, "research", RoleRead); !errors.Is(err, ErrDisabled) {
		t.Fatal("issued token for disabled project", err)
	}
}
