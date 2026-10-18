//go:build integration

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type uploadRollbackBoundary struct {
	name, table, operation, predicate string
	deferred                          bool
}

func installUploadRollbackFault(t *testing.T, pool *pgxpool.Pool, b uploadRollbackBoundary) func() {
	t.Helper()
	ctx := context.Background()
	var schema string
	if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	// INVARIANT: deliberate failures and dynamic snapshots stay in this test schema.
	// Quoted catalog identifiers prevent table names from becoming executable SQL.
	if !strings.HasPrefix(schema, "test_") || schema != pool.Config().ConnConfig.RuntimeParams["search_path"] {
		t.Fatal("refusing upload fault outside isolated fixture")
	}
	body := `CREATE FUNCTION fixture_upload_rollback() RETURNS trigger LANGUAGE plpgsql AS $$
 DECLARE captured jsonb := '{}'::jsonb; entry record; body jsonb;
 BEGIN IF ` + b.predicate + ` THEN
 FOR entry IN SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname=current_schema() ORDER BY tablename LOOP
 EXECUTE format('SELECT COALESCE(jsonb_agg(to_jsonb(r) ORDER BY to_jsonb(r)::text),''[]''::jsonb) FROM %I.%I r',current_schema(),entry.tablename) INTO body;
 captured := captured || jsonb_build_object(entry.tablename,body);
 END LOOP;
 RAISE EXCEPTION 'fixture upload rollback' USING ERRCODE='PZ011',DETAIL=json_build_object('table',TG_TABLE_NAME,'operation',TG_OP,'pending',captured)::text;
 END IF; RETURN NEW; END $$`
	if _, err := pool.Exec(ctx, body); err != nil {
		t.Fatal(err)
	}
	trigger := "CREATE TRIGGER fixture_upload_rollback AFTER " + b.operation + " ON " + b.table + " FOR EACH ROW EXECUTE FUNCTION fixture_upload_rollback()"
	if b.deferred {
		trigger = "CREATE CONSTRAINT TRIGGER fixture_upload_rollback AFTER " + b.operation + " ON " + b.table + " DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fixture_upload_rollback()"
	}
	if _, err := pool.Exec(ctx, trigger); err != nil {
		t.Fatal(err)
	}
	removed := false
	remove := func() {
		t.Helper()
		if removed {
			return
		}
		if _, err := pool.Exec(context.Background(), "DROP TRIGGER fixture_upload_rollback ON "+b.table); err != nil {
			t.Fatal(err)
		}
		removed = true
	}
	t.Cleanup(remove)
	return remove
}

func assertUploadRowsEqual(t *testing.T, expected, actual fencingRollbackRows) {
	t.Helper()
	canonical := func(rows fencingRollbackRows) map[string][]string {
		tables := map[string][]string{}
		for table, records := range rows {
			encoded := make([]string, 0, len(records))
			for _, record := range records {
				body, err := json.Marshal(record)
				if err != nil {
					t.Fatal(err)
				}
				encoded = append(encoded, string(body))
			}
			slices.Sort(encoded)
			tables[table] = encoded
		}
		return tables
	}
	want, got := canonical(expected), canonical(actual)
	if !reflect.DeepEqual(want, got) {
		for table, rows := range want {
			if !reflect.DeepEqual(rows, got[table]) {
				t.Fatalf("upload changed unexpected %s rows\nwant %v\ngot %v", table, rows, got[table])
			}
		}
		t.Fatal("upload changed application table inventory")
	}
}

func TestMultipartPartRollsBackInsertAndDeferredCommit(t *testing.T) {
	for _, deferred := range []bool{false, true} {
		name := "insert"
		if deferred {
			name = "commit"
		}
		t.Run(name, func(t *testing.T) {
			pool, id, r := uploadFixture(t)
			ctx := context.Background()
			r.SizeBytes, r.PartSizeBytes, r.PartCount = MinUploadPartBytes+3, MinUploadPartBytes, 2
			bound, err := BindMultipartUpload(ctx, pool, id, r, "fixture-backend")
			if err != nil || bound.Upload == nil {
				t.Fatal(bound, err)
			}
			first := MultipartPartRequest{Authority: r.Authority, UploadID: bound.Upload.UploadID, Number: 1, SHA256: r.SHA256}
			if result, err := PrepareMultipartPart(ctx, pool, id, first); err != nil || result.Upload == nil {
				t.Fatal(result, err)
			}
			other := r
			other.RequestID = uuid.NewString()
			unrelated, err := BindMultipartUpload(ctx, pool, id, other, "unrelated-backend")
			if err != nil || unrelated.Upload == nil {
				t.Fatal(unrelated, err)
			}
			if _, err := PrepareMultipartPart(ctx, pool, id, MultipartPartRequest{Authority: r.Authority, UploadID: unrelated.Upload.UploadID, Number: 2, SHA256: strings.Repeat("c", 64)}); err != nil {
				t.Fatal(err)
			}
			request := MultipartPartRequest{Authority: r.Authority, UploadID: bound.Upload.UploadID, Number: 2, SHA256: strings.Repeat("b", 64)}
			boundary := uploadRollbackBoundary{name: name, table: "artifact_upload_parts", operation: "INSERT", predicate: fmt.Sprintf("NEW.upload_id='%s'::uuid AND NEW.part_number=2", request.UploadID), deferred: deferred}
			remove := installUploadRollbackFault(t, pool, boundary)
			before := rollbackRows(t, pool)
			clock := func() time.Time {
				var now time.Time
				if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
					t.Fatal(err)
				}
				return now
			}
			check := func(rows fencingRollbackRows, started, finished time.Time) {
				expected := decodeFencingRows(t, []byte(before))
				part := fencingRow(t, rows, "artifact_upload_parts", func(row map[string]any) bool {
					return row["upload_id"] == request.UploadID && fencingInt(t, row["part_number"]) == 2
				})
				fencingTime(t, part["created_at"], started, finished)
				expected["artifact_upload_parts"] = append(expected["artifact_upload_parts"], map[string]any{"upload_id": request.UploadID, "part_number": json.Number("2"), "sha256": request.SHA256, "created_at": part["created_at"]})
				assertUploadRowsEqual(t, expected, rows)
			}
			started := clock()
			result, err := PrepareMultipartPart(ctx, pool, id, request)
			finished := clock()
			var failure *pgconn.PgError
			if !errors.As(err, &failure) || failure.Code != "PZ011" || failure.Message != "fixture upload rollback" || result != (UploadResult{}) {
				t.Fatal("part missed fault or exposed grant", result, err)
			}
			var pending struct {
				Table, Operation string
				Pending          json.RawMessage
			}
			if err := json.Unmarshal([]byte(failure.Detail), &pending); err != nil {
				t.Fatal(err)
			}
			if pending.Table != boundary.table || pending.Operation != "INSERT" {
				t.Fatal("wrong part fault", pending)
			}
			check(decodeFencingRows(t, pending.Pending), started, finished)
			if rollbackRows(t, pool) != before {
				t.Fatal("failed part changed declarations, history or authority")
			}
			remove()
			started = clock()
			result, err = PrepareMultipartPart(ctx, pool, id, request)
			finished = clock()
			if err != nil || result.Decision != "ACCEPTED" || result.State != "FINALIZING" || result.Upload == nil || *result.Upload != *bound.Upload || !result.LeaseExpiresAt.Equal(bound.LeaseExpiresAt) || !result.PhaseDeadline.Equal(bound.PhaseDeadline) {
				t.Fatal("part recovery changed upload or authority", result, err)
			}
			fencingTime(t, result.ServerTime.UTC().Format(time.RFC3339Nano), started, finished)
			committed := rollbackRows(t, pool)
			check(decodeFencingRows(t, []byte(committed)), started, finished)
			if replay, err := PrepareMultipartPart(ctx, pool, id, request); err != nil || replay.Decision != "ACCEPTED" || replay.Upload == nil || *replay.Upload != *bound.Upload || rollbackRows(t, pool) != committed {
				t.Fatal("part replay changed content or metadata", replay, err)
			}
			changed := request
			changed.SHA256 = strings.Repeat("d", 64)
			if _, err := PrepareMultipartPart(ctx, pool, id, changed); !errors.Is(err, ErrConflict) || rollbackRows(t, pool) != committed {
				t.Fatal("part conflict changed checksum or metadata", err)
			}
		})
	}
}
