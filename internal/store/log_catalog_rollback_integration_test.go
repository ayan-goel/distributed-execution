//go:build integration

package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func installLogRollbackFault(t *testing.T, pool *pgxpool.Pool, deferred bool) func() {
	t.Helper()
	ctx := context.Background()
	var schema string
	if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	// Fault triggers deliberately reject writes; never install them outside the
	// isolated schema created by testPool, even if a shared DSN is configured.
	if !strings.HasPrefix(schema, "test_") || schema != pool.Config().ConnConfig.RuntimeParams["search_path"] {
		t.Fatal("refusing log fault outside isolated fixture")
	}
	if _, err := pool.Exec(ctx, `CREATE FUNCTION fixture_log_rollback() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE EXCEPTION 'fixture log rollback' USING ERRCODE='PZ002', DETAIL=(
 SELECT json_build_array(count(*),max(last_sequence))::text FROM log_segments WHERE attempt_id=NEW.attempt_id AND stream=NEW.stream);
 END $$`); err != nil {
		t.Fatal(err)
	}
	// AFTER sees the new range beside the existing one; deferral moves that same
	// failure to Commit, where the caller must still receive no accepted mutation.
	trigger := "CREATE TRIGGER fixture_log_rollback AFTER INSERT ON log_segments FOR EACH ROW EXECUTE FUNCTION fixture_log_rollback()"
	if deferred {
		trigger = "CREATE CONSTRAINT TRIGGER fixture_log_rollback AFTER INSERT ON log_segments DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fixture_log_rollback()"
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
		if _, err := pool.Exec(context.Background(), "DROP TRIGGER fixture_log_rollback ON log_segments"); err != nil {
			t.Fatal(err)
		}
		removed = true
	}
	t.Cleanup(remove)
	return remove
}

func TestLogCatalogRollsBackInsertAndDeferredCommit(t *testing.T) {
	for _, test := range []struct {
		name     string
		deferred bool
	}{{"after_insert", false}, {"deferred_commit", true}} {
		t.Run(test.name, func(t *testing.T) {
			pool, id, first := verifiedLogFixture(t)
			ctx := context.Background()
			result, err := RegisterLogSegment(ctx, pool, id, first)
			if err != nil || result.Decision != "ACCEPTED" || result.State != "FINALIZING" {
				t.Fatal("existing segment setup", result, err)
			}
			request := LogSegmentRequest{Authority: first.Authority, RequestID: uuid.NewString(), ArtifactID: verifiedCatalogArtifact(t, pool, id, first.Authority, "LOG", "stdout"), Stream: "STDOUT", FirstSequence: 4, LastSequence: 6}
			var original []byte
			if err := pool.QueryRow(ctx, "SELECT to_jsonb(s) FROM log_segments s WHERE artifact_id=$1", first.ArtifactID).Scan(&original); err != nil {
				t.Fatal(err)
			}
			before := rollbackRows(t, pool)
			remove := installLogRollbackFault(t, pool, test.deferred)
			result, err = RegisterLogSegment(ctx, pool, id, request)
			var pgerr *pgconn.PgError
			if !errors.As(err, &pgerr) || pgerr.Code != "PZ002" || pgerr.Message != "fixture log rollback" || result.Decision == "ACCEPTED" {
				t.Fatal("log registration did not reach fault without accepting", result, err)
			}
			var pending []int64
			if err := json.Unmarshal([]byte(pgerr.Detail), &pending); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(pending, []int64{2, 6}) {
				t.Fatal("fault did not observe both ranges", pending)
			}
			if rollbackRows(t, pool) != before {
				t.Fatal("failed log registration changed catalog, authority or verified evidence")
			}
			remove()
			recovered, err := RegisterLogSegment(ctx, pool, id, request)
			if err != nil || recovered.Decision != "ACCEPTED" || recovered.State != "FINALIZING" {
				t.Fatal("rollback poisoned request identity or sequence", recovered, err)
			}
			var valid bool
			err = pool.QueryRow(ctx, `SELECT count(*)=1 AND bool_and(worker_id=$2::uuid AND session_id=$3::uuid AND artifact_id=$4::uuid
    AND stream=$5 AND first_sequence=$6 AND last_sequence=$7 AND gaps='[]'::jsonb)
    FROM log_segments WHERE attempt_id=$1 AND request_id=$8`, request.Authority.AttemptID, id.WorkerID, request.Authority.SessionID, request.ArtifactID, request.Stream, int64(request.FirstSequence), int64(request.LastSequence), request.RequestID).Scan(&valid)
			if err != nil || !valid {
				t.Fatal("recovered segment differs from request", valid, err)
			}
			var afterOriginal []byte
			if err := pool.QueryRow(ctx, "SELECT to_jsonb(s) FROM log_segments s WHERE artifact_id=$1", first.ArtifactID).Scan(&afterOriginal); err != nil || !bytes.Equal(original, afterOriginal) {
				t.Fatal("recovery changed prior segment", err)
			}
			accepted := rollbackRows(t, pool)
			// Catalog insertion is the only permitted mutation here. In particular it
			// cannot renew authority, release capacity or turn verified bytes into success.
			var oldRows, newRows map[string]json.RawMessage
			if err := json.Unmarshal([]byte(before), &oldRows); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal([]byte(accepted), &newRows); err != nil {
				t.Fatal(err)
			}
			delete(oldRows, "log_segments")
			delete(newRows, "log_segments")
			if !reflect.DeepEqual(oldRows, newRows) {
				t.Fatal("catalog insertion mutated unrelated rows")
			}
			replay, err := RegisterLogSegment(ctx, pool, id, request)
			if err != nil || replay != recovered || rollbackRows(t, pool) != accepted {
				t.Fatal("exact log replay changed history", replay, err)
			}
			next := LogSegmentRequest{Authority: first.Authority, RequestID: uuid.NewString(), ArtifactID: verifiedCatalogArtifact(t, pool, id, first.Authority, "LOG", "stdout"), Stream: "STDOUT", FirstSequence: 7, LastSequence: 9}
			continued, err := RegisterLogSegment(ctx, pool, id, next)
			if err != nil || continued.Decision != "ACCEPTED" || continued.State != "FINALIZING" {
				t.Fatal("sequence did not continue after recovered range", continued, err)
			}
			var count int
			if err := pool.QueryRow(ctx, "SELECT count(*) FROM log_segments WHERE attempt_id=$1 AND stream='STDOUT'", first.Authority.AttemptID).Scan(&count); err != nil || count != 3 {
				t.Fatal("unexpected catalog range count", count, err)
			}
		})
	}
}
