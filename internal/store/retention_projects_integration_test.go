//go:build integration

package store

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/google/uuid"
)

func TestRetentionProjectCursorIncludesDisabledAndBoundsWork(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	want := make([]string, 13)
	for i := range want {
		want[i] = uuid.NewString()
		if _, err := pool.Exec(ctx, `INSERT INTO projects(id,name,cpu_quota,memory_quota_mib,concurrency_quota,enabled)
			VALUES($1,$2,1000,1024,1,$3)`, want[i], want[i], i%2 == 0); err != nil {
			t.Fatal(err)
		}
	}
	slices.Sort(want)
	var got []string
	after := ""
	for {
		page, err := ListRetentionProjects(ctx, pool, after, 4)
		if err != nil || len(page) > 4 {
			t.Fatal("unbounded project page", page, err)
		}
		got = append(got, page...)
		if len(page) < 4 {
			break
		}
		after = page[len(page)-1]
	}
	if !slices.Equal(got, want) {
		t.Fatal("cursor skipped or repeated disabled projects", got, want)
	}
	for _, bad := range []struct {
		after string
		limit int
	}{{"bad", 1}, {"", 0}, {"", MaxRetentionBatch + 1}} {
		if _, err := ListRetentionProjects(ctx, nil, bad.after, bad.limit); !errors.Is(err, ErrInvalid) {
			t.Fatal("invalid retention scan reached database", err)
		}
	}
}
