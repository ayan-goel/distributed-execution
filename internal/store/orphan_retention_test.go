package store

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestOrphanRetentionRejectsInvalidBatchesBeforeDatabase(t *testing.T) {
	ctx := context.Background()
	for _, test := range []struct {
		project string
		limit   int
	}{
		{"bad", 1}, {uuid.Nil.String(), 1}, {uuid.NewString(), 0}, {uuid.NewString(), MaxRetentionBatch + 1},
	} {
		if _, err := TombstoneOrphanUploads(ctx, nil, test.project, test.limit); !errors.Is(err, ErrInvalid) {
			t.Fatal("invalid retention batch reached the database", err)
		}
	}
	for _, versions := range [][]string{nil, {""}, {"null"}, {"bad\nversion"}, {strings.Repeat("v", 1025)}, make([]string, MaxRetentionBatch+1)} {
		if _, err := TombstoneOrphanVersions(ctx, nil, uuid.NewString(), versions); !errors.Is(err, ErrInvalid) {
			t.Fatal("invalid version batch reached the database", err)
		}
	}
	if _, err := TombstoneOrphanVersions(ctx, nil, "bad", []string{"valid"}); !errors.Is(err, ErrInvalid) {
		t.Fatal("invalid declaration reached the database", err)
	}
}
