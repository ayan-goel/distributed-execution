package store

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
)

func TestMultipartRetentionRejectsInvalidBatchesBeforeDatabase(t *testing.T) {
	for _, test := range []struct {
		project string
		limit   int
	}{{"not-a-uuid", 1}, {uuid.Nil.String(), 1}, {uuid.NewString(), 0}, {uuid.NewString(), MaxRetentionBatch + 1}} {
		if _, err := TombstoneAbandonedMultipartUploads(context.Background(), nil, test.project, test.limit); !errors.Is(err, ErrInvalid) {
			t.Fatal("invalid cleanup batch reached database", err)
		}
	}
}
