package store

import (
	"context"

	"github.com/jackc/pgx/v5"
)

func recordAttemptOutcome(ctx context.Context, tx pgx.Tx, reason string, retry, expiredLease bool) error {
	if reason == "" {
		reason = "NONE"
	}
	// INVARIANT: lifecycle totals commit or roll back with the transition.
	// Fixed keys avoid history scans and survive later metadata compaction.
	_, err := tx.Exec(ctx, `INSERT INTO platform_lifecycle_counters(kind,reason,value)
        SELECT kind,$1,1 FROM (VALUES ('attempt_finished',true),('retry_scheduled',$2::boolean),('lease_expired',$3::boolean)) AS counts(kind,enabled)
        WHERE enabled ORDER BY kind
        ON CONFLICT (kind,reason) DO UPDATE SET value=platform_lifecycle_counters.value+1`, reason, retry, expiredLease)
	return err
}
