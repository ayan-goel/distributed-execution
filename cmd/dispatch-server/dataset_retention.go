package main

import (
	"context"
	"log/slog"
	"time"

	"dispatch.local/dispatch/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

func runDatasetRetention(ctx context.Context, pool *pgxpool.Pool, objects store.ArtifactDeleter, interval time.Duration, batchSize int, logger *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var after string
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Explicit operator removal already establishes eligibility. Keep
			// this cursor and bounded storage work independent of other domains.
			batch, err := store.DeleteRemovedDatasets(ctx, pool, objects, after, batchSize)
			after = batch.After
			if ctx.Err() != nil {
				return
			}
			// Backend identities and private diagnostics must not enter logs;
			// durable tombstones retain the authority for the next retry.
			if err != nil {
				logger.Error("dataset_retention_failed", "stage", "deletion")
			}
			if batch.Failed > 0 {
				logger.Warn("dataset_cleanup_pending", "failed", batch.Failed)
			}
			if batch.Attempted > 0 {
				logger.Info("dataset_retention_progress", "attempted", batch.Attempted, "deleted", batch.Deleted)
			}
		}
	}
}
