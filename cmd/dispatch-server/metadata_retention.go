package main

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"dispatch.local/dispatch/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

type metadataRetentionCursor struct{ seal, compact string }

func runMetadataRetention(ctx context.Context, pool *pgxpool.Pool, interval time.Duration, batchSize int, logger *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var cursor metadataRetentionCursor
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runMetadataRetentionPass(ctx, pool, &cursor, batchSize, logger)
		}
	}
}

func runMetadataRetentionPass(ctx context.Context, pool *pgxpool.Pool, cursor *metadataRetentionCursor, batchSize int, logger *slog.Logger) {
	sealed, err := sealMetadataRetentionPage(ctx, pool, &cursor.seal, batchSize)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		// Durable seals/receipts retain authority. Logs expose only stage/counts,
		// never job identities, payloads, credentials, or database diagnostics.
		logger.Error("metadata_retention_failed", "stage", "eligibility")
	}
	// Persisted compaction has its own budget and cursor, even when sealing fails.
	// Other cleanup domains and lease recovery run independently of this loop.
	reclaimed, cleanupErr := compactMetadataRetentionPage(ctx, pool, &cursor.compact, batchSize)
	if ctx.Err() != nil {
		return
	}
	if cleanupErr != nil {
		logger.Error("metadata_retention_failed", "stage", "compaction")
	}
	if sealed > 0 || reclaimed > 0 {
		logger.Info("metadata_retention_progress", "sealed", sealed, "rows_reclaimed", reclaimed)
	}
}

func sealMetadataRetentionPage(ctx context.Context, pool *pgxpool.Pool, after *string, batchSize int) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	jobs, err := store.ListMetadataMaintenanceJobs(ctx, pool, *after, batchSize)
	if err != nil {
		return 0, err
	}
	sealed := 0
	for _, job := range jobs {
		if err := ctx.Err(); err != nil {
			return sealed, err
		}
		// Advance only through visited identities. A failure must not pin this
		// cursor or skip the rest of a partially processed page indefinitely.
		*after = job.JobID
		if !job.MaySeal {
			continue
		}
		if _, err := store.SealJobMetadataExpiry(ctx, pool, job.ProjectID, job.JobID); errors.Is(err, store.ErrConflict) {
			// Policy changes, younger sweep children, and pending artifact deletion
			// are ordinary eligibility deferrals, revisited after cursor wrap.
			continue
		} else if err != nil {
			return sealed, err
		}
		sealed++
	}
	if len(jobs) < batchSize {
		*after = ""
	}
	return sealed, nil
}

func compactMetadataRetentionPage(ctx context.Context, pool *pgxpool.Pool, after *string, batchSize int) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	jobs, err := store.ListMetadataMaintenanceJobs(ctx, pool, *after, batchSize)
	if err != nil {
		return 0, err
	}
	var reclaimed int64
	for _, job := range jobs {
		if err := ctx.Err(); err != nil {
			return reclaimed, err
		}
		*after = job.JobID
		if !job.PendingCompaction {
			continue
		}
		batch, err := store.CompactJobMetadata(ctx, pool, job.ProjectID, job.JobID)
		if err != nil {
			return reclaimed, err
		}
		reclaimed += batch.RowsReclaimed
	}
	if len(jobs) < batchSize {
		*after = ""
	}
	return reclaimed, nil
}
