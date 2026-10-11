package main

import (
	"context"
	"log/slog"
	"time"

	"dispatch.local/dispatch/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

type multipartRetentionCursor struct{ project, upload string }

func runMultipartRetention(ctx context.Context, pool *pgxpool.Pool, objects store.MultipartCleaner, interval time.Duration, batchSize int, logger *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var cursor multipartRetentionCursor
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runMultipartRetentionPass(ctx, pool, objects, &cursor, batchSize, logger)
		}
	}
}

func runMultipartRetentionPass(ctx context.Context, pool *pgxpool.Pool, objects store.MultipartCleaner, cursor *multipartRetentionCursor, batchSize int, logger *slog.Logger) {
	tombstoned, err := tombstoneMultipartRetentionProjects(ctx, pool, &cursor.project, batchSize)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		// Backend identities and database errors are private. Log only stage and
		// counts; durable records carry the evidence needed for subsequent retries.
		logger.Error("multipart_retention_failed", "stage", "metadata")
	}
	// Reconciliation gets its own 30-second budget after metadata work. This
	// loop runs independently from artifact deletion and lease recovery.
	batch, cleanupErr := store.ReconcileMultipartCleanup(ctx, pool, objects, cursor.upload, batchSize)
	cursor.upload = batch.After
	if ctx.Err() != nil {
		return
	}
	if cleanupErr != nil {
		logger.Error("multipart_retention_failed", "stage", "reconciliation")
	}
	if batch.Failed > 0 {
		logger.Warn("multipart_cleanup_pending", "failed", batch.Failed)
	}
	if tombstoned > 0 || batch.Scanned > 0 || batch.Attempted > 0 {
		logger.Info("multipart_retention_progress", "tombstoned", tombstoned, "scanned", batch.Scanned, "attempted", batch.Attempted, "aborted", batch.Aborted)
	}
}

func tombstoneMultipartRetentionProjects(ctx context.Context, pool *pgxpool.Pool, after *string, batchSize int) (int, error) {
	// Bound lifecycle locking independently of storage. Disabled projects still
	// own retained uploads and must not accumulate an unreachable cleanup backlog.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	projects, err := store.ListRetentionProjects(ctx, pool, *after, retentionProjectPage)
	if err != nil {
		return 0, err
	}
	total := 0
	for _, project := range projects {
		*after = project
		targets, err := store.TombstoneAbandonedMultipartUploads(ctx, pool, project, batchSize)
		if err != nil {
			return total, err
		}
		total += len(targets)
	}
	if len(projects) < retentionProjectPage {
		*after = ""
	}
	return total, nil
}
