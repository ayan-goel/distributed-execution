package main

import (
	"context"
	"log/slog"
	"time"

	"dispatch.local/dispatch/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

type datasetOrphanRetentionCursor struct{ project, upload string }

func runDatasetOrphanRetention(ctx context.Context, pool *pgxpool.Pool, objects store.OrphanCleaner, interval time.Duration, batchSize int, logger *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var cursor datasetOrphanRetentionCursor
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runDatasetOrphanRetentionPass(ctx, pool, objects, &cursor, batchSize, logger)
		}
	}
}

func runDatasetOrphanRetentionPass(ctx context.Context, pool *pgxpool.Pool, objects store.OrphanCleaner, cursor *datasetOrphanRetentionCursor, batchSize int, logger *slog.Logger) {
	tombstoned, err := tombstoneDatasetOrphanRetentionProjects(ctx, pool, &cursor.project, batchSize)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		// Cleanup authority stays in the database; logs expose only stage/counts,
		// never backend keys, versions, capabilities, or private diagnostics.
		logger.Error("dataset_orphan_retention_failed", "stage", "metadata")
	}
	// Give persisted deletion work an independent budget even if eligibility
	// scanning fails. Other cleanup domains and lease recovery use separate loops.
	batch, cleanupErr := store.ReconcileDatasetOrphanCleanup(ctx, pool, objects, cursor.upload, batchSize)
	cursor.upload = batch.After
	if ctx.Err() != nil {
		return
	}
	if cleanupErr != nil {
		logger.Error("dataset_orphan_retention_failed", "stage", "reconciliation")
	}
	if batch.Failed > 0 {
		logger.Warn("dataset_orphan_cleanup_pending", "failed", batch.Failed)
	}
	if tombstoned > 0 || batch.Scanned > 0 || batch.Attempted > 0 {
		logger.Info("dataset_orphan_retention_progress", "tombstoned", tombstoned, "scanned", batch.Scanned, "attempted", batch.Attempted, "deleted", batch.Deleted)
	}
}

func tombstoneDatasetOrphanRetentionProjects(ctx context.Context, pool *pgxpool.Pool, after *string, batchSize int) (int, error) {
	// Bound eligibility locking independently from storage work. Disabled
	// projects still own old uploads and remain eligible for reclamation.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	projects, err := store.ListRetentionProjects(ctx, pool, *after, retentionProjectPage)
	if err != nil {
		return 0, err
	}
	total := 0
	for _, project := range projects {
		*after = project
		targets, err := store.TombstoneDatasetOrphanUploads(ctx, pool, project, batchSize)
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
