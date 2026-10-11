package main

import (
	"context"
	"log/slog"
	"time"

	"dispatch.local/dispatch/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

const retentionProjectPage = 10

type retentionCursor struct{ project, artifact string }

func runArtifactRetention(ctx context.Context, pool *pgxpool.Pool, objects store.ArtifactDeleter, interval time.Duration, batchSize int, logger *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var cursor retentionCursor
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runArtifactRetentionPass(ctx, pool, objects, &cursor, batchSize, logger)
		}
	}
}

func runArtifactRetentionPass(ctx context.Context, pool *pgxpool.Pool, objects store.ArtifactDeleter, cursor *retentionCursor, batchSize int, logger *slog.Logger) {
	tombstoned, err := tombstoneRetentionProjects(ctx, pool, &cursor.project, batchSize)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		// Storage identities, capabilities, and database diagnostics never enter
		// cleanup logs. Pending work stays durable for a later bounded retry.
		logger.Error("artifact_retention_failed", "stage", "metadata")
	}
	// Give deletion its own bounded budget, so a busy/locked metadata scan cannot
	// consume the time needed to clear already committed tombstones.
	batch, cleanupErr := store.DeleteTombstonedArtifacts(ctx, pool, objects, cursor.artifact, batchSize)
	cursor.artifact = batch.After
	if ctx.Err() != nil {
		return
	}
	if cleanupErr != nil {
		logger.Error("artifact_retention_failed", "stage", "deletion")
	}
	if batch.Failed > 0 {
		logger.Warn("artifact_cleanup_pending", "failed", batch.Failed)
	}
	if tombstoned > 0 || batch.Attempted > 0 {
		logger.Info("artifact_retention_progress", "tombstoned", tombstoned, "attempted", batch.Attempted, "deleted", batch.Deleted)
	}
}

func tombstoneRetentionProjects(ctx context.Context, pool *pgxpool.Pool, after *string, batchSize int) (int, error) {
	// Keep lifecycle locking within ten seconds per pass, independent of deletion.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	projects, err := store.ListRetentionProjects(ctx, pool, *after, retentionProjectPage)
	if err != nil {
		return 0, err
	}
	total := 0
	for _, project := range projects {
		// Move past a failing project so the next pass can serve later projects.
		// Durable artifact records make revisiting it after cursor wrap safe.
		*after = project
		targets, err := store.TombstoneExpiredArtifacts(ctx, pool, project, batchSize)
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
