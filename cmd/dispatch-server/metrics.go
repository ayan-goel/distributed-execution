package main

import (
	"context"
	"net/http"
	"time"

	"dispatch.local/dispatch/internal/telemetry"
	"github.com/jackc/pgx/v5/pgxpool"
)

func newMetricsServer(ctx context.Context, pool *pgxpool.Pool) *http.Server {
	return &http.Server{Handler: telemetry.New(telemetry.NewPlatformCollector(ctx, pool)).Handler(), ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
}
