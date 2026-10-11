package main

import (
	"net/http"
	"time"

	"dispatch.local/dispatch/internal/telemetry"
)

func newMetricsServer(metrics *telemetry.Metrics) *http.Server {
	return &http.Server{Handler: metrics.Handler(), ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
}
