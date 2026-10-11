package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"dispatch.local/dispatch/internal/admission"
	"dispatch.local/dispatch/internal/api"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/telemetry"
	"dispatch.local/dispatch/internal/workerapi"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
)

type stringsFlag []string

func (s *stringsFlag) String() string         { return strings.Join(*s, ",") }
func (s *stringsFlag) Set(value string) error { *s = append(*s, value); return nil }

type serveConfig struct {
	listen, cert, key                             string
	dev                                           bool
	registries, authHosts                         stringsFlag
	workerListen, workerCert, workerKey, workerCA string
	workerSoftScratchDev                          bool
	objectEndpoint, objectRegion, objectBucket    string
	objectLoopback                                bool
	metricsListen                                 string
	retentionInterval                             time.Duration
	retentionBatch                                int
}

func flags(name string) *flag.FlagSet {
	f := flag.NewFlagSet(name, flag.ContinueOnError)
	f.SetOutput(io.Discard)
	return f
}

func parseServeConfig(args []string) (serveConfig, error) {
	var c serveConfig
	f := flags("serve")
	f.StringVar(&c.listen, "listen", "127.0.0.1:8080", "HTTP listen address")
	f.StringVar(&c.cert, "tls-cert", "", "TLS certificate")
	f.StringVar(&c.key, "tls-key", "", "TLS private key")
	f.BoolVar(&c.dev, "dev-insecure", false, "allow plaintext loopback development")
	f.Var(&c.registries, "allow-registry", "approved registry host (repeatable)")
	f.Var(&c.authHosts, "allow-registry-auth-host", "approved registry auth host (repeatable)")
	f.StringVar(&c.workerListen, "worker-listen", "", "optional worker gRPC listen address; mTLS always required")
	f.StringVar(&c.workerCert, "worker-tls-cert", "", "worker listener server certificate")
	f.StringVar(&c.workerKey, "worker-tls-key", "", "worker listener server private key")
	f.StringVar(&c.workerCA, "worker-client-ca", "", "trusted worker client CA bundle")
	f.BoolVar(&c.workerSoftScratchDev, "worker-dev-soft-scratch", false, "allow soft scratch only for loopback development workers")
	f.StringVar(&c.objectEndpoint, "object-endpoint", "", "explicit S3-compatible origin")
	f.StringVar(&c.objectRegion, "object-region", "", "S3 signing region")
	f.StringVar(&c.objectBucket, "object-bucket", "", "versioned object bucket")
	f.BoolVar(&c.objectLoopback, "object-dev-loopback", false, "allow plaintext loopback object storage")
	f.StringVar(&c.metricsListen, "metrics-listen", "", "optional plaintext loopback Prometheus listener")
	f.DurationVar(&c.retentionInterval, "retention-interval", time.Minute, "artifact, upload, dataset, and job metadata retention interval; 0 disables automatic cleanup")
	f.IntVar(&c.retentionBatch, "retention-batch", store.MaxRetentionBatch, "maximum identities examined per retention page or storage cleanup batch")
	if err := f.Parse(args); err != nil {
		return c, err
	}
	if f.NArg() != 0 {
		return c, errors.New("unexpected serve arguments")
	}
	if c.metricsListen != "" {
		host, port, err := net.SplitHostPort(c.metricsListen)
		ip := net.ParseIP(host)
		number, portErr := strconv.Atoi(port)
		// INVARIANT: cluster metrics have no project-token authentication. Only
		// literal loopback is allowed; DNS or wildcard binds would expose them.
		if err != nil || ip == nil || !ip.IsLoopback() || portErr != nil || number < 0 || number > 65535 {
			return c, errors.New("--metrics-listen requires a literal loopback IP and port 0-65535")
		}
	}
	// Bound scheduler work and avoid accidental busy loops from tiny intervals.
	if c.retentionInterval != 0 && (c.retentionInterval < time.Second || c.retentionInterval > 24*time.Hour) || c.retentionBatch < 1 || c.retentionBatch > store.MaxRetentionBatch {
		return c, errors.New("retention requires interval 0 or 1s-24h and batch 1-100")
	}
	if c.objectEndpoint != "" || c.objectRegion != "" || c.objectBucket != "" || c.objectLoopback {
		if c.objectEndpoint == "" || c.objectRegion == "" || c.objectBucket == "" {
			return c, errors.New("object storage requires --object-endpoint, --object-region, and --object-bucket")
		}
	}
	host, _, err := net.SplitHostPort(c.listen)
	if err != nil {
		return c, errors.New("invalid listen address")
	}
	// Development plaintext must never silently become a public listener. Require
	// a literal loopback IP so DNS cannot change the security boundary.
	if c.dev {
		ip := net.ParseIP(host)
		if ip == nil || !ip.IsLoopback() {
			return c, errors.New("--dev-insecure requires a literal loopback listen address")
		}
	}
	if !c.dev && (c.cert == "" || c.key == "") {
		return c, errors.New("TLS certificate and key are required")
	}
	if (c.cert == "") != (c.key == "") {
		return c, errors.New("TLS certificate and key must be supplied together")
	}
	if c.workerListen != "" {
		if _, _, err := net.SplitHostPort(c.workerListen); err != nil {
			return c, errors.New("invalid worker listen address")
		}
		if c.workerCert == "" || c.workerKey == "" || c.workerCA == "" {
			return c, errors.New("worker listener requires --worker-tls-cert, --worker-tls-key, and --worker-client-ca")
		}
	} else if c.workerCert != "" || c.workerKey != "" || c.workerCA != "" {
		return c, errors.New("worker TLS options require --worker-listen")
	}
	if c.workerSoftScratchDev {
		workerHost, _, err := net.SplitHostPort(c.workerListen)
		workerIP := net.ParseIP(workerHost)
		// INVARIANT: soft scratch has no hard quota. Limit this incomplete profile
		// to an explicitly local development listener so it cannot be enabled on
		// a remote worker service by accident.
		if !c.dev || err != nil || workerIP == nil || !workerIP.IsLoopback() {
			return c, errors.New("--worker-dev-soft-scratch requires loopback development HTTP and worker listeners")
		}
	}
	if len(c.registries) == 0 {
		return c, errors.New("at least one --allow-registry is required")
	}
	for _, host := range append(append([]string{}, c.registries...), c.authHosts...) {
		if _, err := name.NewRegistry(host, name.StrictValidation); err != nil || strings.Contains(host, "/") {
			return c, errors.New("registry configuration requires host names, not URLs")
		}
	}
	return c, nil
}

func (c serveConfig) acquisitionPolicy() store.AcquisitionPolicy {
	return store.AcquisitionPolicy{AllowSoftScratch: c.workerSoftScratchDev}
}

func serve(ctx context.Context, pool *pgxpool.Pool, c serveConfig, out io.Writer) error {
	objects, err := configuredObjectStore(ctx, c)
	if err != nil {
		return err
	}
	// Reconcile expired authority before either listener can accept new work.
	// Database state, not process memory, also makes this safe after server restart.
	if _, err := reapExpiredUntilCaughtUp(ctx, pool); err != nil {
		return err
	}
	images := admission.RegistryResolver{Allowed: c.registries, AuthHosts: c.authHosts, AllowLoopbackHTTP: c.dev}
	var downloads api.DownloadSigner
	if objects != nil {
		downloads = objects
	}
	server := &http.Server{Handler: api.New(pool, images, downloads), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 20 * time.Second, WriteTimeout: 20 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 << 10, TLSConfig: &tls.Config{MinVersion: tls.VersionTLS13}}
	// Validate both TLS configurations before opening either listener. Startup
	// must not advertise a working HTTP service when worker credentials are broken.
	if c.cert != "" {
		certificate, err := tls.LoadX509KeyPair(c.cert, c.key)
		if err != nil {
			return errors.New("cannot load HTTP TLS certificate/key")
		}
		server.TLSConfig.Certificates = []tls.Certificate{certificate}
	}
	var metrics *telemetry.Metrics
	var observeWorkerRPC workerapi.RPCObserver
	var observeAssignment workerapi.AssignmentObserver
	var observeWorkerResult workerapi.RPCResultObserver
	if c.metricsListen != "" {
		// The worker listener and scraper must share one per-server registry.
		// Disabled monitoring does not collect or retain request observations.
		metrics = telemetry.New(telemetry.NewPlatformCollector(ctx, pool))
		observeWorkerRPC = metrics.ObserveWorkerRPC
		observeAssignment = metrics.ObserveAssignmentQueueWait
		observeWorkerResult = metrics.ObserveWorkerRejection
	}
	var worker *grpc.Server
	if c.workerListen != "" {
		certificate, err := tls.LoadX509KeyPair(c.workerCert, c.workerKey)
		if err != nil {
			return errors.New("cannot load worker listener TLS certificate/key")
		}
		file, err := os.Open(c.workerCA)
		if err != nil {
			return errors.New("cannot read worker client CA bundle")
		}
		body, err := io.ReadAll(io.LimitReader(file, (1<<20)+1))
		_ = file.Close()
		if err != nil || len(body) > 1<<20 {
			return errors.New("worker client CA bundle must be readable and at most 1 MiB")
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(body) {
			return errors.New("worker client CA bundle contains no valid certificates")
		}
		service := workerapi.NewServiceWithAssignmentObserver(pool, c.acquisitionPolicy(), objects, observeAssignment)
		worker, err = workerapi.NewServerWithObservers(pool, certificate, roots, service, workerapi.ServerObservers{RPC: observeWorkerRPC, Result: observeWorkerResult})
		if err != nil {
			return err
		}
	}
	listener, err := net.Listen("tcp", c.listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	var workerListener net.Listener
	if worker != nil {
		workerListener, err = net.Listen("tcp", c.workerListen)
		if err != nil {
			return err
		}
		defer workerListener.Close()
	}
	var metricsServer *http.Server
	var metricsListener net.Listener
	if c.metricsListen != "" {
		metricsListener, err = net.Listen("tcp", c.metricsListen)
		if err != nil {
			return err
		}
		defer metricsListener.Close()
		metricsServer = newMetricsServer(metrics)
	}
	logger := slog.New(slog.NewJSONHandler(out, nil))
	finished := make(chan error, 3)
	go func() {
		if c.cert != "" {
			finished <- server.ServeTLS(listener, "", "")
		} else {
			finished <- server.Serve(listener)
		}
	}()
	if worker != nil {
		go func() { finished <- worker.Serve(workerListener) }()
	}
	if metricsServer != nil {
		go func() { finished <- metricsServer.Serve(metricsListener) }()
	}
	logger.Info("http_listening", "address", listener.Addr().String(), "tls", c.cert != "")
	if metricsServer != nil {
		logger.Info("metrics_listening", "address", metricsListener.Addr().String())
	}
	if worker != nil {
		logger.Info("worker_listening", "address", workerListener.Addr().String(), "mtls", true)
	}
	reaperCtx, stopReaper := context.WithCancel(ctx)
	reaperDone := make(chan struct{})
	go func() {
		defer close(reaperDone)
		runLeaseReaper(reaperCtx, pool, logger)
	}()
	retentionDone := make(chan struct{})
	multipartRetentionDone := make(chan struct{})
	orphanRetentionDone := make(chan struct{})
	datasetRetentionDone := make(chan struct{})
	datasetOrphanRetentionDone := make(chan struct{})
	metadataRetentionDone := make(chan struct{})
	// Start only after both listeners and TLS settings are valid. No storage
	// configuration means no automatic retention decisions or storage cleanup.
	if objects != nil && c.retentionInterval > 0 {
		go func() {
			defer close(retentionDone)
			runArtifactRetention(reaperCtx, pool, objects, c.retentionInterval, c.retentionBatch, logger)
		}()
		go func() {
			defer close(multipartRetentionDone)
			runMultipartRetention(reaperCtx, pool, objects, c.retentionInterval, c.retentionBatch, logger)
		}()
		go func() {
			defer close(orphanRetentionDone)
			runOrphanRetention(reaperCtx, pool, objects, c.retentionInterval, c.retentionBatch, logger)
		}()
		go func() {
			defer close(datasetRetentionDone)
			runDatasetRetention(reaperCtx, pool, objects, c.retentionInterval, c.retentionBatch, logger)
		}()
		go func() {
			defer close(datasetOrphanRetentionDone)
			runDatasetOrphanRetention(reaperCtx, pool, objects, c.retentionInterval, c.retentionBatch, logger)
		}()
		go func() {
			defer close(metadataRetentionDone)
			runMetadataRetention(reaperCtx, pool, c.retentionInterval, c.retentionBatch, logger)
		}()
	} else {
		close(retentionDone)
		close(multipartRetentionDone)
		close(orphanRetentionDone)
		close(datasetRetentionDone)
		close(datasetOrphanRetentionDone)
		close(metadataRetentionDone)
	}
	var servingError error
	select {
	case err := <-finished:
		if !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, grpc.ErrServerStopped) {
			servingError = err
		}
	case <-ctx.Done():
	}
	stopReaper()
	<-reaperDone
	<-retentionDone
	<-multipartRetentionDone
	<-orphanRetentionDone
	<-datasetRetentionDone
	<-datasetOrphanRetentionDone
	<-metadataRetentionDone
	return errors.Join(servingError, shutdownServers(server, worker, 10*time.Second, metricsServer))
}

func shutdownServers(server *http.Server, worker *grpc.Server, budget time.Duration, extra ...*http.Server) error {
	// Stop every listener before the caller closes the shared pool.
	// Force-close after one common budget; durable request IDs resolve uncertainty.
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	done := make(chan struct{})
	if worker != nil {
		go func() { worker.GracefulStop(); close(done) }()
	} else {
		close(done)
	}
	var httpErr error
	for _, listener := range append([]*http.Server{server}, extra...) {
		if listener == nil {
			continue
		}
		if err := listener.Shutdown(ctx); err != nil {
			_ = listener.Close()
			httpErr = errors.Join(httpErr, err)
		}
	}
	if worker == nil {
		return httpErr
	}
	var workerErr error
	select {
	case <-done:
	case <-ctx.Done():
		worker.Stop()
		<-done
		workerErr = errors.New("worker RPC shutdown deadline exceeded")
	}
	return errors.Join(httpErr, workerErr)
}
