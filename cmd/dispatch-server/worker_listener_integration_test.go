//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

func TestControlPlaneCommandServesHTTPAndMTLSWorkers(t *testing.T) {
	configureServerTestDatabase(t)
	p := testWorkerPKI(t)
	id := provisionTestWorker(t, p)
	args := []string{"serve", "--dev-insecure", "--listen", "127.0.0.1:0", "--metrics-listen", "127.0.0.1:0", "--allow-registry", "index.docker.io", "--worker-listen", "127.0.0.1:0", "--worker-dev-soft-scratch", "--worker-tls-cert", p.serverCert, "--worker-tls-key", p.serverKey, "--worker-client-ca", p.ca}
	var metricsAddress string
	start := func() (string, pb.WorkerServiceClient, func()) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		reader, writer := io.Pipe()
		done := make(chan error, 1)
		go func() { err := run(ctx, args, writer); _ = writer.CloseWithError(err); done <- err }()
		decoder := json.NewDecoder(reader)
		addresses := map[string]string{}
		for range 3 {
			var event struct{ Msg, Address string }
			if err := decoder.Decode(&event); err != nil {
				cancel()
				t.Fatal("listener startup failed", err)
			}
			addresses[event.Msg] = event.Address
		}
		metricsAddress = "http://" + addresses["metrics_listening"] + "/metrics"
		conn, err := grpc.NewClient(addresses["worker_listening"], grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: p.roots, Certificates: []tls.Certificate{p.client}, MinVersion: tls.VersionTLS13})))
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		stopped := false
		stop := func() {
			if stopped {
				return
			}
			stopped = true
			_ = conn.Close()
			cancel()
			if err := <-done; err != nil {
				t.Error("combined server shutdown failed", err)
			}
			_ = reader.Close()
		}
		t.Cleanup(stop)
		return "http://" + addresses["http_listening"], pb.NewWorkerServiceClient(conn), stop
	}
	address, client, stop := start()
	httpClient := &http.Client{Timeout: 3 * time.Second}
	defer httpClient.CloseIdleConnections()
	response, err := httpClient.Get(address + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != 200 {
		t.Fatal("HTTP listener not healthy", response.StatusCode)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r := &pb.RegisterWorkerRequest{WorkerId: id.WorkerID, RequestId: uuid.NewString(), RequestedSessionId: uuid.NewString(), ProtocolVersion: 1, Allocatable: &pb.Resources{CpuMillis: 4000, MemoryBytes: 8192 << 20, ScratchBytes: 16384 << 20}, ExecutionSlots: 4, Labels: map[string]string{"os": "linux", "architecture": "arm64"}, Capabilities: []string{"docker.v1", "cpu.hard", "memory.hard", "pids.hard", "scratch.soft"}}
	session, err := client.RegisterWorker(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	h := &pb.HeartbeatRequest{Session: session.Session, RequestId: uuid.NewString(), ReportSequence: 2, RuntimeHealthy: true, ReconciliationComplete: true}
	if reply, err := client.Heartbeat(ctx, h); err != nil || reply.GetDrain() || reply.GetReconcile() {
		t.Fatal("command listener did not register a ready host", err)
	}
	staleHeartbeat := &pb.HeartbeatRequest{Session: session.Session, RequestId: uuid.NewString(), ReportSequence: 1, RuntimeHealthy: true, ReconciliationComplete: true}
	if _, err := client.Heartbeat(ctx, staleHeartbeat); status.Code(err) != codes.Aborted || status.Convert(err).Message() != "STALE_HEARTBEAT" {
		t.Fatal("old heartbeat sequence was accepted", err)
	}
	if _, err := client.AcquireWork(ctx, &pb.AcquireWorkRequest{Session: session.Session, RequestId: uuid.NewString()}); err != nil {
		t.Fatal(err)
	}
	pool, err := openPool(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	file, err := os.Open("../../schema/examples/job.yaml")
	if err != nil {
		t.Fatal(err)
	}
	job, err := spec.DecodeJob(file)
	_ = file.Close()
	if err != nil {
		t.Fatal(err)
	}
	job.Spec.Inputs = nil
	job.Spec.Placement.Labels["architecture"] = "arm64"
	job.Spec.Image = "registry.example.org/eval@sha256:" + strings.Repeat("a", 64)
	_, hash, err := job.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	queued, err := store.SubmitJob(ctx, pool, uuid.NewString(), hash, job)
	if err != nil {
		t.Fatal(err)
	}
	acquisition := &pb.AcquireWorkRequest{Session: session.Session, RequestId: uuid.NewString()}
	for range 2 {
		assigned, err := client.AcquireWork(ctx, acquisition)
		if err != nil || assigned.GetAssignment().GetAuthority().GetJobId() != queued.ID {
			t.Fatal("command did not assign/replay queued work", assigned, err)
		}
	}
	if _, err := client.RenewLeases(ctx, &pb.RenewLeasesRequest{Session: session.Session, RequestId: uuid.NewString()}); status.Code(err) != codes.InvalidArgument {
		t.Fatal("invalid renewal changed its wire result", err)
	}
	response, err = httpClient.Get(metricsAddress)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	_ = response.Body.Close()
	if err != nil || response.StatusCode != 200 || !bytes.Contains(body, []byte(`dispatch_worker_rpc_duration_seconds_count{code="OK",operation="acquire_work"} 3`)) || !bytes.Contains(body, []byte(`dispatch_worker_rpc_duration_seconds_count{code="InvalidArgument",operation="renew_leases"} 1`)) {
		t.Fatal("command did not share worker observations with metrics listener", response.StatusCode, err, string(body))
	}
	if !bytes.Contains(body, []byte(`dispatch_queue_wait_seconds_count{kind="initial"} 1`)) || !bytes.Contains(body, []byte(`dispatch_queue_wait_seconds_count{kind="retry"} 0`)) {
		t.Fatal("command lost or duplicated committed queue wait", string(body))
	}
	if !bytes.Contains(body, []byte("dispatch_worker_stale_rejections_total{operation=\"heartbeat\",reason=\"stale_heartbeat\"} 1\n")) {
		t.Fatal("command did not share rejection observations", string(body))
	}
	stop()
	_, client, _ = start()
	response, err = httpClient.Get(metricsAddress)
	if err != nil {
		t.Fatal(err)
	}
	body, err = io.ReadAll(io.LimitReader(response.Body, 1<<20))
	_ = response.Body.Close()
	if err != nil || response.StatusCode != 200 || bytes.Contains(body, []byte("dispatch_worker_rpc_duration_seconds_count{")) {
		t.Fatal("command restart retained previous RPC histogram", response.StatusCode, err, string(body))
	}
	if !bytes.Contains(body, []byte(`dispatch_queue_wait_seconds_count{kind="initial"} 0`)) {
		t.Fatal("command restart retained queue-wait observations", string(body))
	}
	if bytes.Contains(body, []byte("dispatch_worker_stale_rejections_total{")) {
		t.Fatal("command restart retained rejection observations", string(body))
	}
	if recovered, err := client.RegisterWorker(ctx, r); err != nil || recovered.GetSessionGeneration() != 1 || recovered.GetCleanupRequired() {
		t.Fatal("command restart lost durable worker session", err)
	}
	if err := run(ctx, []string{"worker", "revoke", "--id", id.WorkerID, "--credential", id.CredentialID}, io.Discard); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Heartbeat(ctx, h); status.Code(err) != codes.Unauthenticated {
		t.Fatal("running listener ignored command revocation", err)
	}
}

func TestInvalidWorkerTLSDoesNotAnnouncePartialStartup(t *testing.T) {
	configureServerTestDatabase(t)
	p := testWorkerPKI(t)
	var output bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := run(ctx, []string{"serve", "--dev-insecure", "--allow-registry", "index.docker.io", "--worker-listen", "127.0.0.1:0", "--worker-tls-cert", p.serverCert, "--worker-tls-key", p.clientKey, "--worker-client-ca", p.ca}, &output)
	if err == nil || output.Len() != 0 {
		t.Fatal("invalid worker TLS announced a listener", err, output.String())
	}
}
