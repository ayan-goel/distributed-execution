//go:build integration

package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/store"
)

type vmServerProcess struct {
	binary       string
	f            *sweepDaemonFixture
	pki          workerPKI
	http, worker string
	pid          int
	stop         func()
}

func newVMServerProcess(t *testing.T, f *sweepDaemonFixture, pki workerPKI) *vmServerProcess {
	t.Helper()
	repo, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	p := &vmServerProcess{binary: filepath.Join(f.root, "dispatch-server-process"), f: f, pki: pki}
	build := exec.CommandContext(f.ctx, filepath.Join(repo, ".tools/go/bin/go"), "build", "-race", "-trimpath", "-o", p.binary, "./cmd/dispatch-server")
	build.Dir = repo
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatal("cannot build actual race-enabled server", err, string(output))
	}
	p.start(t)
	return p
}

func (p *vmServerProcess) start(t *testing.T) {
	t.Helper()
	httpAddress, workerAddress := p.http, p.worker
	if httpAddress == "" {
		httpAddress, workerAddress = "127.0.0.1:0", "127.0.0.1:0"
	}
	command := exec.CommandContext(p.f.ctx, p.binary, "serve", "--dev-insecure", "--listen", httpAddress,
		"--allow-registry", "index.docker.io", "--worker-listen", workerAddress,
		"--worker-tls-cert", p.pki.serverCert, "--worker-tls-key", p.pki.serverKey, "--worker-client-ca", p.pki.ca,
		"--object-endpoint", os.Getenv("DISPATCH_TEST_S3_ENDPOINT"), "--object-region", "us-east-1", "--object-bucket", "dispatch-test", "--object-dev-loopback", "--retention-interval", "0s")
	// Credentials remain in the child environment and refer only to the wrapper's
	// disposable schema/storage. Never print that environment or put keys in flags.
	command.Env = append(os.Environ(), "DISPATCH_S3_ACCESS_KEY="+os.Getenv("DISPATCH_TEST_S3_ACCESS_KEY"), "DISPATCH_S3_SECRET_KEY="+os.Getenv("DISPATCH_TEST_S3_SECRET_KEY"), "DISPATCH_S3_SESSION_TOKEN=", "GORACE=halt_on_error=1 log_path=stderr")
	log := &lockedBuffer{}
	command.Stdout, command.Stderr = log, log
	if err := command.Start(); err != nil {
		t.Fatal("cannot launch actual server process", err)
	}
	p.pid = command.Process.Pid
	exited := make(chan struct{})
	go func() { _ = command.Wait(); close(exited) }()
	var once sync.Once
	p.stop = func() {
		once.Do(func() {
			// Kill only this owned exec.Cmd and observe its real process exit before
			// reusing listeners. Restart must never mean running two server owners.
			if err := command.Process.Kill(); err != nil {
				t.Error("owned server exited before its requested SIGKILL", err)
			}
			select {
			case <-exited:
			case <-time.After(10 * time.Second):
				t.Fatal("owned server process exit is unconfirmed; refusing another owner")
			}
			// A child race report must fail the parent even when this test also
			// intentionally uses SIGKILL, which bypasses a normal race exit status.
			if strings.Contains(log.String(), "WARNING: DATA RACE") {
				t.Error("actual server race detector reported a race")
			}
		})
	}
	t.Cleanup(p.stop)
	ctx, cancel := context.WithTimeout(p.f.ctx, 15*time.Second)
	defer cancel()
	addresses := map[string]string{}
	for {
		for _, line := range strings.Split(log.String(), "\n") {
			var event struct{ Msg, Address string }
			if json.Unmarshal([]byte(line), &event) == nil && (event.Msg == "http_listening" || event.Msg == "worker_listening") {
				host, port, err := net.SplitHostPort(event.Address)
				if err != nil || host != "127.0.0.1" || port == "" || port == "0" {
					t.Fatal("server announced a nonlocal fixture listener")
				}
				addresses[event.Msg] = event.Address
			}
		}
		if len(addresses) == 2 {
			select {
			case <-exited:
				t.Fatal("actual server exited after announcing listeners", log.String())
			default:
			}
			p.http, p.worker = addresses["http_listening"], addresses["worker_listening"]
			if httpAddress != "127.0.0.1:0" && (p.http != httpAddress || p.worker != workerAddress) {
				t.Fatal("server restart changed its owned endpoints")
			}
			return
		}
		select {
		case <-exited:
			t.Fatal("actual server exited before listeners were ready", log.String())
		case <-ctx.Done():
			t.Fatal("actual server did not announce ready listeners", log.String())
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func startVMForServerProcess(t *testing.T, f *sweepDaemonFixture, p *vmServerProcess, pki workerPKI, endpoint string) sweepTestDaemon {
	t.Helper()
	identity, err := store.ProvisionWorker(f.ctx, f.pool, store.WorkerProvision{Name: "server-process-worker", CertificateSHA256: sha256.Sum256(pki.client.Certificate[0]), Resources: f.job.Spec.Resources, Slots: 1, Labels: f.labels, Projects: []string{"research"}})
	if err != nil {
		t.Fatal(err)
	}
	if endpoint == "" {
		endpoint = p.worker
	}
	return f.vms[0].start(t, f, identity, pki, pki.ca, endpoint)
}

func useServerProcessHTTP(f *sweepDaemonFixture, p *vmServerProcess) {
	original := f.env
	address := "http://" + p.http
	f.env = func(key string) string {
		if key == "DISPATCH_URL" {
			return address
		}
		return original(key)
	}
}

func (p *vmServerProcess) restart(t *testing.T) {
	t.Helper()
	oldPID := p.pid
	p.stop()
	p.start(t)
	if p.pid == oldPID {
		t.Fatal("server restart did not create a distinct process")
	}
}
