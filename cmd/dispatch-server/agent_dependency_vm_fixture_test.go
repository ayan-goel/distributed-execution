//go:build integration

package main

import (
	"context"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"
)

func newVMDependencyPause(t *testing.T, kind string) (pause, resume func()) {
	t.Helper()
	var env, prefix, image string
	switch kind {
	case "postgres":
		env, prefix, image = "DISPATCH_TEST_POSTGRES_CONTAINER", "dispatch-store-test-", "postgres:17.11@sha256:f4c66b820c6f974249089d3d16d86a3698eae11e8746eb6644b2271031e91232"
	case "objectstore":
		env, prefix, image = "DISPATCH_TEST_OBJECTSTORE_CONTAINER", "dispatch-objectstore-test-", "chrislusf/seaweedfs:4.47@sha256:ce9e796f1fe6f06968f4c04bdaf8f678dad9c8acdfef3d244133d71bfa6bf882"
	default:
		t.Fatal("unknown disposable dependency kind")
	}
	id := os.Getenv(env)
	if !regexp.MustCompile(`^[a-f0-9]{64}$`).MatchString(id) {
		t.Fatal("requires the explicitly owned disposable dependency", kind)
	}
	run := func(action string, args ...string) []byte {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		output, err := exec.CommandContext(ctx, "docker", append([]string{action}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatal("owned dependency fixture operation failed", kind, action, err)
		}
		return output
	}
	// Pin the wrapper's full identity, fixture label and exact image before any
	// availability mutation. Database credentials and container env are not read.
	identity := strings.Fields(string(run("inspect", "--format", `{{.Name}} {{index .Config.Labels "dev.dispatch.test-fixture"}} {{.Config.Image}}`, id)))
	if len(identity) != 3 || !regexp.MustCompile(`^/`+prefix+`[0-9]+$`).MatchString(identity[0]) || identity[1] != kind || identity[2] != image {
		t.Fatal("dependency fault refused unrelated container", kind)
	}
	paused := false
	resume = func() {
		t.Helper()
		if paused {
			run("unpause", id)
			paused = false
		}
	}
	t.Cleanup(resume)
	pause = func() {
		t.Helper()
		if paused {
			t.Fatal("dependency fixture already paused", kind)
		}
		run("pause", id)
		paused = true
		if state := strings.TrimSpace(string(run("inspect", "--format", "{{.State.Paused}}", id))); state != "true" {
			t.Fatal("owned dependency did not pause", kind, state)
		}
	}
	return pause, resume
}

func TestIndependentLinuxDatabasePauseFixtureRecovers(t *testing.T) {
	f := newIndependentSweepDaemonFixture(t)
	pause, resume := newVMDependencyPause(t, "postgres")
	pause()
	ctx, cancel := context.WithTimeout(f.ctx, 500*time.Millisecond)
	err := f.pool.Ping(ctx)
	cancel()
	if err == nil {
		t.Fatal("paused actual database still answered SQL")
	}
	resume()
	ctx, cancel = context.WithTimeout(f.ctx, 5*time.Second)
	defer cancel()
	if err := f.pool.Ping(ctx); err != nil {
		t.Fatal("database failed to recover after scoped unpause", err)
	}
	t.Log("actual owned PostgreSQL pause prevents SQL; unpause restores the existing pool without schema/data reset")
}

func TestIndependentLinuxStoragePauseFixtureRecovers(t *testing.T) {
	f := newIndependentSweepDaemonFixture(t)
	pause, resume := newVMDependencyPause(t, "objectstore")
	pause()
	ctx, cancel := context.WithTimeout(f.ctx, 500*time.Millisecond)
	err := f.objects.CheckVersioning(ctx)
	cancel()
	if err == nil {
		t.Fatal("paused actual object store still answered authenticated S3")
	}
	resume()
	ctx, cancel = context.WithTimeout(f.ctx, 5*time.Second)
	defer cancel()
	if err := f.objects.CheckVersioning(ctx); err != nil {
		t.Fatal("object store failed to recover its versioned bucket", err)
	}
	t.Log("actual owned storage pause prevents authenticated S3; unpause restores versioning through the existing client without replacing the bucket")
}
