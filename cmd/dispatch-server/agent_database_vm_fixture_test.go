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

func newVMDatabasePause(t *testing.T) (pause, resume func()) {
	t.Helper()
	id := os.Getenv("DISPATCH_TEST_POSTGRES_CONTAINER")
	if !regexp.MustCompile(`^[a-f0-9]{64}$`).MatchString(id) {
		t.Fatal("requires the explicitly owned disposable PostgreSQL container")
	}
	run := func(action string, args ...string) []byte {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		output, err := exec.CommandContext(ctx, "docker", append([]string{action}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatal("owned database fixture operation failed", action, err)
		}
		return output
	}
	// Pin the wrapper's full identity, fixture label and exact image before any
	// availability mutation. Database credentials and container env are not read.
	identity := strings.Fields(string(run("inspect", "--format", `{{.Name}} {{index .Config.Labels "dev.dispatch.test-fixture"}} {{.Config.Image}}`, id)))
	const image = "postgres:17.11@sha256:f4c66b820c6f974249089d3d16d86a3698eae11e8746eb6644b2271031e91232"
	if len(identity) != 3 || !regexp.MustCompile(`^/dispatch-store-test-[0-9]+$`).MatchString(identity[0]) || identity[1] != "postgres" || identity[2] != image {
		t.Fatal("database fault refused unrelated container")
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
			t.Fatal("database fixture already paused")
		}
		run("pause", id)
		paused = true
		if state := strings.TrimSpace(string(run("inspect", "--format", "{{.State.Paused}}", id))); state != "true" {
			t.Fatal("owned database did not pause", state)
		}
	}
	return pause, resume
}

func TestIndependentLinuxDatabasePauseFixtureRecovers(t *testing.T) {
	f := newIndependentSweepDaemonFixture(t)
	pause, resume := newVMDatabasePause(t)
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
