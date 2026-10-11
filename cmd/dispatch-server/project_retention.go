package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"time"

	"dispatch.local/dispatch/internal/store"
	"github.com/jackc/pgx/v5"
)

func projectRetentionOperator(ctx context.Context, args []string, out io.Writer) error {
	if len(args) < 3 {
		return errors.New("usage: dispatch-server project retention get|set --project NAME")
	}
	command := args[2]
	if command != "get" && command != "set" {
		return errors.New("unknown project retention command")
	}
	f := flags("project retention " + command)
	var project string
	var policy store.RetentionPolicy
	f.StringVar(&project, "project", "", "project name")
	if command == "set" {
		f.Int64Var(&policy.JobSeconds, "job-seconds", 0, "job metadata retention in seconds (required)")
		f.Int64Var(&policy.SuccessfulArtifactSeconds, "success-seconds", 0, "successful-attempt artifact retention in seconds (required)")
		f.Int64Var(&policy.FailedArtifactSeconds, "failure-seconds", 0, "other terminal-attempt artifact retention in seconds (required)")
		f.Int64Var(&policy.OrphanUploadSeconds, "orphan-seconds", 0, "unreferenced incomplete/orphan upload retention in seconds (required)")
	}
	if err := f.Parse(args[3:]); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("unexpected retention arguments")
	}
	if !regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$`).MatchString(project) {
		return errors.New("valid project name required")
	}
	if command == "set" {
		// Require a complete replacement so omitted flags cannot reset unrelated
		// periods or lose concurrent updates through a read-modify-write cycle.
		for _, seconds := range []int64{policy.JobSeconds, policy.SuccessfulArtifactSeconds, policy.FailedArtifactSeconds, policy.OrphanUploadSeconds} {
			if seconds < 1 || seconds > store.MaxRetentionSeconds {
				return fmt.Errorf("all retention periods must be between 1 and %d seconds", store.MaxRetentionSeconds)
			}
		}
	}
	// Direct database access is the operator authority. Never expose this path
	// through a worker capability or include database diagnostics in its output.
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	pool, err := openPool(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	var id string
	err = pool.QueryRow(ctx, "SELECT id::text FROM projects WHERE name=$1", project).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return errors.New("project not found")
	}
	if err != nil {
		return errors.New("project lookup failed")
	}
	if command == "set" {
		// The store commits the policy and its audit record together, serializing
		// against expiry decisions. Previously created tombstones remain expired.
		err = store.SetRetentionPolicy(ctx, pool, id, policy)
	} else {
		policy, err = store.GetRetentionPolicy(ctx, pool, id)
	}
	if errors.Is(err, store.ErrNotFound) {
		return errors.New("project not found")
	}
	if err != nil {
		return errors.New("retention policy operation failed")
	}
	return json.NewEncoder(out).Encode(struct {
		ProjectID string                `json:"projectId"`
		Project   string                `json:"project"`
		Policy    store.RetentionPolicy `json:"policy"`
	}{id, project, policy})
}
