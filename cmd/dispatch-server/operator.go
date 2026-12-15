package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"

	"dispatch.local/dispatch/internal/store"
)

func operator(ctx context.Context, args []string, out io.Writer) error {
	command := strings.Join(args[:min(2, len(args))], " ")
	var project, role, id string
	var cpu, memory int64
	var concurrency, gpus int
	f := flags(command)
	switch command {
	case "migrate":
		if len(args) != 1 {
			return errors.New("migrate takes no arguments")
		}
	case "project create":
		f.StringVar(&project, "name", "", "project name")
		f.Int64Var(&cpu, "cpu-millis", 4000, "CPU quota")
		f.Int64Var(&memory, "memory-mib", 8192, "memory quota")
		f.IntVar(&concurrency, "concurrency", 4, "active attempt quota")
		f.IntVar(&gpus, "gpus", 0, "whole-GPU quota (0 grants no GPU access)")
	case "project gpu-quota":
		f.StringVar(&project, "name", "", "project name")
		f.IntVar(&gpus, "gpus", 0, "whole-GPU quota; 0 removes GPU access")
	case "token create":
		f.StringVar(&project, "project", "", "project name")
		f.StringVar(&role, "role", "submit", "read, submit, or operator")
	case "token revoke":
		f.StringVar(&project, "project", "", "project name")
		f.StringVar(&id, "id", "", "token ID")
	default:
		return errors.New("unknown command")
	}
	if len(args) >= 2 {
		if err := f.Parse(args[2:]); err != nil {
			return err
		}
		if f.NArg() != 0 {
			return errors.New("unexpected arguments")
		}
	}
	if command != "migrate" && !regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$`).MatchString(project) {
		return errors.New("valid project name required")
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	pool, err := openPool(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	switch command {
	case "migrate":
		return store.Migrate(ctx, pool)
	case "project create":
		if cpu <= 0 || cpu > 1_024_000 || memory <= 0 || memory > 16_777_216 || concurrency < 1 || concurrency > 1000 || gpus < 0 || gpus > 4096 {
			return errors.New("project quota out of range")
		}
		// INVARIANT: provisioning and its audit row commit in one statement.
		// An audit failure must leave no project available for tokens or jobs.
		if err := pool.QueryRow(ctx, `WITH created AS (
			INSERT INTO projects(name,cpu_quota,memory_quota_mib,concurrency_quota)
			VALUES ($1,$2,$3,$4) RETURNING id
		) INSERT INTO audit_events(project_id,action)
			SELECT id,'PROJECT_CREATED' FROM created RETURNING project_id::text`, project, cpu, memory, concurrency).Scan(&id); err != nil {
			return errors.New("project creation failed (check name uniqueness and schema)")
		}
		// A GPU grant is a separate audited write. If it fails, the project exists
		// as CPU-only and the operator can retry with "project gpu-quota".
		if gpus > 0 {
			if err := store.SetProjectGPUQuota(ctx, pool, project, gpus); err != nil {
				return errors.New("project created without GPU quota; retry with project gpu-quota")
			}
		}
		created := map[string]string{"id": id, "name": project}
		if gpus > 0 {
			created["gpuQuota"] = strconv.Itoa(gpus)
		}
		return json.NewEncoder(out).Encode(created)
	case "project gpu-quota":
		if err := store.SetProjectGPUQuota(ctx, pool, project, gpus); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(map[string]any{"name": project, "gpuQuota": gpus})
	case "token create":
		token, id, err := store.IssueToken(ctx, pool, project, store.Role(role))
		if err != nil {
			return err
		}
		// This is the sole intentional raw-token output. Operators must capture it
		// privately; serving code never includes tokens in logs or job metadata.
		return json.NewEncoder(out).Encode(map[string]string{"id": id, "token": token, "project": project, "role": role})
	case "token revoke":
		return store.RevokeToken(ctx, pool, project, id)
	}
	return nil
}
