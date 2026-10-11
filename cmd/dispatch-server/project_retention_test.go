package main

import (
	"context"
	"io"
	"strings"
	"testing"
)

func TestProjectRetentionValidationBeforeDatabase(t *testing.T) {
	t.Setenv("DISPATCH_DATABASE_URL", "")
	set := []string{"project", "retention", "set", "--project", "research", "--job-seconds", "7776000", "--success-seconds", "2592000", "--failure-seconds", "604800", "--orphan-seconds", "86400"}
	for _, test := range []struct {
		name string
		args []string
		want string
	}{
		{"missing command", []string{"project", "retention"}, "usage:"},
		{"unknown command", []string{"project", "retention", "reset"}, "unknown project retention command"},
		{"missing project", []string{"project", "retention", "get"}, "valid project name required"},
		{"invalid project", []string{"project", "retention", "get", "--project", "../research"}, "valid project name required"},
		{"extra argument", []string{"project", "retention", "get", "--project", "research", "extra"}, "unexpected retention arguments"},
		{"unknown flag", []string{"project", "retention", "get", "--project", "research", "--secret", "private"}, "flag provided but not defined"},
		{"get cannot set", []string{"project", "retention", "get", "--project", "research", "--job-seconds", "1"}, "flag provided but not defined"},
		{"missing fields", []string{"project", "retention", "set", "--project", "research"}, "all retention periods must be between 1 and 315360000 seconds"},
		{"valid get reaches database", []string{"project", "retention", "get", "--project", "research"}, "DISPATCH_DATABASE_URL is required"},
		{"valid set reaches database", set, "DISPATCH_DATABASE_URL is required"},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := run(context.Background(), test.args, io.Discard)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v, want %q", err, test.want)
			}
		})
	}
	for _, index := range []int{6, 8, 10, 12} {
		for _, value := range []string{"0", "-1", "315360001", "9223372036854775808", "1.5", "24h"} {
			args := append([]string(nil), set...)
			args[index] = value
			err := run(context.Background(), args, io.Discard)
			if err == nil || strings.Contains(err.Error(), "DATABASE_URL") {
				t.Fatalf("field %s value %s was not rejected before database access: %v", args[index-1], value, err)
			}
		}
		args := append(append([]string(nil), set[:index-1]...), set[index+1:]...)
		if err := run(context.Background(), args, io.Discard); err == nil || !strings.Contains(err.Error(), "all retention periods") {
			t.Fatalf("omitted %s: %v", set[index-1], err)
		}
	}
}
