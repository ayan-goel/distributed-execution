package main

import (
	"testing"
	"time"

	"dispatch.local/dispatch/internal/store"
)

func TestRetentionServingConfigurationBounds(t *testing.T) {
	base := []string{"--dev-insecure", "--allow-registry", "index.docker.io"}
	for _, tc := range []struct {
		args     []string
		valid    bool
		interval time.Duration
		batch    int
	}{
		{nil, true, time.Minute, store.MaxRetentionBatch},
		{[]string{"--retention-interval", "0s"}, true, 0, store.MaxRetentionBatch},
		{[]string{"--retention-interval", "1s", "--retention-batch", "1"}, true, time.Second, 1},
		{[]string{"--retention-interval", "24h"}, true, 24 * time.Hour, store.MaxRetentionBatch},
		{[]string{"--retention-interval", "-1s"}, false, 0, 0},
		{[]string{"--retention-interval", "1ms"}, false, 0, 0},
		{[]string{"--retention-interval", "25h"}, false, 0, 0},
		{[]string{"--retention-batch", "0"}, false, 0, 0},
		{[]string{"--retention-batch", "101"}, false, 0, 0},
	} {
		c, err := parseServeConfig(append(append([]string{}, base...), tc.args...))
		if (err == nil) != tc.valid || err == nil && (c.retentionInterval != tc.interval || c.retentionBatch != tc.batch) {
			t.Fatal("retention serving configuration", tc.args, c, err)
		}
	}
}
