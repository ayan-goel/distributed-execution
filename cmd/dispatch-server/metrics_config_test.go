package main

import "testing"

func TestMetricsConfigurationRequiresLiteralLoopbackAndValidPort(t *testing.T) {
	base := []string{"--dev-insecure", "--allow-registry", "index.docker.io"}
	config, err := parseServeConfig(base)
	if err != nil || config.metricsListen != "" {
		t.Fatal("metrics was not disabled by default", config, err)
	}
	for _, tc := range []struct {
		address string
		valid   bool
	}{
		{"127.0.0.1:9090", true}, {"127.0.0.1:0", true}, {"[::1]:9090", true},
		{"localhost:9090", false}, {":9090", false}, {"0.0.0.0:9090", false}, {"[::]:9090", false},
		{"192.168.1.2:9090", false}, {"127.0.0.1:http", false}, {"127.0.0.1:-1", false}, {"127.0.0.1:65536", false},
	} {
		config, err := parseServeConfig(append(append([]string{}, base...), "--metrics-listen", tc.address))
		if (err == nil) != tc.valid || err == nil && config.metricsListen != tc.address {
			t.Fatal("metrics loopback boundary", tc, config, err)
		}
	}
}
