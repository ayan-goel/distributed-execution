#!/bin/sh
# Control-plane benchmark (spec §22) against a disposable PostgreSQL.
# Writes .local/bench/results.json; docs/verification/benchmarks.md records a reference run.
set -eu
cd "$(dirname "$0")/.."
GO=${GO:-go}
mkdir -p .local/bench
export DISPATCH_BENCH_OUT="$PWD/.local/bench/results.json"
sh scripts/test-store.sh "$GO" test -tags 'integration bench' -count=1 -timeout=10m \
    -run '^TestControlPlaneBenchmark$' -v ./cmd/dispatch-server
cat "$DISPATCH_BENCH_OUT"
