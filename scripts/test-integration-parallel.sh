#!/bin/sh
# Local equivalent of the sharded CI integration jobs, for large machines.
# Usage: test-integration-parallel.sh [SHARDS]  (default 6 per heavy package)
set -eu
shards=${1:-6}
GO=${GO:-go}
export GO
mkdir -p .local/shards
cargo build -p dispatch-worker --bins --examples --locked
# Fixture-free and light integration suites run once; the two heavy server
# packages are split into shards. Every job gets its own database containers.
{
    echo "light sh scripts/test-objectstore.sh sh scripts/test-store.sh $GO test -race -tags integration -timeout=20m -count=1 ./internal/admission ./internal/api ./internal/workerapi"
    echo "objectstore sh scripts/test-objectstore.sh"
    echo "runtime sh scripts/test-runtime.sh"
    echo "schema sh scripts/test-schema.sh"
    echo "backup sh scripts/test-backup.sh"
    for package in ./internal/store ./cmd/dispatch-server; do
        i=0
        while [ "$i" -lt "$shards" ]; do
            echo "$(basename "$package")-$i sh scripts/test-shard.sh $package $i $shards"
            i=$((i + 1))
        done
    done
} | {
    while read -r name command; do
        (if sh -c "$command" > ".local/shards/$name.log" 2>&1; then echo "PASS $name"; else echo "FAIL $name (.local/shards/$name.log)"; fi) &
    done
    wait
} | tee .local/shards/summary
! grep -q '^FAIL' .local/shards/summary
