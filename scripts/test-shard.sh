#!/bin/sh
# Run one shard of a Go integration package: test-shard.sh PACKAGE INDEX COUNT.
# Shards split the package's top-level tests round-robin by sorted name, so the
# union of all shards is exactly the package. Each shard runs under its own
# disposable PostgreSQL and object store (see test-store.sh/test-objectstore.sh):
# availability-fault tests pause their fixture container, so shards must never
# share one.
set -eu
package=$1 index=$2 count=$3
case $index$count in *[!0-9]*) echo 'INDEX and COUNT must be integers' >&2; exit 2 ;; esac
[ "$index" -lt "$count" ] || { echo 'INDEX must be below COUNT' >&2; exit 2; }
GO=${GO:-go}
tests=$($GO test -tags integration -list '^Test' "$package" | grep '^Test' | sort |
    awk -v i="$index" -v n="$count" '(NR - 1) % n == i')
if [ -z "$tests" ]; then
    echo "shard $index/$count of $package has no tests"
    exit 0
fi
pattern="^($(printf '%s\n' $tests | paste -sd '|' -))\$"
echo "shard $index/$count of $package: $(printf '%s\n' $tests | wc -l | tr -d ' ') tests"
exec sh scripts/test-objectstore.sh sh scripts/test-store.sh \
    $GO test -race -tags integration -timeout=20m -count=1 -run "$pattern" "$package"
