#!/bin/sh
set -eu
container="dispatch-objectstore-test-$$"
image='chrislusf/seaweedfs:4.47@sha256:ce9e796f1fe6f06968f4c04bdaf8f678dad9c8acdfef3d244133d71bfa6bf882'
export DISPATCH_TEST_S3_ACCESS_KEY="dispatch-$(python3 -c 'import secrets; print(secrets.token_hex(12))')"
export DISPATCH_TEST_S3_SECRET_KEY=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
# Separate test buckets use separate SeaweedFS collections and need volume slots.
# Four smaller volumes cover three buckets plus rollover without raising tmpfs.
fixture_id=$(docker run --rm -d --name "$container" --label dev.dispatch.test-fixture=objectstore --memory 1g --cpus 1 --pids-limit 256 \
    -p 127.0.0.1::8333 --tmpfs /data:rw,size=512m \
    -e AWS_ACCESS_KEY_ID="$DISPATCH_TEST_S3_ACCESS_KEY" \
    -e AWS_SECRET_ACCESS_KEY="$DISPATCH_TEST_S3_SECRET_KEY" \
    -e S3_BUCKET=dispatch-test "$image" mini -dir=/data -admin.ui=false \
    -webdav=false -master.volumeSizeLimitMB=128 -volume.max=4)
# This disposable name is the only cleanup target; no shared bucket or user
# container is inspected or deleted. All object versions live in its tmpfs.
trap 'docker rm -f "$container" > /dev/null' EXIT INT TERM
# Docker Desktop can return before the published port is visible. Do not let a
# failed lookup become an empty endpoint and send tests to an unrelated port.
tries=0
until mapping=$(docker port "$container" 8333/tcp 2>/dev/null) && [ -n "$mapping" ]; do
    tries=$((tries + 1))
    if [ "$tries" -ge 40 ]; then
        echo "Disposable object-store port was not published after 40 attempts" >&2
        exit 1
    fi
    sleep 0.25
done
port=${mapping##*:}
export DISPATCH_TEST_S3_ENDPOINT="http://127.0.0.1:$port"
# Only this exact disposable service may be paused by availability fault tests.
export DISPATCH_TEST_OBJECTSTORE_CONTAINER="$fixture_id"
if [ "$#" -eq 0 ]; then
    make objectstore-test
else
    "$@"
fi
