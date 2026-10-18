#!/bin/sh
set -eu
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd -P)
cd "$repo"
container="dispatch-cpu-ml-test-$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
# A timeout/interruption must never leave this test's container behind. The
# unpredictable name limits cleanup to this invocation, preserving other work.
cleanup() { docker rm -f "$container" >/dev/null 2>&1 || true; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP
docker build -t dispatch-cpu-ml:dev examples/cpu-ml
docker run --rm --name "$container" --network none --read-only \
    --cap-drop ALL --security-opt no-new-privileges \
    --memory 512m --memory-swap 512m --cpus 1 --pids-limit 128 \
    --tmpfs /tmp:rw,nosuid,nodev,size=64m \
    --mount "type=bind,src=$repo/examples/cpu-ml/test_workload.py,dst=/tests/test_workload.py,readonly" \
    --entrypoint python dispatch-cpu-ml:dev -m unittest discover -s /tests -v
