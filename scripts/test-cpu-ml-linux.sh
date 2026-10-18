#!/bin/sh
set -eu
test "$#" = 1 && test -x "$1" || {
    echo 'usage: test-cpu-ml-linux.sh LINUX_ARM64_WORKER_BINARY' >&2
    exit 1
}
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd -P)
cd "$repo"
container="dispatch-cpu-ml-registry-$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
# The registry exists only for this invocation. Preserve the reusable
# local model image and all unrelated registries, images, volumes and VM state.
cleanup() {
    docker rm -f "$container" >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP
docker build -t dispatch-cpu-ml:dev examples/cpu-ml
docker run --rm -d --name "$container" --memory 512m --cpus 1 --pids-limit 128 \
    --tmpfs /var/lib/registry:rw,size=512m -p 127.0.0.1::5000 \
    registry:3@sha256:ddf754342cfc8acc51a56d5d0ab6af06826461864460636d8bd5c546dab2a7b8 >/dev/null
tries=0
until mapping=$(docker port "$container" 5000/tcp 2>/dev/null) && test -n "$mapping"; do
    tries=$((tries + 1))
    test "$tries" -lt 40 || { echo 'Registry port was not published' >&2; exit 1; }
    sleep 0.25
done
registry="127.0.0.1:${mapping##*:}"
tries=0
until curl --fail --silent --output /dev/null --noproxy '*' --connect-timeout 1 --max-time 1 "http://$registry/v2/"; do
    tries=$((tries + 1))
    test "$tries" -lt 40 || { echo 'Registry did not become ready' >&2; exit 1; }
    sleep 0.25
done
export DISPATCH_TEST_CPU_ML_REGISTRY="$registry"
mkdir -p "$repo/.local/verification"
DISPATCH_TEST_CPU_ML_EVIDENCE_DIR=$(mktemp -d "$repo/.local/verification/cpu-ml-evidence.XXXXXX")
export DISPATCH_TEST_CPU_ML_EVIDENCE_DIR
echo "Public ML evidence: $DISPATCH_TEST_CPU_ML_EVIDENCE_DIR"
export DISPATCH_TEST_VM_RUN="${DISPATCH_TEST_VM_RUN:-^TestIndependentLinuxWorkers?Run(sCPUMLEvaluation|CPUMLSweep)$}"
sh scripts/test-independent-workers.sh "$1"
