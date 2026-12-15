#!/bin/sh
# One-machine demo: local PostgreSQL + versioned S3, the control plane, one
# development worker, and examples/cpu/job.yaml from submission to download.
# Everything binds to loopback and lives under .local/demo; Ctrl-C stops the
# server and worker (the dependency stack keeps running; `make dev-down`).
set -eu
cd "$(dirname "$0")/.."
GO=${GO:-go}
export GO
demo=.local/demo
http=127.0.0.1:18080
grpc=127.0.0.1:18443

step() { printf '\n==> %s\n' "$*"; }

step 'Building binaries'
make build > /dev/null

step 'Starting PostgreSQL and versioned object storage'
sh scripts/dev.sh up
. ./.local/dev/env

umask 077
mkdir -p "$demo/pki" "$demo/state" "$demo/work"
chmod 700 "$demo/work"
if [ ! -f "$demo/pki/ca.crt" ]; then
    step 'Creating a throwaway CA, server and worker certificates'
    # Demo-only PKI. Workers authenticate with client certificates (mTLS), and
    # the server certificate is valid only for the loopback address used here.
    (
        cd "$demo/pki"
        openssl req -x509 -newkey ed25519 -nodes -days 7 -subj /CN=dispatch-demo-ca -keyout ca.key -out ca.crt 2> /dev/null
        openssl req -newkey ed25519 -nodes -subj /CN=127.0.0.1 -keyout server.key -out server.csr 2> /dev/null
        printf 'subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' > server.ext
        openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 7 -extfile server.ext -out server.crt 2> /dev/null
        openssl req -newkey ed25519 -nodes -subj /CN=demo-worker -keyout worker.key -out worker.csr 2> /dev/null
        printf 'extendedKeyUsage=clientAuth\n' > worker.ext
        openssl x509 -req -in worker.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 7 -extfile worker.ext -out worker.crt 2> /dev/null
    )
fi

step 'Provisioning project, token and worker'
bin/dispatch-server migrate
bin/dispatch-server project create --name research > /dev/null 2>&1 || true
token=$(bin/dispatch-server token create --project research | python3 -c 'import json,sys; print(json.load(sys.stdin)["token"])')
case $(docker version --format '{{.Server.Arch}}') in
    amd64) arch=amd64 ;; arm64) arch=arm64 ;; *) echo 'unsupported Docker architecture' >&2; exit 1 ;;
esac
if [ ! -f "$demo/worker-id" ]; then
    bin/dispatch-server worker create --name demo-worker --certificate "$demo/pki/worker.crt" --architecture "$arch" \
        --project research --cpu-millis 2000 --memory-mib 2048 --scratch-mib 1024 --slots 1 |
        python3 -c 'import json,sys; print(json.load(sys.stdin)["workerId"])' > "$demo/worker-id"
fi
worker_id=$(cat "$demo/worker-id")
socket=$(docker context inspect --format '{{.Endpoints.docker.Host}}' | sed 's|^unix://||')
python3 - "$demo" "$worker_id" "$socket" "$arch" "$grpc" <<'PY'
import json, os, sys
demo, worker, socket, arch, grpc = sys.argv[1:]
root = os.path.abspath(demo)
config = {
    "worker_id": worker, "server_url": f"https://{grpc}",
    "ca_cert": f"{root}/pki/ca.crt", "client_cert": f"{root}/pki/worker.crt", "client_key": f"{root}/pki/worker.key",
    "journal_dir": f"{root}/state", "workspace_root": f"{root}/work", "docker_socket": socket,
    "cpu_millis": 2000, "memory_mib": 2048, "scratch_mib": 1024, "execution_slots": 1,
    "labels": {"os": "linux", "architecture": arch},
}
with open(f"{root}/worker.json", "w") as f:
    json.dump(config, f)
PY

step 'Starting the control plane and a development worker'
pids=
cleanup() { [ -z "$pids" ] || kill $pids 2> /dev/null || true; }
trap cleanup EXIT INT TERM
bin/dispatch-server serve --dev-insecure --listen "$http" --allow-registry index.docker.io --allow-registry-auth-host auth.docker.io \
    --worker-listen "$grpc" --worker-tls-cert "$demo/pki/server.crt" --worker-tls-key "$demo/pki/server.key" \
    --worker-client-ca "$demo/pki/ca.crt" --worker-dev-soft-scratch \
    --object-endpoint "$DISPATCH_OBJECT_ENDPOINT" --object-region "$DISPATCH_OBJECT_REGION" \
    --object-bucket "$DISPATCH_OBJECT_BUCKET" --object-dev-loopback > "$demo/server.log" 2>&1 &
pids="$!"
tries=0
until grep -q worker_listening "$demo/server.log"; do
    tries=$((tries + 1))
    [ "$tries" -lt 100 ] || { cat "$demo/server.log" >&2; exit 1; }
    sleep 0.2
done
.local/cargo-target/debug/dispatch-worker run --config "$demo/worker.json" --dev-soft-scratch > "$demo/worker.log" 2>&1 &
pids="$pids $!"

export DISPATCH_URL="http://$http" DISPATCH_TOKEN="$token" DISPATCH_DEV_INSECURE=1
step 'Submitting examples/cpu/job.yaml'
job=$(bin/dispatch submit examples/cpu/job.yaml --idempotency-key "demo-$(date +%s)" --json | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
echo "job $job"
bin/dispatch wait "$job" --timeout 10m

step 'Logs'
bin/dispatch logs "$job"
step 'Verified output download'
bin/dispatch artifacts download "$job" result --output "$demo/result.json" > /dev/null
cat "$demo/result.json"
step 'Done. Server and worker logs are in .local/demo; run `make dev-down` to stop dependencies.'
