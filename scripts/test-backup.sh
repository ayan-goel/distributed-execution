#!/bin/sh
# Restore check: back up a populated control-plane database, restore it into a
# separate disposable PostgreSQL, and require identical rows and a clean migrate.
set -eu
cd "$(dirname "$0")/.."
GO=${GO:-go}
image='postgres:17.11@sha256:f4c66b820c6f974249089d3d16d86a3698eae11e8746eb6644b2271031e91232'
work=$(mktemp -d)
source_db="dispatch-backup-source-$$" target_db="dispatch-backup-target-$$"
cleanup() { docker rm -f -v "$source_db" "$target_db" > /dev/null 2>&1 || true; rm -rf "$work"; }
trap cleanup EXIT INT TERM
start() {
    docker run --rm -d --name "$1" -p 127.0.0.1::5432 -e POSTGRES_PASSWORD=dispatch_test -e POSTGRES_DB=dispatch "$image" > /dev/null
    tries=0
    until docker exec "$1" pg_isready -h 127.0.0.1 -U postgres > /dev/null 2>&1; do
        tries=$((tries + 1)); [ "$tries" -lt 80 ] || { docker logs "$1"; exit 1; }; sleep 0.25
    done
    echo "postgres://postgres:dispatch_test@127.0.0.1:$(docker port "$1" 5432/tcp | sed 's/.*://')/dispatch?sslmode=disable"
}
"$GO" build -o "$work/dispatch-server" ./cmd/dispatch-server
source_url=$(start "$source_db")
target_url=$(start "$target_db")
DISPATCH_DATABASE_URL=$source_url "$work/dispatch-server" migrate
DISPATCH_DATABASE_URL=$source_url "$work/dispatch-server" project create --name research --gpus 2 > /dev/null
DISPATCH_DATABASE_URL=$source_url "$work/dispatch-server" token create --project research > /dev/null
DISPATCH_DATABASE_URL=$source_url sh scripts/backup.sh "$work/control-plane.dump"
DISPATCH_DATABASE_URL=$target_url sh scripts/restore.sh "$work/control-plane.dump"
# Restoring twice must be refused rather than merging histories.
if DISPATCH_DATABASE_URL=$target_url sh scripts/restore.sh "$work/control-plane.dump" 2> /dev/null; then
    echo 'restore accepted a non-empty target' >&2; exit 1
fi
DISPATCH_DATABASE_URL=$target_url "$work/dispatch-server" migrate
snapshot() {
    docker run --rm --network host "$image" pg_dump --data-only --inserts --no-owner "$1" | grep '^INSERT' | sort
}
snapshot "$source_url" > "$work/source.sql"
snapshot "$target_url" > "$work/target.sql"
cmp "$work/source.sql" "$work/target.sql"
grep -q 'INSERT INTO public.project_gpu_quotas' "$work/target.sql"
echo "Backup and isolated restore preserved $(wc -l < "$work/source.sql" | tr -d ' ') rows and migration checksums"
