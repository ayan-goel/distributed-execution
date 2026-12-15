#!/bin/sh
# Restore Dispatch metadata into an EMPTY database: restore.sh INPUT.dump
# Targets DISPATCH_DATABASE_URL. Refuses a database that already has a Dispatch
# schema so a mistyped URL cannot merge two control planes' histories.
set -eu
[ $# -eq 1 ] || { echo 'usage: restore.sh INPUT.dump' >&2; exit 2; }
: "${DISPATCH_DATABASE_URL:?set DISPATCH_DATABASE_URL}"
image='postgres:17.11@sha256:f4c66b820c6f974249089d3d16d86a3698eae11e8746eb6644b2271031e91232'
input=$1
[ -f "$input" ] || { echo "no such backup $input" >&2; exit 1; }
existing=$(docker run --rm --network host "$image" psql -X -At "$DISPATCH_DATABASE_URL" \
    -c "SELECT count(*) FROM pg_tables WHERE tablename='schema_migrations' AND schemaname=current_schema()")
[ "$existing" = 0 ] || { echo 'target already contains a Dispatch schema; restore needs an empty database' >&2; exit 1; }
# One transaction: a failed restore leaves the target empty, not half-populated.
docker run --rm -i --network host "$image" \
    pg_restore --no-owner --no-privileges --exit-on-error --single-transaction --dbname "$DISPATCH_DATABASE_URL" < "$input"
echo "restored $input; run 'dispatch-server migrate' to verify migration checksums before serving"
