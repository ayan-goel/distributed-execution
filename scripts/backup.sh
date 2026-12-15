#!/bin/sh
# Back up Dispatch metadata: backup.sh OUTPUT.dump
# Writes a pg_dump custom-format archive of DISPATCH_DATABASE_URL using the
# pinned PostgreSQL client image, so the host needs only Docker.
# Object bytes are not copied: rows reference exact object versions, which the
# versioned bucket keeps (see docs/operations/deployment.md#backup-and-restore).
set -eu
[ $# -eq 1 ] || { echo 'usage: backup.sh OUTPUT.dump' >&2; exit 2; }
: "${DISPATCH_DATABASE_URL:?set DISPATCH_DATABASE_URL}"
image='postgres:17.11@sha256:f4c66b820c6f974249089d3d16d86a3698eae11e8746eb6644b2271031e91232'
output=$1
[ ! -e "$output" ] || { echo "refusing to overwrite $output" >&2; exit 1; }
# Write to a temporary name first so a failed dump never looks like a backup.
umask 077
partial="$output.partial"
trap 'rm -f "$partial"' EXIT INT TERM
docker run --rm --network host -e PGCONNECT_TIMEOUT=10 "$image" \
    pg_dump --format=custom --no-owner --no-privileges --serializable-deferrable "$DISPATCH_DATABASE_URL" > "$partial"
mv "$partial" "$output"
trap - EXIT INT TERM
echo "wrote $output"
