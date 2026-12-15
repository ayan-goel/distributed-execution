# Deployment, upgrades, backup and restore

This covers the supported topology: one control-plane host (`dispatch-server`)
with PostgreSQL and a versioned S3-compatible bucket, and dedicated Linux worker
hosts running `dispatch-worker` with Docker. See [running](running.md) for every
command and flag.

## Release archives

`make dist` builds `dist/dispatch-VERSION-linux-ARCH.tar.gz` for the host
architecture plus `dist/SHA256SUMS`. Each archive contains static `dispatch` and
`dispatch-server` binaries, the `dispatch-worker` binary, JSON Schemas, CPU and
GPU examples, and the operator guides. Pushing a `v*` tag runs
`.github/workflows/release.yml`, which builds amd64 and arm64 archives natively
and attaches them to a draft GitHub release for the owner to publish.

Verify an archive before installing:

```sh
sha256sum -c SHA256SUMS --ignore-missing
tar -xzf dispatch-0.1.0-dev-linux-amd64.tar.gz
```

## Control plane

1. Create a PostgreSQL 17 database and a bucket with **versioning enabled**.
2. Issue TLS certificates: one server certificate for the HTTP API and the
   worker listener, and a CA that signs worker client certificates.
3. Start the server (it applies embedded migrations before listening):

```sh
export DISPATCH_DATABASE_URL='postgres://dispatch:...@db.internal/dispatch?sslmode=verify-full'
dispatch-server serve --listen :8443 --tls-cert server.crt --tls-key server.key \
  --allow-registry index.docker.io --allow-registry-auth-host auth.docker.io \
  --worker-listen :8444 --worker-tls-cert server.crt --worker-tls-key server.key \
  --worker-client-ca worker-ca.crt \
  --object-endpoint https://s3.example.org --object-region us-east-1 --object-bucket dispatch
```

S3 credentials come from `DISPATCH_S3_ACCESS_KEY` / `DISPATCH_S3_SECRET_KEY`
in the environment, never flags. Run it under a supervisor (systemd) with
`Restart=on-failure`; SIGTERM drains requests for up to 10 seconds.

## Workers

On each worker host: install Docker with user-namespace remapping and an ext4
filesystem with project quotas ([project quotas](project-quotas.md)), enroll its
certificate with `dispatch-server worker create`, write the agent configuration
([worker agent](worker-agent.md)), run `dispatch-worker init-scratch --config
FILE` once, then `dispatch-worker run --config FILE` under a supervisor. GPU
hosts add a `gpus` block ([GPU execution](gpu.md)).

## Upgrades

1. Drain each worker (`dispatch workers drain WORKER_UUID`) and wait for its
   attempts to finish, or accept that running attempts retry after lease loss.
2. Back up the database (below).
3. Replace `dispatch-server` and restart it. Startup applies new migrations in
   one transaction each and refuses a database whose recorded migration
   checksums differ, or one newer than the binary.
4. Replace `dispatch-worker` on each host and restart it. A restarted agent
   registers a new session, reconciles old containers, and only then reports
   capacity.

Downgrades are not automatic. Each migration ships a `.down.sql`, and the
integration suite applies them against live rows, but prefer restoring the
pre-upgrade backup over running them by hand.

## Backup and restore

Dispatch metadata lives in PostgreSQL; outputs, logs and datasets live in the
bucket. Rows reference **exact object versions**, so a consistent backup is a
database dump plus a bucket that still holds those versions.

```sh
DISPATCH_DATABASE_URL=... sh scripts/backup.sh /backups/dispatch-$(date +%F).dump
```

`backup.sh` runs `pg_dump --format=custom --serializable-deferrable` through the
pinned PostgreSQL image (Docker is the only host requirement) and never
overwrites an existing file.

For the bucket, keep versioning on and do not add lifecycle rules that expire
noncurrent versions faster than Dispatch's own [retention](retention.md); Dispatch
deletes exact versions itself when retention expires. For off-site copies use
provider replication that preserves version IDs (for example S3 Replication).
Copying objects with `aws s3 sync` creates new version IDs and breaks references.

To restore into a new, empty database:

```sh
DISPATCH_DATABASE_URL=postgres://.../dispatch_restored sh scripts/restore.sh /backups/dispatch-2026-12-15.dump
DISPATCH_DATABASE_URL=postgres://.../dispatch_restored dispatch-server migrate
```

`restore.sh` refuses a database that already contains a Dispatch schema and
restores in a single transaction. `migrate` then verifies every migration
checksum. Restart workers with fresh journals after restoring an older backup:
attempts newer than the backup are unknown to the restored database.

`scripts/test-backup.sh` (run in CI) populates a database, backs it up,
restores it into a separate PostgreSQL, and requires identical rows and a clean
`migrate`.
