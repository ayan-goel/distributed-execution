#!/bin/sh
# Build a release archive for the host's Linux architecture:
#   dist/dispatch-VERSION-linux-ARCH.tar.gz and dist/SHA256SUMS.
# Release CI runs this natively on amd64 and arm64 runners instead of cross
# compiling, because the worker links ring's C code for its target.
set -eu
cd "$(dirname "$0")/.."
GO=${GO:-go}
[ "$(uname -s)" = Linux ] || { echo 'dist builds Linux release artifacts only' >&2; exit 1; }
case $(uname -m) in
    x86_64) arch=amd64 ;;
    aarch64 | arm64) arch=arm64 ;;
    *) echo "unsupported architecture $(uname -m)" >&2; exit 1 ;;
esac
# One version for all three binaries: the workspace version in Cargo.toml.
version=$(sed -n 's/^version = "\(.*\)"$/\1/p' Cargo.toml | head -1)
[ -n "$version" ] || { echo 'cannot read version from Cargo.toml' >&2; exit 1; }
name="dispatch-$version-linux-$arch"
stage="dist/$name"
rm -rf "$stage"
mkdir -p "$stage/bin"
# Static Go binaries: the control plane and CLI must not depend on host libc.
CGO_ENABLED=0 "$GO" build -trimpath -ldflags='-s -w' -o "$stage/bin/dispatch" ./cmd/dispatch
CGO_ENABLED=0 "$GO" build -trimpath -ldflags='-s -w' -o "$stage/bin/dispatch-server" ./cmd/dispatch-server
cargo build --release --locked -p dispatch-worker --bin dispatch-worker
cp .local/cargo-target/release/dispatch-worker "$stage/bin/"
cp -R schema "$stage/schema"
cp -R examples/cpu "$stage/examples-cpu"
cp -R examples/gpu "$stage/examples-gpu"
cp LICENSE README.md "$stage/"
mkdir -p "$stage/docs"
cp docs/guides/running.md docs/guides/deployment.md docs/guides/gpu.md "$stage/docs/"
# Refuse to package binaries that do not run on this host.
for binary in dispatch dispatch-server dispatch-worker; do
    test "$("$stage/bin/$binary" --version)" = "$binary $version"
done
# Reproducible ordering and ownership; mtimes still reflect the build.
tar -C dist --sort=name --owner=0 --group=0 --numeric-owner -czf "dist/$name.tar.gz" "$name"
rm -rf "$stage"
(cd dist && sha256sum ./*.tar.gz > SHA256SUMS)
echo "built dist/$name.tar.gz"
