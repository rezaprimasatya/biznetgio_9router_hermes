#!/usr/bin/env bash
# Build the static x86_64-linux-musl binary via Docker.
#
# Works from macOS (no cross toolchain needed): the official Rust image gets a
# musl toolchain, and Cargo's registry/git caches are bind-mounted so rebuilds
# are incremental. Output is a single self-contained binary.
#
# Usage:
#   ./webhook-logger/build.sh
#   IMAGE=rust:1.88 ./webhook-logger/build.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET="x86_64-unknown-linux-musl"
IMAGE="${IMAGE:-rust:1.88}"
# The VPS is x86_64; on Apple Silicon Docker otherwise runs an arm64 image.
PLATFORM="${PLATFORM:-linux/amd64}"
CARGO_CACHE="${CARGO_CACHE:-$ROOT/.docker-cargo}"
UID_GID="$(id -u):$(id -g)"

if ! docker info >/dev/null 2>&1; then
  echo "error: Docker daemon not reachable (start Docker Desktop first)" >&2
  exit 1
fi

mkdir -p "$CARGO_CACHE/registry" "$CARGO_CACHE/git"

echo "==> building $TARGET with $IMAGE ($PLATFORM)"
docker run --rm --platform "$PLATFORM" \
  -v "$ROOT":/work \
  -w /work \
  -v "$CARGO_CACHE/registry":/usr/local/cargo/registry \
  -v "$CARGO_CACHE/git":/usr/local/cargo/git \
  "$IMAGE" bash -euc "
    apt-get update -qq
    apt-get install -y -qq musl-tools >/dev/null
    rustup target add $TARGET >/dev/null
    cargo build --release --target $TARGET
  "

# Container runs as root; hand artifacts back to the invoking user.
docker run --rm --platform "$PLATFORM" -v "$ROOT":/work -w /work "$IMAGE" \
  chown -R "$UID_GID" target .docker-cargo

BIN="$ROOT/target/$TARGET/release/webhook-logger"
file "$BIN"
ls -lh "$BIN"
