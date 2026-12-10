#!/usr/bin/env bash
# Offline, network-isolated harness for the project-comms IPC acceptance tests.
#
# Uses bubblewrap with no network and no inherited environment. Only these are
# visible read-only: /usr, the selected Rust toolchain, the Cargo registry
# cache/src/index (never Cargo config or credentials), the exact Node
# executable, and a whitelist of this project's manifest, lockfile, Rust
# sources and the test files. The Git checkout metadata is not mounted.
# CARGO_HOME is a scratch directory; the run gets a writable scratch tree with a
# synthetic HOME/XDG state. Cargo is strictly offline: a cache miss fails the
# run instead of fetching.
#
# Usage: test/check-ipc-isolated.sh
set -euo pipefail

repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
scratch="$(mktemp -d "${TMPDIR:-/tmp}/pc-ipc.XXXXXX")"
cleanup() { rm -rf "$scratch"; }
trap cleanup EXIT

mkdir -p "$scratch"/{home,cache,target}
mkdir -p "$scratch"/cargo/registry/{cache,src,index}
chmod 700 "$scratch"/home

node_real="$(readlink -f "$(command -v node)")"
node_dir="$(dirname "$node_real")"

toolchain="$(rustc --print sysroot)"
cargo_registry="${CARGO_REGISTRY:-${CARGO_HOME:-$HOME/.cargo}/registry}"

status=0
bwrap \
  --unshare-net --unshare-pid --clearenv \
  --ro-bind /usr /usr \
  --symlink usr/lib /lib \
  --symlink usr/lib64 /lib64 \
  --symlink usr/bin /bin \
  --proc /proc \
  --dev /dev \
  --dir /w \
  --bind "$scratch" /w \
  --ro-bind "$toolchain" "$toolchain" \
  --ro-bind "$cargo_registry/cache" /w/cargo/registry/cache \
  --ro-bind "$cargo_registry/src" /w/cargo/registry/src \
  --ro-bind "$cargo_registry/index" /w/cargo/registry/index \
  --ro-bind "$node_real" "$node_real" \
  --ro-bind "$repo/Cargo.toml" "$repo/Cargo.toml" \
  --ro-bind "$repo/Cargo.lock" "$repo/Cargo.lock" \
  --ro-bind "$repo/src" "$repo/src" \
  --ro-bind "$repo/test/ipc.test.mjs" "$repo/test/ipc.test.mjs" \
  --ro-bind "$repo/test/comms.test.mjs" "$repo/test/comms.test.mjs" \
  --ro-bind "$repo/node/comms.mjs" "$repo/node/comms.mjs" \
  --ro-bind "$repo/node/store.mjs" "$repo/node/store.mjs" \
  --setenv PATH "$toolchain/bin:$node_dir:/usr/bin:/usr/local/bin" \
  --setenv HOME /w/home \
  --setenv XDG_STATE_HOME /w/state \
  --setenv XDG_CACHE_HOME /w/cache \
  --setenv TMPDIR /w \
  --setenv CARGO_HOME /w/cargo \
  --setenv CARGO_NET_OFFLINE true \
  --setenv CC gcc \
  --setenv CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER gcc \
  --chdir "$repo" \
  /usr/bin/sh -c '
    set -eu
    cargo fmt --manifest-path Cargo.toml -- --check
    cargo clippy --offline --locked --release \
      --manifest-path Cargo.toml --target-dir /w/target
    cargo build --offline --locked --release \
      --manifest-path Cargo.toml --target-dir /w/target
    cargo test --offline --locked --release \
      --manifest-path Cargo.toml --target-dir /w/target
    PROJECT_COMMS_BIN=/w/target/release/project-comms \
      node --test test/ipc.test.mjs
    PROJECT_COMMS_BIN=/w/target/release/project-comms \
      node --test test/comms.test.mjs
  ' || status=$?
exit "$status"
