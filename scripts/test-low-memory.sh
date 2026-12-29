#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
cargo build --locked --release -p benchmarks --bin routernxn
# Constrain only the workload. Building Rust dependencies needs a larger address space.
binary="${CARGO_TARGET_DIR:-target}/release/routernxn"
timeout 90s /usr/bin/time -f 'peak RSS %M KiB' \
    prlimit --as=268435456 -- "$binary" tests/low-memory/router.toml
