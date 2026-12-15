#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [[ " $* " == *" --qdrant "* || ( " $* " != *" vector_search "* && " $* " != *" hybrid_search "* && " $* " != *" --profile "* ) ]]; then
  if ! command -v docker >/dev/null 2>&1; then
    echo "Docker is required to run the comparative benchmarks." >&2
    exit 1
  fi
  if ! docker info >/dev/null 2>&1; then
    echo "Docker is installed but its daemon is not available." >&2
    exit 1
  fi
fi
if [ ! -d crates/coordinator-playground/web/node_modules ]; then
  npm --prefix crates/coordinator-playground/web ci
fi

./scripts/build.sh
cargo run --release -p coordinator-benchmarks -- "$@"
