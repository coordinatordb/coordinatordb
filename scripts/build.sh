#!/usr/bin/env bash
set -euo pipefail

npm --prefix crates/coordinator-playground/web run build
cargo build --release -p coordinator-cli "$@"
