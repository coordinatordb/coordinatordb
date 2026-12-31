# Contributing to CoordinatorDB

Thank you for your interest in contributing to CoordinatorDB! Bug reports, documentation improvements, benchmark scenarios, and code contributions are all welcome.

Please read our [Code of Conduct](CODE_OF_CONDUCT.md) before participating. For security vulnerabilities, do not open a public issue — follow [SECURITY.md](SECURITY.md) instead.

## Prerequisites

- **Rust toolchain** pinned in `rust-toolchain.toml` (`rustup` installs the exact Rust version, `rustfmt`, and `clippy` automatically)
- **`cmake` and `pkg-config`** (required when compiling native dependencies from source)
- **Node.js and npm** pinned in `.node-version` (matching CI and `Dockerfile` for building the embedded browser Playground in `crates/coordinator-playground/web`)
- Optional: **Lefthook** and **`cargo-deny`** (used by `Makefile` for git hooks and `deny.toml` for dependency auditing)

On Debian/Ubuntu, the workspace tests also require the Protobuf compiler and the pinned Python format decoders in `.github/requirements-ci.txt`:

```bash
sudo apt-get update
sudo apt-get install -y --no-install-recommends protobuf-compiler python3-pip
python3 -m pip install --break-system-packages --only-binary=:all: -r .github/requirements-ci.txt
python3 -c "import pyarrow, pyarrow.parquet, msgpack, numpy"
```

## Building from Source

Always build the binary through `./scripts/build.sh` so the embedded Playground frontend assets are bundled before compiling Rust:

```bash
# Install Playground frontend dependencies (first time or after package-lock.json changes)
npm --prefix crates/coordinator-playground/web ci

# Build Playground assets + release binary (target/release/coordinatordb)
./scripts/build.sh
```

## Running Tests & Checks

```bash
# Full workspace test suite
cargo test --workspace

# Single crate tests
cargo test -p coordinator-sql

# Formatting, workspace lints, dependency audit, pinned version checks, and repository hygiene
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo deny --locked check
make check-versions
make check-hygiene
```

Workspace-wide Rust and Clippy lints are configured under `[workspace.lints]` in the root `Cargo.toml` and inherited by every crate. Editor formatting defaults live in `.editorconfig`. Pull requests and pushes to `main` automatically run pinned toolchain/image version verification, repository hygiene and `CODEOWNERS` checks, formatting, Clippy, Linux x86_64 and ARM64 workspace tests, `cargo-deny`, Playground `npm audit` and asset freshness checks, and Docker image build and Trivy vulnerability checks via `.github/workflows/ci.yml`.

To install the repository pre-commit hooks:

```bash
make hooks
```

## Workspace Structure

CoordinatorDB is organized as a 30-crate Rust workspace under `crates/`:

- **SQL frontend**: `coordinator-sql` (lexer, AST, parser, secret redaction), `coordinator-plan` (binder and cost-based optimizer), and `coordinator-expr` (scalar and block expression evaluator)
- **Types, columns, and functions**: `coordinator-types` (shared types, values, RBAC primitives, and permanent error codes), `coordinator-columns` (columnar blocks and row selections), `coordinator-blocks` (checksummed compressed disk blocks and codecs), `coordinator-functions` (scalar, aggregate, window, and table functions), `coordinator-collation` & `coordinator-collation-gen` (Unicode collation tables and generator)
- **Execution, catalog, and runtime**: `coordinator-exec` (vectorized block execution engine), `coordinator-engine` (SQL sessions, DDL, transactions, backups, and background maintenance), `coordinator-catalog` (atomic metadata catalog and live SQL RBAC store), `coordinator-memory` (memory tracking and RAII reservations), `coordinator-snapshot` (MVCC snapshot pinning and deferred cleanup), and `coordinator-system` (`system.*` introspection tables)
- **Storage engines and persistence**: `coordinator-storage` (storage contracts and runtime filters), `coordinator-storage-columnstore` (`ColumnStore` engine), `coordinator-storage-memorystore` (`MemoryStore` engine), `coordinator-storage-vectorstore` (`VectorStore` disk HNSW/BM25 search engine), `coordinator-files` (container `.cdb` files, multi-disk policies, and commit log), and `coordinator-object-store` (AWS S3 / Cloudflare R2 object disks and local block cache)
- **Distributed cluster and replication**: `coordinator-cluster` (sharding, distributed DAG execution, and hybrid search), `coordinator-metastore` (embedded Raft metastore and automatic failover), and `coordinator-replication` (per-shard log shipping and snapshot catch-up)
- **Data formats and output**: `coordinator-fileformat` (input/output formats and streaming archives), `coordinator-arrow` (Apache Arrow IPC and Parquet), and `coordinator-output` (CLI, HTTP, and chart rendering)
- **Interfaces and UI**: `coordinator` (public embedded Rust library facade), `coordinator-cli` (`coordinatordb` server, interactive SQL client, HTTP API, Prometheus exporter, and backup CLI), and `coordinator-playground` (embedded browser Playground UI)
- **Documentation and benchmarks**: `docs/` (user-facing MDX documentation) and `benchmarks/` (SQL benchmark scenarios and runner)

Code review ownership by area is defined in [`.github/CODEOWNERS`](.github/CODEOWNERS). When adding or removing a workspace crate, update `.github/CODEOWNERS`, this section, and `docs/dev/overview.mdx` (enforced by `make check-hygiene`).

See the [Architecture Overview](https://coordinatordb.com/docs/dev/architecture) for more details.

## Pull Request Process

1. **Fork and branch** from `main` with a short, descriptive branch name.
2. **Keep changes focused**: fix the root cause, avoid unrelated refactors, and add tests covering new behavior or bug fixes.
3. **Update documentation** in `docs/` (and `README.md` if relevant) for user-visible changes.
4. **Update the changelog** in `CHANGELOG.md` (and `docs/changelog.mdx` when appropriate) for user-visible changes.
5. **Write everything in English**: code, comments, tests, error messages, and documentation.
6. **Verify locally**: run `./scripts/build.sh`, `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo deny check`, `make check-versions`, `make check-hygiene`, and `cargo test --workspace`.
7. **Open a Pull Request** against `main` using the PR template and link any related issues; GitHub automatically requests reviewers from [`.github/CODEOWNERS`](.github/CODEOWNERS).

## License

By contributing to CoordinatorDB, you agree that your contributions will be licensed under the [Elastic License 2.0](LICENSE).
