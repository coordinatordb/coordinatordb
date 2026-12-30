# Contributing to CoordinatorDB

Thank you for your interest in contributing to CoordinatorDB! Bug reports, documentation improvements, benchmark scenarios, and code contributions are all welcome.

Please read our [Code of Conduct](CODE_OF_CONDUCT.md) before participating. For security vulnerabilities, do not open a public issue — follow [SECURITY.md](SECURITY.md) instead.

## Prerequisites

- **Rust toolchain** pinned in `rust-toolchain.toml` (`rustup` installs the exact Rust version, `rustfmt`, and `clippy` automatically)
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

# Formatting, workspace lints, dependency audit, and pinned version checks
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo deny --locked check
make check-versions
```

Workspace-wide Rust and Clippy lints are configured under `[workspace.lints]` in the root `Cargo.toml` and inherited by every crate. Editor formatting defaults live in `.editorconfig`. Pull requests and pushes to `main` automatically run pinned toolchain/image version verification, formatting, Clippy, Linux x86_64 and ARM64 workspace tests, `cargo-deny`, Playground `npm audit` and asset freshness checks, and Docker image build verification via `.github/workflows/ci.yml`.

To install the repository pre-commit hooks:

```bash
make hooks
```

## Workspace Structure

CoordinatorDB is organized as a Rust workspace under `crates/`:

- `coordinator-types` — shared data types, values, and permanent error codes
- `coordinator-sql` — SQL lexer, AST, and parser
- `coordinator-plan` — logical planner, binder, and optimizer
- `coordinator-expr` & `coordinator-functions` — expression evaluation and SQL functions
- `coordinator-exec` — vectorized block execution engine
- `coordinator-storage*` — storage contract, `ColumnStore`, and `MemoryStore` engines
- `coordinator-catalog` & `coordinator-engine` — metadata catalog, DDL, transactions, and sessions
- `coordinator-cluster` & `coordinator-replication` — multi-node clustering and per-shard replication
- `coordinator-fileformat`, `coordinator-output`, `coordinator-arrow` — data formats and codecs
- `coordinator-playground` — embedded browser Playground UI
- `coordinator-cli` — `coordinatordb` server, interactive SQL client, HTTP API, and backup CLI
- `coordinator` — public embedded Rust library facade
- `docs/` — user-facing documentation (MDX)
- `benchmarks/` — SQL benchmark scenarios and runner

See the [Architecture Overview](https://coordinatordb.com/docs/dev/architecture) for more details.

## Pull Request Process

1. **Fork and branch** from `main` with a short, descriptive branch name.
2. **Keep changes focused**: fix the root cause, avoid unrelated refactors, and add tests covering new behavior or bug fixes.
3. **Update documentation** in `docs/` (and `README.md` if relevant) for user-visible changes.
4. **Update the changelog** in `CHANGELOG.md` (and `docs/changelog.mdx` when appropriate) for user-visible changes.
5. **Write everything in English**: code, comments, tests, error messages, and documentation.
6. **Verify locally**: run `./scripts/build.sh`, `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo deny check`, and `cargo test --workspace`.
7. **Open a Pull Request** against `main` using the PR template and link any related issues.

## License

By contributing to CoordinatorDB, you agree that your contributions will be licensed under the [Elastic License 2.0](LICENSE).
