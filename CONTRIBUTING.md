# Contributing to CoordinatorDB

Thank you for your interest in contributing to CoordinatorDB! Bug reports, documentation improvements, benchmark scenarios, and code contributions are all welcome.

Please read our [Code of Conduct](CODE_OF_CONDUCT.md) before participating. For security vulnerabilities, do not open a public issue — follow [SECURITY.md](SECURITY.md) instead.

## Prerequisites

- **Rust toolchain** supporting the Rust 2024 edition (`cargo`, `rustc`, `rustfmt`, `clippy`)
- **Node.js and npm** (for building the embedded browser Playground in `crates/coordinator-playground/web`)
- Optional: **Lefthook** and **Knope** (used by `Makefile` for git hooks and changesets)

## Building from Source

Always build the binary through `./scripts/build.sh` so the embedded Playground frontend assets are bundled before compiling Rust:

```bash
# Install Playground frontend dependencies (first time or after package-lock.json changes)
npm --prefix crates/coordinator-playground/web ci

# Build Playground assets + release binary (target/release/coordinator-db)
./scripts/build.sh
```

## Running Tests & Checks

```bash
# Full workspace test suite
cargo test --workspace

# Single crate tests
cargo test -p coordinator-sql

# Formatting and lints
cargo fmt --all -- --check
cargo clippy --workspace --all-targets
```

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
- `coordinator-storage*` — storage contract, `MergeColumns`, and `Memory` engines
- `coordinator-catalog` & `coordinator-engine` — metadata catalog, DDL, transactions, and sessions
- `coordinator-cluster` & `coordinator-replication` — multi-node clustering and per-shard replication
- `coordinator-fileformat`, `coordinator-output`, `coordinator-arrow` — data formats and codecs
- `coordinator-playground` — embedded browser Playground UI
- `coordinator-cli` — `coordinator-db` server, interactive SQL client, HTTP API, and backup CLI
- `coordinator` — public embedded Rust library facade
- `docs/` — user-facing documentation (MDX)
- `benchmarks/` — SQL benchmark scenarios and runner

See the [Architecture Overview](https://coordinatordb.com/docs/get-started/architecture) for more details.

## Pull Request Process

1. **Fork and branch** from `main` with a short, descriptive branch name.
2. **Keep changes focused**: fix the root cause, avoid unrelated refactors, and add tests covering new behavior or bug fixes.
3. **Update documentation** in `docs/` (and `README.md` if relevant) for user-visible changes.
4. **Record a changeset** for user-visible changes using `make change` (creates a file in `.changeset/`) and update `docs/changelog.mdx` when appropriate.
5. **Write everything in English**: code, comments, tests, error messages, and documentation.
6. **Verify locally**: run `./scripts/build.sh`, `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets`, and `cargo test --workspace`.
7. **Open a Pull Request** against `main` using the PR template and link any related issues.

## License

By contributing to CoordinatorDB, you agree that your contributions will be licensed under the [Apache License 2.0](LICENSE).
