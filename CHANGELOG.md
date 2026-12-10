# Changelog
## 0.1.8 (2026-12-10)

### Features

#### Scalable multi-node cluster architecture (`<nodes>`, replicas, per-node secrets, `system.nodes`)

Added a modular `coordinator-cluster` crate and object-based `<nodes>` configuration in `config.xml` with no master node, supporting shards, per-shard `<replicas>`, personal per-server `<self><secret>` keys (constant-time SHA-256 verification on incoming `HELLO_FLAG_LOCAL_ONLY` inter-node sessions), configurable `<on_node_error>` (`skip` | `fail`), pluggable `INSERT` placement policies (`most_free` | `fill_local_first`) below `<max_disk_usage_percent>`, automatic `SELECT` read fallback to live replicas when a shard primary is unavailable, parallel DDL/`UPDATE`/`DELETE` broadcast, lazy schema catch-up, streaming formatted `INSERT` over native TCP and HTTP, an extensible versioned `REQUEST_NODE_STATUS` wire payload, and the live `system.nodes` system table.

#### Split storage into per-database `<db>-head.cdb` and `<db>-data-N.cdb` files

Separated each SQL database's metadata, superblocks, checkpoint, and WAL storage into an unbounded `<db>-head.cdb` file and its table data into lazily created rolling `<db>-data-N.cdb` segments (default 1 GiB each). Anchored the process OS lock and global catalog state on `system-head.cdb`, added automatic file cleanup when a dropped database empties, and updated backup/restore and recovery journal routing accordingly.

#### Structured sectioned `config.xml` and fail-closed object-based `users.xml`

Reorganized `config.xml` into clear top-level sections under `<coordinator>` (`<storage>`, `<native>`, `<http>`, `<security>`, `<limits>`, `<cache>`, `<background>`, `<metrics>`, `<client_history>`, `<cluster>`, and unchanged `<logger>`), moved shared `<users_file>` and `<audit_log>` into `<security>`, nested `<playground>` under `<http>` and `<tls>` under `<native>` and `<cluster><nodes><node>`, fixed `<storage><policies>` parsing with object-based `<disk>`, `<volume>`, and `<policy>` entries, and redesigned `users.xml` into object-based `<role><name>` and `<user><name>` entries with `<password_sha256>`, explicit `<admin>true</admin>`, fail-closed default access, `database.*` wildcards, and boolean `<system>`.

## 0.1.7 (2026-12-09)

### Features

#### Add `coordinator-db init` command and missing-config startup hint

Added `coordinator-db init [--path DIRECTORY] [--force]` to write the embedded starter `config.xml` and `users.xml.example` files without overwriting existing files unless `--force` is passed. Also added a startup log hint when `coordinator-db serve` runs on built-in defaults without a `config.xml`, fixed `file()` glob handling when `user_files` has not been created yet, and updated CLI integration tests and documentation.

## 0.1.6 (2026-12-08)

### Fixes

#### Improve documentation components and format Rust sources

Added interactive glossary tooltips, structured parameter fields, and collapsible accordion sections across documentation pages, and formatted Rust source files across the workspace with `rustfmt`.

## 0.1.5 (2026-12-08)

### Fixes

#### Auto-update CHANGELOG.md and clean .changeset on commit

Added a `prepare-release` Lefthook `pre-commit` hook that automatically runs `knope prepare-release` whenever `.changeset/*.md` files are included in a commit, updating `CHANGELOG.md`, bumping the workspace version in `Cargo.toml`, removing the consumed `.md` files from `.changeset/`, and staging all updates into the same commit.

#### Build Linux release binaries against glibc 2.28

Updated the GitHub Actions release workflow to build Linux `x86_64` and `aarch64` release binaries inside `manylinux_2_28` containers and verify that no `GLIBC` symbols newer than `2.28` are linked, fixing `GLIBC_2.39 not found` startup errors on older Linux distributions.

#### Changes

Fix intro

#### Fix atomic deprecation warnings and versionless release archive names

Replaced deprecated `Atomic::fetch_update` calls with `try_update` in `coordinator-storage-mergecolumns` and `coordinator-exec`, and removed the version tag from GitHub release archive filenames so `/releases/latest/download/coordinator-db-<target>.tar.gz` URLs stay stable across releases.

#### Ignore AI agent files and internal knowledge notes

Added AI agent instructions, tool directories/traces, `/knowledge/`, and `/plans/` to `.gitignore`, untracked those files from Git, and updated error code registry references and tests to use `docs/operations/error-codes.mdx`.
