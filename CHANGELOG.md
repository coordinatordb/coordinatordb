# Changelog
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
