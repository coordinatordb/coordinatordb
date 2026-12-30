# Workspace git-hook and hygiene helpers.
#
#   - `make hooks`          — install the Lefthook git hooks from `lefthook.yml` into `.git/hooks`.
#   - `make check`          — run the `pre-commit` hooks across all tracked files.
#   - `make check-versions` — verify pinned Rust, Node.js, Python, and container image versions.
#   - `make check-hygiene`  — verify CODEOWNERS, workspace crate docs, relative links, and tracked artifacts.

SHELL := /bin/bash

.PHONY: hooks check check-versions check-hygiene

hooks:
	lefthook install

check:
	lefthook run pre-commit --all-files

check-versions:
	./scripts/check-versions.sh

check-hygiene:
	./scripts/check-repo-hygiene.sh
