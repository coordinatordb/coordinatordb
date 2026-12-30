# Workspace git-hook helpers.
#
#   - `make hooks`          — install the Lefthook git hooks from `lefthook.yml` into `.git/hooks`.
#   - `make check`          — run the `pre-commit` hooks across all tracked files.
#   - `make check-versions` — verify pinned Rust, Node.js, Python, and container image versions.

SHELL := /bin/bash

.PHONY: hooks check check-versions

hooks:
	lefthook install

check:
	lefthook run pre-commit --all-files

check-versions:
	./scripts/check-versions.sh
