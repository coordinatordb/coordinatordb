# Workspace git-hook helpers.
#
#   - `make hooks` — install the Lefthook git hooks from `lefthook.yml` into `.git/hooks`.
#   - `make check` — run the `pre-commit` hooks (`rustfmt`) across all tracked files.

SHELL := /bin/bash

.PHONY: hooks check

hooks:
	lefthook install

check:
	lefthook run pre-commit --all-files
