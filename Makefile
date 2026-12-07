# Release helpers for the workspace.
#
# `make release` is the one command to run on `main` after the feature branches are merged. Its steps, in order:
#
#   1. `hooks`   — install the lefthook git hooks from `lefthook.yml`, so the release commit goes through the same
#                  pre-commit checks as any other commit (a fresh clone or a new worktree may lack them).
#   2. `check`   — run the `pre-commit` jobs over every tracked file, so the tree is clean before the version is
#                  touched. `rustfmt` formats all tracked Rust files here and `knope --validate` checks `knope.toml`
#                  and pending `.changeset/*.md` files; the changeset guard reads `git diff --cached`, which is
#                  empty outside a commit, so it always passes in this step and only ever blocks at commit time
#                  through the installed hook.
#   3. `version` — let Knope consume all pending `.changeset/*.md` files, bump `[workspace.package].version` in
#                  `Cargo.toml`, prepend the new release section to `CHANGELOG.md`, stage the updated files, and
#                  store the latest release section in `release-notes.md`.
#
# Each step is also a target of its own. Make runs prerequisites in the listed order, which is what enforces the
# sequence; a failing step stops the chain.
#
# Extra helpers:
#   - `make change`      — interactively create a new `.changeset/<name>.md` file (`knope document-change`).
#   - `make release-dry` — preview what `knope prepare-release` would change without modifying any files.
#   - `make publish`     — create the Git tag and GitHub Release after the release commit is pushed (`knope release`).

# Bash is needed for `pipefail`; it is set inside the recipe because the make shipped with macOS (3.81) has no
# `.SHELLFLAGS`. Without it a failing command would be masked by the pipe and the target would pass.
SHELL := /bin/bash

.PHONY: release hooks check version change release-dry publish

release: hooks check version

hooks:
	lefthook install

check:
	lefthook run pre-commit --all-files

version:
	set -o pipefail; knope prepare-release && awk '/^## / { n++; if (n == 2) exit } n == 1' CHANGELOG.md | tee release-notes.md

change:
	knope document-change

release-dry:
	knope --validate
	knope prepare-release --dry-run

publish:
	knope release
