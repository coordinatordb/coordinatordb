#!/usr/bin/env bash
set -euo pipefail

# Lefthook `pre-commit` job that consumes `.changeset/*.md` via `knope prepare-release`
# during `git commit`, updating `CHANGELOG.md`, bumping `[workspace.package].version` in
# `Cargo.toml`, removing the consumed `.md` files from `.changeset/`, and staging all
# resulting changes into the same commit.
#
# Skipped automatically when nothing is staged (e.g., `lefthook run pre-commit --all-files`)
# or when no `.changeset/*.md` files exist in the git index. Bypass with `LEFTHOOK=0 git commit`
# or `git commit --no-verify`.

# Nothing staged means this is not an active commit.
if git diff --cached --quiet; then
	exit 0
fi

# Only run when at least one `.changeset/<name>.md` exists in the git index (either newly
# staged or already tracked from an earlier commit).
indexed_changesets=()
while IFS= read -r -d '' path; do
	indexed_changesets+=("$path")
done < <(git ls-files -z -- ':(glob).changeset/*.md')

if [[ "${#indexed_changesets[@]}" -eq 0 ]]; then
	exit 0
fi

# `knope prepare-release` consumes every `.md` file on disk in `.changeset/`. Refuse to run
# if there are unstaged edits or untracked `.md` files in `.changeset/` so they are never
# silently deleted or released without being staged first.
unstaged_changesets=()
while IFS= read -r -d '' path; do
	unstaged_changesets+=("$path")
done < <(git diff --name-only -z -- ':(glob).changeset/*.md')

while IFS= read -r -d '' path; do
	unstaged_changesets+=("$path")
done < <(git ls-files -z --others --exclude-standard -- ':(glob).changeset/*.md')

if [[ "${#unstaged_changesets[@]}" -gt 0 ]]; then
	printf '%s\n' \
		"Unstaged or untracked changesets in .changeset/ would be consumed automatically:" \
		"${unstaged_changesets[@]}" \
		'Stage them with `git add .` (or remove them) before committing.' >&2
	exit 1
fi

knope prepare-release
