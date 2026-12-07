#!/usr/bin/env bash
set -euo pipefail

# Lefthook `pre-commit` job that rejects a commit carrying code changes under `crates/` without a matching
# changeset in `.changeset/`.
#
# The job reads the git index rather than the working tree, so only what is actually being committed counts. A
# `knope prepare-release` run rewrites `CHANGELOG.md` and consumes the changesets it releases, so a commit touching
# `CHANGELOG.md` is treated as a release chore and never blocked. Bypass with `LEFTHOOK=0 git commit` or
# `git commit --no-verify`.

code=()
has_changelog=0
has_changeset=0

# NUL-separated so paths with spaces parse safely; deletions count, since removing code is a user-visible change too
while IFS= read -r -d '' path; do
	if [[ "$path" == "CHANGELOG.md" || "$path" == */CHANGELOG.md ]]; then
		has_changelog=1
	elif [[ "$path" =~ ^\.changeset/[^/]+\.md$ ]]; then
		has_changeset=1
	elif [[ "$path" =~ ^crates/[^/]+/ ]]; then
		code+=("$path")
	fi
done < <(git diff --cached --name-only -z)

# A staged CHANGELOG.md means `knope prepare-release` ran: changesets were consumed on purpose, nothing to demand
if [[ "$has_changelog" -eq 1 ]]; then
	exit 0
fi

if [[ "${#code[@]}" -eq 0 || "$has_changeset" -eq 1 ]]; then
	exit 0
fi

# Cap the list so a wide refactor stays readable
max_shown=10
shown=""
count="${#code[@]}"
limit=$((count < max_shown ? count : max_shown))
for ((i = 0; i < limit; i++)); do
	if [[ -n "$shown" ]]; then
		shown+=", "
	fi
	shown+="${code[$i]}"
done
if [[ "$count" -gt "$max_shown" ]]; then
	shown+=", ... ($((count - max_shown)) more)"
fi

printf '%s\n%s\n' \
	"Staged changes under crates/ have no changeset: ${shown}" \
	'Run `make change` (or `knope document-change`) to create .changeset/<name>.md and stage it with the commit.' >&2

exit 1
