#!/usr/bin/env bash
# Verify repository governance, CODEOWNERS integrity, workspace crate
# documentation completeness, local markdown links, and tracked artifact hygiene.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

python3 - "$repo_root" <<'PY'
from __future__ import annotations

import collections
import pathlib
import re
import subprocess
import sys
import tomllib

root = pathlib.Path(sys.argv[1])
errors: list[str] = []

OWNER_RE = re.compile(
    r"^(?:@[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})"
    r"(?:/[A-Za-z0-9][A-Za-z0-9_-]{0,99})?"
    r"|[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})$"
)
GLOB_META_RE = re.compile(r"[*?\[\]]")
CRATE_TOKEN_RE = re.compile(r"`(coordinator(?:-[a-z0-9-]+)?)`")
MD_LINK_RE = re.compile(r"!?\[[^\]]*\]\(([^)]+)\)")


def fail(msg: str) -> None:
    errors.append(msg)


def read_text(rel: str) -> str:
    path = root / rel
    if not path.is_file():
        fail(f"missing required file: {rel}")
        return ""
    return path.read_text(encoding="utf-8")


# 1. Required governance and community files
required_files = [
    "README.md",
    "CONTRIBUTING.md",
    "CODE_OF_CONDUCT.md",
    "SECURITY.md",
    "LICENSE",
    "CHANGELOG.md",
    ".github/CODEOWNERS",
    ".github/PULL_REQUEST_TEMPLATE.md",
    ".github/dependabot.yml",
]
for rel in required_files:
    if not (root / rel).is_file():
        fail(f"missing required governance file: {rel}")

# Discover all workspace crates under crates/*
crates_dir = root / "crates"
workspace_crates = sorted(
    entry.name
    for entry in crates_dir.iterdir()
    if entry.is_dir() and (entry / "Cargo.toml").is_file()
)
if not workspace_crates:
    fail("crates/: no workspace crates found")

# 2. Validate .github/CODEOWNERS
codeowners_rel = ".github/CODEOWNERS"
codeowners_text = read_text(codeowners_rel)
seen_patterns: dict[str, int] = {}
anchored_paths: list[tuple[int, str]] = []
has_default_rule = False
owned_crates: set[str] = set()

for lineno, raw in enumerate(codeowners_text.splitlines(), start=1):
    line = raw.strip()
    if not line or line.startswith("#"):
        continue
    parts = line.split()
    if len(parts) < 2:
        fail(f"{codeowners_rel}:{lineno}: rule must have a pattern and at least one owner: {line}")
        continue
    pattern, owners = parts[0], parts[1:]
    if pattern in seen_patterns:
        fail(
            f"{codeowners_rel}:{lineno}: duplicate pattern {pattern!r} "
            f"(first seen on line {seen_patterns[pattern]})"
        )
    else:
        seen_patterns[pattern] = lineno

    if pattern == "*":
        has_default_rule = True

    for owner in owners:
        if not OWNER_RE.match(owner):
            fail(f"{codeowners_rel}:{lineno}: invalid GitHub CODEOWNERS owner: {owner!r}")

    if pattern.startswith("/") and not GLOB_META_RE.search(pattern):
        rel_path = pattern.lstrip("/")
        is_dir_rule = rel_path.endswith("/")
        clean_rel = rel_path.rstrip("/")
        target = root / clean_rel
        if not target.exists():
            fail(f"{codeowners_rel}:{lineno}: owned path does not exist: {pattern}")
        elif is_dir_rule and not target.is_dir():
            fail(f"{codeowners_rel}:{lineno}: directory rule points to non-directory: {pattern}")

        # Track crate-level coverage (/crates/<name>/)
        if is_dir_rule and clean_rel.startswith("crates/") and "/" not in clean_rel[len("crates/") :]:
            owned_crates.add(clean_rel.split("/", 1)[1])

        # Remember explicit rules to verify last-match precedence.
        anchored_paths.append((lineno, clean_rel))
        if is_dir_rule:
            # Check that no narrower rule under this directory appeared earlier,
            # because GitHub CODEOWNERS uses last-match-wins semantics.
            prefix = f"{clean_rel}/"
            for prev_line, prev_path in anchored_paths[:-1]:
                if prev_path.startswith(prefix):
                    fail(
                        f"{codeowners_rel}:{lineno}: broader directory rule {pattern!r} "
                        f"shadows narrower rule '/{prev_path}' from line {prev_line} "
                        "(move narrower rules below broader rules)"
                    )

if not has_default_rule:
    fail(f"{codeowners_rel}: missing catch-all '*' default owner rule")

missing_owned_crates = sorted(set(workspace_crates) - owned_crates)
for crate in missing_owned_crates:
    fail(f"{codeowners_rel}: workspace crate missing explicit '/crates/{crate}/' rule")

# 3. Verify workspace crate documentation stays in sync with crates/*
def extract_section(text: str, heading: str) -> str:
    pattern = re.compile(rf"(?m)^##\s+{re.escape(heading)}\s*$")
    match = pattern.search(text)
    if not match:
        return ""
    rest = text[match.end() :]
    next_heading = re.search(r"(?m)^##\s+", rest)
    return rest[: next_heading.start()] if next_heading else rest


def check_crate_doc(rel: str, section_heading: str) -> None:
    text = read_text(rel)
    if not text:
        return
    section = extract_section(text, section_heading)
    if not section:
        fail(f"{rel}: missing '## {section_heading}' section")
        return
    documented = set(CRATE_TOKEN_RE.findall(section))
    expected = set(workspace_crates)
    for crate in sorted(expected - documented):
        fail(f"{rel} (## {section_heading}): undocumented workspace crate `{crate}`")
    for crate in sorted(documented - expected):
        fail(f"{rel} (## {section_heading}): unknown/removed crate `{crate}`")


check_crate_doc("CONTRIBUTING.md", "Workspace Structure")
check_crate_doc("docs/dev/overview.mdx", "Workspace Layout")

overview_text = read_text("docs/dev/overview.mdx")
m_count = re.search(r"\b(\d+)-crate Cargo workspace\b", overview_text)
if m_count and int(m_count.group(1)) != len(workspace_crates):
    fail(
        f"docs/dev/overview.mdx: states '{m_count.group(1)}-crate Cargo workspace' "
        f"but crates/ has {len(workspace_crates)} crates"
    )

# 4. Validate local relative markdown links in top-level and developer docs
doc_files = [
    "README.md",
    "CONTRIBUTING.md",
    "SECURITY.md",
    "CODE_OF_CONDUCT.md",
    "docs/dev/overview.mdx",
    "docs/dev/building.mdx",
    "docs/dev/architecture.mdx",
    "docs/get-started/installation/from-source.mdx",
]


def strip_fenced_code(text: str) -> str:
    out_lines: list[str] = []
    in_fence = False
    for line in text.splitlines():
        if line.lstrip().startswith("```"):
            in_fence = not in_fence
            out_lines.append("")
            continue
        out_lines.append("" if in_fence else line)
    return "\n".join(out_lines)


for rel in doc_files:
    path = root / rel
    if not path.is_file():
        fail(f"missing expected documentation file: {rel}")
        continue
    cleaned = strip_fenced_code(path.read_text(encoding="utf-8"))
    for lineno, line in enumerate(cleaned.splitlines(), start=1):
        for match in MD_LINK_RE.finditer(line):
            href = match.group(1).strip().strip("<>")
            if not href or href.startswith(("http://", "https://", "mailto:", "#")):
                continue
            target_rel = href.split("#", 1)[0].split("?", 1)[0]
            if not target_rel:
                continue
            resolved = (path.parent / target_rel).resolve()
            if not resolved.exists():
                fail(f"{rel}:{lineno}: broken relative link {href!r}")

# 5. Enforce centralized [workspace.dependencies] for shared external crates
root_manifest = tomllib.loads(read_text("Cargo.toml"))
workspace_deps = root_manifest.get("workspace", {}).get("dependencies", {})
member_manifests = sorted(list((root / "crates").glob("*/Cargo.toml")) + [root / "benchmarks/Cargo.toml"])
external_uses: dict[str, list[tuple[str, bool]]] = collections.defaultdict(list)
used_workspace_deps: set[str] = set()


def collect_dep_table(rel_manifest: str, table: dict[str, object]) -> None:
    for dep_name, spec in table.items():
        if isinstance(spec, dict) and "path" in spec:
            continue
        is_ws = isinstance(spec, dict) and spec.get("workspace") is True
        external_uses[dep_name].append((rel_manifest, is_ws))
        if is_ws:
            used_workspace_deps.add(dep_name)


for manifest_path in member_manifests:
    if not manifest_path.is_file():
        continue
    rel_manifest = str(manifest_path.relative_to(root))
    data = tomllib.loads(manifest_path.read_text(encoding="utf-8"))
    for section in ("dependencies", "dev-dependencies", "build-dependencies"):
        collect_dep_table(rel_manifest, data.get(section, {}))
    for target_cfg in data.get("target", {}).values():
        if isinstance(target_cfg, dict):
            for section in ("dependencies", "dev-dependencies", "build-dependencies"):
                collect_dep_table(rel_manifest, target_cfg.get(section, {}))

for dep_name, uses in sorted(external_uses.items()):
    distinct_manifests = {rel for rel, _ in uses}
    non_ws = sorted({rel for rel, is_ws in uses if not is_ws})
    if len(distinct_manifests) >= 2 and non_ws:
        fail(
            f"shared external dependency {dep_name!r} is used in {len(distinct_manifests)} "
            f"manifests without workspace = true (move to [workspace.dependencies] in Cargo.toml): "
            f"{', '.join(non_ws)}"
        )

for dep_name in sorted(set(workspace_deps) - used_workspace_deps):
    fail(f"Cargo.toml: unused [workspace.dependencies] entry {dep_name!r}")

# 6. Ensure every workspace crate denies production `.unwrap()` via clippy::unwrap_used
unwrap_guard = "#![cfg_attr(not(test), deny(clippy::unwrap_used))]"
for crate in workspace_crates:
    src_dir = root / "crates" / crate / "src"
    root_rs = src_dir / "lib.rs" if (src_dir / "lib.rs").is_file() else src_dir / "main.rs"
    if not root_rs.is_file():
        fail(f"crates/{crate}/src/: missing lib.rs or main.rs")
        continue
    if unwrap_guard not in root_rs.read_text(encoding="utf-8"):
        fail(
            f"{root_rs.relative_to(root)}: missing `{unwrap_guard}` panic-hardening lint guard"
        )

# 7. Ensure no local logs, database files, OS junk, or secret files are tracked in Git
forbidden_tracked_re = re.compile(
    r"(?:^|/)(?:\.DS_Store|\.env(?:\.[^/]+)?|.*\.log(?:\.\d+)?|.*\.cdb|.*\.swp|.*\.pem|.*\.key)$"
)
git_check = subprocess.run(
    ["git", "-C", str(root), "ls-files", "-z"],
    capture_output=True,
    check=False,
)
if git_check.returncode == 0:
    for entry in git_check.stdout.decode("utf-8", errors="replace").split("\0"):
        if entry and forbidden_tracked_re.search(entry):
            fail(f"forbidden local artifact is tracked in git: {entry}")

# 8. Ensure every crate with production `unsafe` is covered by nightly AddressSanitizer
UNSAFE_CODE_RE = re.compile(
    r"\bunsafe\s*(?:\{|fn\b|impl\b|trait\b|extern\b)|#\s*\[\s*unsafe\s*\("
)
CFG_TEST_RE = re.compile(r"#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]")


def strip_rust_comments_and_strings(src: str) -> str:
    """Remove Rust comments and string/char literals so keyword scans ignore non-code text."""
    out: list[str] = []
    i = 0
    n = len(src)
    while i < n:
        c = src[i]
        nxt = src[i + 1] if i + 1 < n else ""
        if c == "/" and nxt == "/":
            end = src.find("\n", i)
            if end == -1:
                break
            out.append("\n")
            i = end + 1
            continue
        if c == "/" and nxt == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if src[i] == "/" and i + 1 < n and src[i + 1] == "*":
                    depth += 1
                    i += 2
                elif src[i] == "*" and i + 1 < n and src[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    if src[i] == "\n":
                        out.append("\n")
                    i += 1
            out.append(" ")
            continue
        if (c == "r" or (c == "b" and nxt == "r")) and (
            (c == "r" and nxt in ('"', "#"))
            or (c == "b" and i + 2 < n and src[i + 2] in ('"', "#"))
        ):
            j = i + (2 if c == "b" else 1)
            hashes = 0
            while j < n and src[j] == "#":
                hashes += 1
                j += 1
            if j < n and src[j] == '"':
                j += 1
                closer = '"' + ("#" * hashes)
                end = src.find(closer, j)
                if end == -1:
                    break
                out.append(" ")
                i = end + len(closer)
                continue
        if c == '"' or (c == "b" and nxt == '"'):
            j = i + (2 if c == "b" else 1)
            while j < n:
                if src[j] == "\\":
                    j += 2
                elif src[j] == '"':
                    j += 1
                    break
                else:
                    j += 1
            out.append(" ")
            i = j
            continue
        if c == "'" and i + 1 < n:
            if src[i + 1] == "\\":
                end = src.find("'", i + 2)
                if end != -1 and end - i <= 12:
                    out.append(" ")
                    i = end + 1
                    continue
            elif i + 2 < n and src[i + 2] == "'":
                out.append(" ")
                i = i + 3
                continue
        out.append(c)
        i += 1
    return "".join(out)


def strip_cfg_test_items(code: str) -> str:
    """Remove `#[cfg(test)]`-annotated items so test-only `unsafe` is excluded."""
    out: list[str] = []
    i = 0
    n = len(code)
    while i < n:
        match = CFG_TEST_RE.search(code, i)
        if not match:
            out.append(code[i:])
            break
        out.append(code[i : match.start()])
        j = match.end()
        brace_depth = 0
        saw_brace = False
        while j < n:
            ch = code[j]
            if ch == "{":
                brace_depth += 1
                saw_brace = True
            elif ch == "}":
                brace_depth -= 1
                if saw_brace and brace_depth == 0:
                    j += 1
                    break
            elif ch == ";" and not saw_brace:
                j += 1
                break
            j += 1
        i = j
    return "".join(out)


unsafe_crates: set[str] = set()
for crate in workspace_crates:
    src_dir = root / "crates" / crate / "src"
    if not src_dir.is_dir():
        continue
    for rs_path in sorted(src_dir.rglob("*.rs")):
        rel_in_src = rs_path.relative_to(src_dir).as_posix()
        if rs_path.name == "tests.rs" or "/tests/" in f"/{rel_in_src}":
            continue
        raw_text = rs_path.read_text(encoding="utf-8")
        if "unsafe" not in raw_text:
            continue
        cleaned = strip_cfg_test_items(strip_rust_comments_and_strings(raw_text))
        if UNSAFE_CODE_RE.search(cleaned):
            unsafe_crates.add(crate)
            break

hardening_rel = ".github/workflows/nightly-hardening.yml"
hardening_text = read_text(hardening_rel)
asan_crates: set[str] = set()
if hardening_text:
    asan_match = re.search(r"(?m)^  asan:\s*$", hardening_text)
    if not asan_match:
        fail(f"{hardening_rel}: missing `asan` job")
    else:
        rest = hardening_text[asan_match.end() :]
        next_job = re.search(r"(?m)^  [A-Za-z0-9_-]+:\s*$", rest)
        asan_section = rest[: next_job.start()] if next_job else rest
        asan_crates = set(re.findall(r"-p\s+(coordinator(?:-[a-z0-9-]+)?)", asan_section))

for crate in sorted(unsafe_crates - asan_crates):
    fail(
        f"{hardening_rel}: crate `{crate}` contains production `unsafe` code "
        "and must be covered by the `asan` job"
    )
for crate in sorted(asan_crates - set(workspace_crates)):
    fail(f"{hardening_rel}: `asan` job references unknown crate `{crate}`")

if errors:
    print("Repository hygiene check FAILED:", file=sys.stderr)
    for err in errors:
        print(f"  - {err}", file=sys.stderr)
    sys.exit(1)

print(
    f"Repository hygiene check passed "
    f"({len(workspace_crates)} crates documented & owned, {len(seen_patterns)} CODEOWNERS rules, "
    f"{len(workspace_deps)} shared workspace deps, {len(asan_crates)} ASan unsafe crates, "
    f"{len(doc_files)} docs link-checked)."
)
PY
