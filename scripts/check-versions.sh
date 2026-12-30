#!/usr/bin/env bash
# Verify that toolchain, container image, GitHub Actions, and CI package versions
# are explicitly pinned and stay synchronized across the repository.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

python3 - "$repo_root" <<'PY'
from __future__ import annotations

import pathlib
import re
import sys

root = pathlib.Path(sys.argv[1])
errors: list[str] = []

SEMVER_RE = re.compile(r"^\d+\.\d+\.\d+$")
DIGEST_RE = re.compile(r"@sha256:[0-9a-f]{64}$")
SHA_PIN_RE = re.compile(r"@[0-9a-f]{40}(?:\s|$)")


def fail(msg: str) -> None:
    errors.append(msg)


def read_text(rel: str) -> str:
    path = root / rel
    if not path.is_file():
        fail(f"missing required file: {rel}")
        return ""
    return path.read_text(encoding="utf-8")


# 1. Single source of truth: rust-toolchain.toml
toolchain_text = read_text("rust-toolchain.toml")
rust_match = re.search(r'(?m)^\s*channel\s*=\s*"([^"]+)"\s*$', toolchain_text)
rust_version = rust_match.group(1) if rust_match else ""
if not SEMVER_RE.match(rust_version):
    fail(
        f"rust-toolchain.toml: expected exact X.Y.Z channel, found {rust_version!r}"
    )

# 2. Single source of truth: .node-version
node_version = read_text(".node-version").strip()
if not SEMVER_RE.match(node_version):
    fail(f".node-version: expected exact X.Y.Z version, found {node_version!r}")

# 3. Dockerfiles: every FROM pinned by @sha256 digest and synced with toolchains
def parse_dockerfile_froms(rel: str) -> list[tuple[int, str]]:
    results: list[tuple[int, str]] = []
    for lineno, raw in enumerate(read_text(rel).splitlines(), start=1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if not re.match(r"(?i)^FROM\s+", line):
            continue
        tokens = line.split()
        idx = 1
        while idx < len(tokens) and tokens[idx].startswith("--"):
            idx += 1
        if idx >= len(tokens):
            fail(f"{rel}:{lineno}: malformed FROM instruction")
            continue
        results.append((lineno, tokens[idx]))
    return results


dockerfile_froms = parse_dockerfile_froms("Dockerfile")
release_froms = parse_dockerfile_froms("Dockerfile.release")

found_node_stage = False
found_rust_stage = False
runtime_refs: dict[str, str] = {}

for rel, froms in (("Dockerfile", dockerfile_froms), ("Dockerfile.release", release_froms)):
    if not froms:
        fail(f"{rel}: no FROM instructions found")
    for lineno, image in froms:
        if image == "scratch":
            continue
        if not DIGEST_RE.search(image):
            fail(f"{rel}:{lineno}: base image must be pinned with @sha256:<digest>: {image}")

        if rel == "Dockerfile" and image.startswith("node:"):
            found_node_stage = True
            tag = image.split(":", 1)[1].split("@", 1)[0]
            if not tag.startswith(f"{node_version}-"):
                fail(
                    f"{rel}:{lineno}: node image tag {tag!r} does not match "
                    f".node-version ({node_version})"
                )

        if rel == "Dockerfile" and image.startswith("rust:"):
            found_rust_stage = True
            tag = image.split(":", 1)[1].split("@", 1)[0]
            if not tag.startswith(f"{rust_version}-"):
                fail(
                    f"{rel}:{lineno}: rust image tag {tag!r} does not match "
                    f"rust-toolchain.toml ({rust_version})"
                )

        if image.startswith("cgr.dev/chainguard/glibc-dynamic:"):
            runtime_refs[rel] = image

if not found_node_stage:
    fail("Dockerfile: expected a pinned node:<version>-* stage")
if not found_rust_stage:
    fail("Dockerfile: expected a pinned rust:<version>-* stage")

if (
    "Dockerfile" in runtime_refs
    and "Dockerfile.release" in runtime_refs
    and runtime_refs["Dockerfile"] != runtime_refs["Dockerfile.release"]
):
    fail(
        "Dockerfile and Dockerfile.release use different runtime images:\n"
        f"  Dockerfile:         {runtime_refs['Dockerfile']}\n"
        f"  Dockerfile.release: {runtime_refs['Dockerfile.release']}"
    )

# 4. Pinned Python CI requirements
req_rel = ".github/requirements-ci.txt"
req_lines = [
    (lineno, raw.strip())
    for lineno, raw in enumerate(read_text(req_rel).splitlines(), start=1)
    if raw.strip() and not raw.strip().startswith("#")
]
if not req_lines:
    fail(f"{req_rel}: expected at least one pinned Python requirement")
for lineno, req in req_lines:
    if not re.match(r"^[A-Za-z0-9_.-]+==[A-Za-z0-9_.+-]+$", req):
        fail(f"{req_rel}:{lineno}: requirement must be pinned with '==': {req}")

# 5. GitHub Actions workflows
workflows = sorted((root / ".github/workflows").glob("*.yml"))
if not workflows:
    fail(".github/workflows: no workflow files found")

def step_body(lines: list[str], uses_idx: int) -> str:
    """Return lines belonging to the current step after its `uses:` line."""
    uses_indent = len(lines[uses_idx]) - len(lines[uses_idx].lstrip())
    body: list[str] = []
    for line in lines[uses_idx + 1 :]:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(line) - len(line.lstrip())
        if indent < uses_indent or (indent == uses_indent and stripped.startswith("- ")):
            break
        body.append(line)
    return "\n".join(body)


for wf in workflows:
    rel = wf.relative_to(root).as_posix()
    lines = wf.read_text(encoding="utf-8").splitlines()
    for idx, raw in enumerate(lines):
        lineno = idx + 1
        stripped = raw.strip()
        if not stripped or stripped.startswith("#"):
            continue

        # Every `uses:` action must be pinned to a 40-char commit SHA.
        m_uses = re.match(r"^(?:-\s*)?uses:\s*(\S+)", stripped)
        if m_uses:
            action = m_uses.group(1)
            if not action.startswith("./") and not SHA_PIN_RE.search(action):
                fail(f"{rel}:{lineno}: action must be pinned to a 40-char commit SHA: {action}")

            # actions/setup-node must read .node-version via node-version-file.
            if action.startswith("actions/setup-node@"):
                block = step_body(lines, idx)
                if re.search(r"(?m)^\s+node-version:", block):
                    fail(
                        f"{rel}:{lineno}: actions/setup-node must use node-version-file: "
                        '".node-version" instead of hardcoded node-version'
                    )
                if not re.search(r'(?m)^\s+node-version-file:\s*["\']?\.node-version["\']?\s*$', block):
                    fail(
                        f"{rel}:{lineno}: actions/setup-node must set "
                        'node-version-file: ".node-version"'
                    )

            # taiki-e/install-action tools must pin explicit versions (tool@version).
            if action.startswith("taiki-e/install-action@"):
                block = step_body(lines, idx)
                m_tool = re.search(r"(?m)^\s+tool:\s*([^\s#]+)", block)
                if not m_tool:
                    fail(f"{rel}:{lineno}: taiki-e/install-action missing tool input")
                else:
                    for item in m_tool.group(1).strip("\"'").split(","):
                        if not re.match(r"^[A-Za-z0-9_.-]+@\d+\.\d+\.\d+", item):
                            fail(
                                f"{rel}:{lineno}: install-action tool must pin an exact version "
                                f"(name@X.Y.Z): {item}"
                            )

        # Container build images in workflow matrices must be pinned by digest.
        m_img = re.match(r"^build_image:\s*([^\s#]+)", stripped)
        if m_img:
            image = m_img.group(1).strip("\"'")
            if not DIGEST_RE.search(image):
                fail(f"{rel}:{lineno}: build_image must be pinned with @sha256:<digest>: {image}")

        # pip install commands must install from the pinned requirements file.
        if "pip install" in stripped and "-r .github/requirements-ci.txt" not in stripped:
            fail(
                f"{rel}:{lineno}: pip install must use pinned -r .github/requirements-ci.txt: "
                f"{stripped}"
            )

if errors:
    print("Toolchain version consistency check FAILED:", file=sys.stderr)
    for err in errors:
        print(f"  - {err}", file=sys.stderr)
    sys.exit(1)

print(
    f"Toolchain version consistency check passed "
    f"(Rust {rust_version}, Node.js {node_version}, {len(req_lines)} pinned Python deps)."
)
PY
