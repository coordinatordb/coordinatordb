#!/usr/bin/env python3
"""Generate embedded function metadata from the maintained project catalog.

Usage: export_docs.py [CATALOG.json] [--check]
The checked-in catalog is the default input and the source for wording changes.
Reference release numbers describe catalog provenance, not CoordinatorDB releases.
All inputs are validated before any output is written.
"""

import argparse
import json
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
FIELDS = ["description", "syntax", "arguments", "parameters", "returned_value",
          "examples", "introduced_in", "categories", "deterministic", "higher_order"]
# Match the excluded product spelling without embedding it in project content.
EXCLUDED_NAME = re.compile(r"c[l]ick[\W_]*h[o]use", re.IGNORECASE)


def validate(value):
    """Reject excluded wording in decoded keys or values before touching outputs."""
    if isinstance(value, str) and EXCLUDED_NAME.search(value):
        raise ValueError("catalog contains an excluded database product name")
    if isinstance(value, dict):
        for key, item in value.items():
            validate(key)
            validate(item)
    if isinstance(value, list):
        for item in value:
            validate(item)


def raw(value):
    for count in range(1, 16):
        marker = "#" * count
        if '"' + marker not in value:
            return f'r{marker}"{value}"{marker}'
    raise ValueError("cannot encode documentation as a Rust raw string")


def name_key(name):
    """Sort by ASCII-folded bytes, then spelling for stable alias ordering."""
    encoded = name.encode("utf-8")
    return encoded.lower(), encoded


def validate_catalog(catalog):
    """Check record types, unique names, and documentation links before generation."""
    identifiers = set()
    for group in ("documentation", "table_documentation"):
        for row in catalog[group]:
            identifier = row["id"]
            if not isinstance(identifier, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", identifier):
                raise ValueError("invalid documentation identifier")
            if identifier in identifiers:
                raise ValueError(f"duplicate documentation identifier: {identifier}")
            identifiers.add(identifier)
            if type(row["allow_dead_code"]) is not bool:
                raise ValueError(f"invalid documentation flag: {identifier}")
            for field in FIELDS:
                value = row[field]
                if field in ("deterministic", "higher_order"):
                    valid = value is None or type(value) is bool
                else:
                    valid = isinstance(value, str)
                if not valid:
                    raise ValueError(f"invalid documentation field: {identifier}.{field}")
    if not catalog["names"]:
        raise ValueError("function catalog must not be empty")
    names = set()
    for row in catalog["names"]:
        name = row["name"]
        if not isinstance(name, str) or not name or name in names:
            raise ValueError("invalid or duplicate function name")
        names.add(name)
        if row["kind"] not in {"Scalar", "Aggregate", "Window", "Table", "SpecialForm"}:
            raise ValueError(f"invalid function kind: {name}")
        if row["documentation"] not in identifiers:
            raise ValueError(f"unknown documentation for function: {name}")
        if not isinstance(row["alias_to"], str):
            raise ValueError(f"invalid function alias: {name}")
        for flag in ("case_insensitive", "allow_readonly"):
            if type(row[flag]) is not bool:
                raise ValueError(f"invalid function flag: {name}.{flag}")


def documents(rows, header):
    out = [header]
    for row in rows:
        if row["id"] == "EMPTY_DOCUMENTATION":
            out.append("/** Empty cells for functions without public documentation. */")
        if row["allow_dead_code"]:
            out.append("#[allow(dead_code)]")
        out.append(f"pub static {row['id']}: FunctionDocumentation = FunctionDocumentation {{")
        for field in FIELDS:
            value = row[field]
            if field in ("deterministic", "higher_order"):
                literal = "None" if value is None else f"Some({str(value).lower()})"
            else:
                literal = raw(value)
            out.append(f"    {field}: {literal},")
        out.extend(["};", ""])
    return "\n".join(out)


NAMES_HEADER = "/*! Function names, case rules, and documentation generated from the project catalog. */\nuse std::borrow::Cow;\n\nuse crate::documentation::*;\nuse crate::table_documentation::*;\n\n/** The namespace of a public function name. */\n#[derive(Debug, Clone, Copy, PartialEq, Eq)]\npub enum FunctionKind {\n    Scalar,\n    Aggregate,\n    Window,\n    Table,\n    SpecialForm,\n}\n\n/** One public function name and its introspection metadata. */\n#[derive(Debug)]\npub struct FunctionName {\n    pub name: &'static str,\n    pub kind: FunctionKind,\n    pub case_insensitive: bool,\n    pub alias_to: &'static str,\n    pub documentation: &'static FunctionDocumentation,\n    pub allow_readonly: bool,\n}\n\n/** The supported names' reference metadata; lookup is logarithmic without allocation. */\n"
NAMES_TAIL = "\n\nfn entry(name: &str) -> Option<&'static FunctionName> {\n    let index = FUNCTION_NAMES\n        .binary_search_by(|entry| {\n            entry\n                .name\n                .bytes()\n                .map(|b| b.to_ascii_lowercase())\n                .cmp(name.bytes().map(|b| b.to_ascii_lowercase()))\n        })\n        .ok()?;\n    let entry = &FUNCTION_NAMES[index];\n    (entry.case_insensitive || entry.name == name).then_some(entry)\n}\n/** Canonical spelling when name obeys the function's own case rule, else None. */\npub fn canonical_function_name(name: &str) -> Option<&'static str> {\n    entry(name).map(|entry| entry.name)\n}\n/** Registry key with case folding only for names whose contract permits it. */\npub(crate) fn function_key(name: &str) -> Cow<'_, str> {\n    match entry(name) {\n        Some(entry) if entry.case_insensitive => Cow::Owned(entry.name.to_ascii_lowercase()),\n        Some(entry) => Cow::Borrowed(entry.name),\n        None => Cow::Borrowed(name),\n    }\n}\n\n#[cfg(test)]\nmod tests;\n"
DOC_HEADER = """/*! Embedded function documentation generated from the project catalog. */
/** Documentation shared by a function and, where native, its aliases. */
#[derive(Debug)]
pub struct FunctionDocumentation {
    pub description: &'static str,
    pub syntax: &'static str,
    pub arguments: &'static str,
    pub parameters: &'static str,
    pub returned_value: &'static str,
    pub examples: &'static str,
    pub introduced_in: &'static str,
    pub categories: &'static str,
    pub deterministic: Option<bool>,
    pub higher_order: Option<bool>,
}
"""
TABLE_HEADER = """/*! Embedded table-function documentation generated from the project catalog. */
use crate::documentation::FunctionDocumentation;
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("catalog", nargs="?", type=Path, default=Path(__file__).with_name("catalog.json"))
    parser.add_argument("--check", action="store_true", help="Compare generated content without writing")
    args = parser.parse_args()
    try:
        catalog = json.loads(args.catalog.read_text())
        validate(catalog)
        validate_catalog(catalog)
        out = [NAMES_HEADER + "pub const FUNCTION_NAMES: &[FunctionName] = &["]
        for row in sorted(catalog["names"], key=lambda row: name_key(row["name"])):
            out.append("    FunctionName {")
            for field in ("name", "kind", "case_insensitive", "alias_to", "documentation", "allow_readonly"):
                value = row[field]
                if field == "kind":
                    literal = f"FunctionKind::{value}"
                elif field == "documentation":
                    literal = f"&{value}"
                else:
                    literal = json.dumps(value, ensure_ascii=False)
                out.append(f"        {field}: {literal},")
            out.append("    },")
        outputs = {
            ROOT / "src/documentation.rs": documents(catalog["documentation"], DOC_HEADER),
            ROOT / "src/table_documentation.rs": documents(catalog["table_documentation"], TABLE_HEADER),
            ROOT / "src/names.rs": "\n".join(out) + "\n];" + NAMES_TAIL,
        }
        outputs = {
            path: subprocess.run(
                ["rustfmt", "--edition=2024", "--emit=stdout"],
                input=content, capture_output=True, text=True, check=True,
            ).stdout
            for path, content in outputs.items()
        }
    except (ValueError, KeyError, TypeError, OSError, subprocess.CalledProcessError) as error:
        parser.error(str(error))
    for path, content in outputs.items():
        if args.check:
            if path.read_text() != content:
                sys.exit(f"generated file differs: {path}")
        else:
            path.write_text(content)


if __name__ == "__main__":
    main()
