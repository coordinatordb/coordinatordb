#!/usr/bin/env python3
"""Adapt reference transport URLs and the SQL fixtures that expose catalog metadata."""

import argparse
import json
from pathlib import Path
import re
import sys
from urllib.parse import urlencode, urlsplit, urlunsplit

ROOT = Path(__file__).resolve().parents[4]
LITERAL = r'"(?:\\.|[^"\\])*"'
COLUMN = re.compile(
    rf"SystemColumn::(new|alias|map_keys|map_values)\(\s*({LITERAL}),\s*"
    rf"({LITERAL}|[A-Z_]+),\s*({LITERAL})\s*,?\s*\)",
    re.DOTALL,
)


def endpoint(base, settings):
    """Append query settings without altering an endpoint's existing query bytes."""
    parts = urlsplit(base)
    if parts.scheme not in {"http", "https"} or not parts.netloc or parts.fragment:
        raise ValueError("REFERENCE_URL must be an HTTP(S) endpoint without a fragment")
    additions = []
    for setting in settings:
        name, separator, value = setting.partition("=")
        if not separator or not name:
            raise ValueError("reference URL settings must use name=value")
        additions.append((name, value))
    query = "&".join(part for part in (parts.query, urlencode(additions)) if part)
    return urlunsplit(parts._replace(path=parts.path or "/", query=query))


def escape_field(value):
    """Encode a String cell using the reference catalog's TSV escaping rules."""
    escapes = {"\\": "\\\\", "\n": "\\n", "\r": "\\r", "\t": "\\t", "\0": "\\0", "'": "\\'"}
    return "".join(escapes.get(char, char) for char in value)


def catalog_contract():
    """Read table and column spellings, types and aliases from the SQL contract."""
    schemas = {}
    for block in Path(__file__).with_name("system_catalog.schema").read_text().strip().split("\n\n"):
        header, *rows = block.splitlines()
        previous, table = header.split("\t")
        columns = {}
        for row in rows:
            old, name, kind, *alias = row.split("\t")
            columns[old] = (name, kind, alias[0] if alias else "")
        schemas[previous] = (table, columns)
    return schemas


def descriptions(sql, body):
    """Check ordered reference columns and alias sources before applying project spellings."""
    match = re.fullmatch(
        r"\s*(?:DESCRIBE|DESC)\s+(?:TABLE\s+)?`?system`?\.`?([a-z_]+)`?\s*;?\s*",
        sql,
        re.IGNORECASE,
    )
    if not match:
        return body
    table = match[1]
    _, contract = catalog_contract()[table]
    source = ROOT / "crates/coordinator-system/src" / f"{table}.rs"
    definition = source.read_text()
    constants = dict(re.findall(rf"const (\w+): &str = ({LITERAL});", definition))
    columns = {
        json.loads(name): (json.loads(constants.get(kind, kind)), json.loads(comment) if method == "new" else "")
        for method, name, kind, comment in COLUMN.findall(definition)
    }
    if [(name, kind) for name, (kind, _) in columns.items()] != [
        (name, kind) for name, kind, _ in contract.values()
    ]:
        raise ValueError(f"provider schema differs from the contract for system.{table}")
    lines = body.split("\n")
    if lines[0].split("\t") != [
        "name", "type", "default_type", "default_expression", "comment", "codec_expression", "ttl_expression"
    ]:
        raise ValueError(f"unexpected DESCRIBE header for system.{table}")
    expected = list(contract)
    if table == "columns":
        # Per-column TTL is covered by the full project contract in system_tables.rs.
        expected.remove("ttl_expression")
    reverse = {name: old for old, (name, _, _) in contract.items()}
    seen = []
    for index in range(2, len(lines)):
        if not lines[index]:
            continue
        cells = lines[index].split("\t")
        if len(cells) != 7:
            raise ValueError(f"unexpected DESCRIBE row for system.{table}")
        old = cells[0]
        if table == "disks" and old in {
            "free_space", "total_space", "unreserved_space", "keep_free_space"
        }:
            if cells[1] != "UInt64":
                raise ValueError("changed reference disk capacity type")
            old += "_gb"
            cells[1] = "Float64"
        if old not in contract:
            raise ValueError(f"unexpected DESCRIBE column for system.{table}: {old}")
        name, kind, alias = contract[old]
        reference_alias = re.sub(r"\w+", lambda m: reverse.get(m[0], m[0]), alias)
        if cells[1:4] != [escape_field(kind), "ALIAS" if alias else "", reference_alias]:
            raise ValueError(f"changed DESCRIBE schema for system.{table}.{old}")
        seen.append(old)
        cells[0], cells[3], cells[4] = name, alias, escape_field(columns[name][1])
        lines[index] = "\t".join(cells)
    if seen != expected:
        raise ValueError(f"incomplete or reordered DESCRIBE schema for system.{table}")
    return "\n".join(lines)


# Only these cases return catalog identifiers as data. Ordinary query cells,
# including user table names and returned SQL, pass through verbatim.
TABLE_ENGINES = ("SELECT name, engine FROM system.tables WHERE database = 'system' "
                 "AND name IN ('databases', 'tables', 'columns', 'parts') ORDER BY name")
COLUMN_COUNTS = ("SELECT table, count() FROM system.columns WHERE database = 'system' "
                 "AND table IN ('databases', 'tables', 'columns', 'parts') GROUP BY table ORDER BY table")
DATABASE_COLUMNS = ("SELECT column, type FROM system.columns WHERE database = 'system' "
                    "AND table = 'databases' ORDER BY position")


def catalog_result(sql, body):
    """Adapt identifier-valued cells of known introspection queries, preserving their types and values."""
    if sql in (TABLE_ENGINES, COLUMN_COUNTS, DATABASE_COLUMNS):
        schemas = catalog_contract()
        names = schemas["databases"][1] if sql == DATABASE_COLUMNS else schemas
        header, types, *rows = body.splitlines()
        renamed = []
        for row in rows:
            name, value = row.split("\t", 1)
            renamed.append(f"{names[name][0]}\t{value}")
        if sql != DATABASE_COLUMNS:
            renamed.sort()
        return "\n".join([header, types, *renamed]) + ("\n" if body.endswith("\n") else "")
    if sql == "SHOW CREATE TABLE system.databases":
        table, columns = catalog_contract()["databases"]
        body = body.replace("CREATE TABLE system.databases", f"CREATE TABLE system.{table}", 1)
        body = re.sub(r"(\\n    )`(\w+)`", lambda m: f"{m[1]}`{columns[m[2]][0]}`", body)
        return re.sub(r"( ALIAS )(\w+)(?=,?\\n)", lambda m: m[1] + columns[m[2]][0], body)
    return descriptions(sql, body)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("url", "describe", "catalog"))
    parser.add_argument("value")
    parser.add_argument("settings", nargs="*")
    args = parser.parse_args()
    try:
        if args.mode == "url":
            print(endpoint(args.value, args.settings))
        elif args.mode == "describe":
            sys.stdout.write(descriptions(args.value, sys.stdin.read()))
        else:
            sys.stdout.write(catalog_result(args.value, sys.stdin.read()))
    except (OSError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
