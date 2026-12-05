"""Read simple CoordinatorDB output with decoders independent of its Rust writers."""

import csv
import io
import json
import pathlib
import struct
import subprocess
import sys

import msgpack
import numpy as np


def read_varint(data, offset):
    value = 0
    shift = 0
    while True:
        assert offset < len(data), "truncated unsigned varint"
        byte = data[offset]
        offset += 1
        value |= (byte & 0x7F) << shift
        if byte < 0x80:
            return value, offset
        shift += 7
        assert shift < 64, "oversized unsigned varint"


def read_string(data, offset):
    length, offset = read_varint(data, offset)
    end = offset + length
    assert end <= len(data), "truncated binary string"
    return data[offset:end].decode(), end


def read_nullable_string(data, offset):
    assert offset < len(data), "truncated NULL flag"
    null = data[offset]
    offset += 1
    assert null in (0, 1), "invalid NULL flag"
    if null:
        return None, offset
    return read_string(data, offset)


def read_binary_blocks(data):
    offset = 0
    columns, offset = read_varint(data, offset)
    rows, offset = read_varint(data, offset)
    assert (columns, rows) == (2, 2), (columns, rows)
    first_name, offset = read_string(data, offset)
    first_type, offset = read_string(data, offset)
    assert (first_name, first_type) == ("id", "Int32")
    identifiers = struct.unpack_from("<2i", data, offset)
    offset += 8
    second_name, offset = read_string(data, offset)
    second_type, offset = read_string(data, offset)
    assert (second_name, second_type) == ("name", "Nullable(String)")
    nulls = data[offset:offset + rows]
    assert len(nulls) == rows and set(nulls) <= {0, 1}, nulls
    offset += rows
    names = []
    for _ in range(rows):
        name, offset = read_string(data, offset)
        names.append(name)
    assert offset == len(data), "trailing binary_column_blocks bytes"
    return [
        [identifier, None if null else name]
        for identifier, null, name in zip(identifiers, nulls, names)
    ]


def read_binary_rows(data, with_types):
    offset = 0
    columns, offset = read_varint(data, offset)
    assert columns == 2, columns
    names = []
    for _ in range(columns):
        name, offset = read_string(data, offset)
        names.append(name)
    assert names == ["id", "name"], names
    if with_types:
        types = []
        for _ in range(columns):
            type_name, offset = read_string(data, offset)
            types.append(type_name)
        assert types == ["Int32", "Nullable(String)"], types
    rows = []
    while offset < len(data):
        assert offset + 4 <= len(data), "truncated Int32"
        identifier = struct.unpack_from("<i", data, offset)[0]
        offset += 4
        name, offset = read_nullable_string(data, offset)
        rows.append([identifier, name])
    return rows


def read_records(data):
    rows = []
    current = None
    for line in data.decode().splitlines():
        if line.startswith("Row "):
            current = []
            rows.append(current)
        elif line and not set(line) <= {"─"}:
            current.append(line.split(": ", 1)[1])
    return rows


def main():
    output_format, path = sys.argv[1:3]
    data = pathlib.Path(path).read_bytes()
    if output_format == "numpy":
        with open(path, "rb") as source:
            actual = np.load(source, allow_pickle=False).tolist()
        expected = [1, 2]
    elif output_format == "message_pack":
        unpacker = msgpack.Unpacker(raw=False, strict_map_key=False)
        unpacker.feed(data)
        actual = list(unpacker)
        expected = [[1, b"one"], [2, None]]
    elif output_format == "protobuf":
        schema = pathlib.Path(__file__).parents[2] / "coordinator/tests/golden/formats"
        actual = []
        offset = 0
        while offset < len(data):
            length, offset = read_varint(data, offset)
            end = offset + length
            assert end <= len(data), "truncated Protobuf message"
            decoded = subprocess.run(
                [
                    "protoc",
                    f"--proto_path={schema}",
                    "--decode=Event",
                    "simple.proto",
                ],
                input=data[offset:end],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                check=True,
            )
            actual.append(decoded.stdout.decode())
            offset = end
        expected = ['id: 1\nname: "one"\n', "id: 2\n"]
    elif output_format.startswith("csv"):
        actual = list(csv.reader(io.StringIO(data.decode(), newline="")))
        expected = [["1", "one"], ["2", "\\N"]]
        if output_format == "csv_with_column_names_and_types":
            expected.insert(0, ["Int32", "Nullable(String)"])
        if output_format != "csv":
            expected.insert(0, ["id", "name"])
    elif output_format == "json_lines":
        actual = [json.loads(line) for line in data.decode().splitlines()]
        expected = [{"id": 1, "name": "one"}, {"id": 2, "name": None}]
    elif output_format.startswith("tsv"):
        actual = [line.split("\t") for line in data.decode().splitlines()]
        null = "NULL" if output_format == "tsv" else "\\N"
        expected = [["1", "one"], ["2", null]]
        if output_format == "tsv_with_column_names_and_types":
            expected.insert(0, ["Int32", "Nullable(String)"])
        if output_format != "tsv":
            expected.insert(0, ["id", "name"])
    elif output_format in ("binary_rows_with_column_names", "binary_rows_with_column_names_and_types"):
        actual = read_binary_rows(data, output_format == "binary_rows_with_column_names_and_types")
        expected = [[1, "one"], [2, None]]
    elif output_format == "binary_column_blocks":
        actual = read_binary_blocks(data)
        expected = [[1, "one"], [2, None]]
    elif output_format == "table":
        actual = [
            [cell.strip() for cell in line.strip("│").split("│")]
            for line in data.decode().splitlines()
            if line.startswith("│")
        ]
        expected = [["1", "one"], ["2", "ᴺᵁᴸᴸ"]]
    elif output_format == "one_field_per_line":
        actual = read_records(data)
        expected = [["1", "one"], ["2", "NULL"]]
    else:
        raise AssertionError(output_format)
    assert actual == expected, actual
    print(f"Independent decoder verified {output_format}: {len(actual)} rows/messages")


if __name__ == "__main__":
    main()
