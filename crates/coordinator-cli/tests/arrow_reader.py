"""Verify CoordinatorDB Arrow and Parquet output with independent PyArrow readers."""

import datetime
import decimal
import os
import sys
import uuid
import zoneinfo

import pyarrow as pa
import pyarrow.parquet as pq


def main():
    output_format, path = sys.argv[1:3]
    mode = sys.argv[3] if len(sys.argv) > 3 else "simple"
    with open(path, "rb") as source:
        data = source.read()
    if output_format == "arrow_stream":
        reader = pa.ipc.open_stream(pa.BufferReader(data))
        batches = list(reader)
        table = pa.Table.from_batches(batches)
    elif output_format == "arrow_file":
        reader = pa.ipc.open_file(pa.BufferReader(data))
        table = reader.read_all()
    elif output_format == "parquet":
        table = pq.ParquetFile(pa.BufferReader(data)).read()
    else:
        raise AssertionError(output_format)

    if mode == "simple":
        expected = [
            {"id": 1, "name": b"one"},
            {"id": 2, "name": None},
        ]
    elif mode == "empty":
        expected = []
    elif mode == "complex" and output_format == "parquet":
        expected = [{
            "id": 1,
            "tags": [1, 2],
            "pair": {"1": b"x", "2": None},
            "attrs": [(b"a", 1)],
            "d32": decimal.Decimal("12.34"),
            "uuid": uuid.UUID("00112233-4455-6677-8899-aabbccddeeff"),
            "bytes": b"\x00\xff",
            "date": datetime.date(2024, 1, 5),
            "dt64": datetime.datetime(2024, 1, 5, 10, 11, 12, tzinfo=zoneinfo.ZoneInfo("UTC")),
        }]
    elif mode == "decimals" and output_format == "parquet":
        expected = [{
            "d32": decimal.Decimal("12.34"),
            "d64": decimal.Decimal("123.456"),
            "d128": decimal.Decimal("123.4567"),
            "d256": decimal.Decimal("123.45678"),
        }]
    elif mode == "special" and output_format == "parquet":
        expected = [{
            "i128": (-128).to_bytes(16, "little", signed=True),
            "i256": (-256).to_bytes(32, "little", signed=True),
            "u128": (128).to_bytes(16, "little"),
            "u256": (256).to_bytes(32, "little"),
            "ip4": 2130706433,
            "ip6": (1).to_bytes(16, "big"),
            "fs": b"xy",
            "lc": b"low",
            "e8": 1,
            "e16": 2000,
        }]
    else:
        raise AssertionError(mode)
    assert table.to_pylist() == expected, table.to_pylist()
    print(f"PyArrow {pa.__version__} verified {output_format} {mode}: {table.num_rows} rows")
    # PyArrow 25 can hang in its global native thread-pool destructor after verification.
    sys.stdout.flush()
    os._exit(0)


if __name__ == "__main__":
    main()
