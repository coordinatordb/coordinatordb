#!/usr/bin/env python3
"""Generate small independent binary fixtures and their checked-in manifest."""

from __future__ import annotations

import argparse
import hashlib
import importlib
import shutil
import re
from pathlib import Path
import struct
import subprocess
import tempfile
import uuid

ROOT = Path(__file__).resolve().parent
SCHEMA_ROOT: Path

from sanitize_parquet import sanitize_parquet


def write(name: str, data: bytes) -> None:
    (ROOT / name).write_bytes(data)


def ecosystem_fixtures() -> dict[str, tuple[str, str, str, int]]:
    arrow_producer = f"pyarrow {pa.__version__}"
    entries = {}

    def write_arrow(name: str, schema: pa.Schema, batches: list[pa.RecordBatch], structure: str) -> None:
        rows = sum(batch.num_rows for batch in batches)
        for suffix, open_stream in (("arrow", ipc.new_file), ("arrowstream", ipc.new_stream)):
            filename = f"{name}.{suffix}"
            with pa.OSFile(str(ROOT / filename), "wb") as sink:
                with open_stream(sink, schema) as writer:
                    for batch in batches:
                        writer.write_batch(batch)
            entries[filename] = (
                arrow_producer,
                "arrow_file" if suffix == "arrow" else "arrow_stream",
                structure,
                rows,
            )

    def write_parquet(name: str, schema: pa.Schema, batches: list[pa.RecordBatch], structure: str, compression: str | dict[str, str] = "NONE") -> None:
        filename = f"{name}.parquet"
        pq.write_table(
            pa.Table.from_batches(batches, schema=schema),
            ROOT / filename,
            row_group_size=1,
            compression=compression,
        )
        entries[filename] = (arrow_producer, "parquet", structure, sum(batch.num_rows for batch in batches))

    schema = pa.schema([pa.field("id", pa.int32(), False), pa.field("name", pa.string(), True)])
    batches = [
        pa.record_batch([pa.array([1], pa.int32()), pa.array(["one"])], schema=schema),
        pa.record_batch([pa.array([2], pa.int32()), pa.array([None])], schema=schema),
    ]
    shared_structure = "id Int32, name Nullable(String)"
    write_arrow("simple", schema, batches, shared_structure)
    write_arrow("empty", schema, [], shared_structure)
    write_parquet("simple", schema, batches, shared_structure)
    write_parquet("simple_gzip", schema, batches, shared_structure, "GZIP")
    write_parquet("simple_zstd", schema, batches, shared_structure, "ZSTD")
    write_parquet("simple_snappy", schema, batches, shared_structure, "SNAPPY")
    write_parquet("mixed_snappy", schema, batches, shared_structure, {"id": "NONE", "name": "SNAPPY"})
    write_parquet("empty", schema, [], shared_structure)

    reordered = pa.schema([schema.field(1), schema.field(0)])
    reordered_batches = [pa.record_batch([batch.column(1), batch.column(0)], schema=reordered) for batch in batches]
    write_arrow(
        "reordered",
        reordered,
        reordered_batches,
        "name Nullable(String), id Int32",
    )
    write_parquet("reordered", reordered, reordered_batches, "name Nullable(String), id Int32")
    missing_schema = pa.schema([schema.field(0)])
    missing_batches = [pa.record_batch([batch.column(0)], schema=missing_schema) for batch in batches]
    write_arrow("missing", missing_schema, missing_batches, "id Int32")
    write_parquet("missing", missing_schema, missing_batches, "id Int32")

    dictionary_schema = pa.schema([
        pa.field("id", pa.int32(), False),
        pa.field("name", pa.dictionary(pa.int16(), pa.string()), True),
    ])
    dictionary_values = pa.array(["one", "two"])
    dictionary_batches = [
        pa.record_batch([
            pa.array([1], pa.int32()),
            pa.DictionaryArray.from_arrays(pa.array([0], pa.int16()), dictionary_values),
        ], schema=dictionary_schema),
        pa.record_batch([
            pa.array([2, 2], pa.int32()),
            pa.DictionaryArray.from_arrays(pa.array([None, 1], pa.int16()), dictionary_values),
        ], schema=dictionary_schema),
    ]
    write_arrow(
        "dictionary",
        dictionary_schema,
        dictionary_batches,
        "id Int32, name LowCardinality(Nullable(String))",
    )

    nested_schema = pa.schema([
        pa.field("id", pa.int32(), False),
        pa.field("tags", pa.list_(pa.int16()), False),
        pa.field("pair", pa.struct([pa.field("x", pa.string(), False), pa.field("y", pa.uint8(), True)]), False),
        pa.field("attrs", pa.map_(pa.string(), pa.uint16()), False),
    ])
    nested_batch = pa.record_batch([
        pa.array([1], pa.int32()),
        pa.array([[1, 2]], pa.list_(pa.int16())),
        pa.array([{"x": "x", "y": None}], nested_schema.field("pair").type),
        pa.array([{"a": 1, "b": 2}], nested_schema.field("attrs").type),
    ], schema=nested_schema)
    write_arrow(
        "nested",
        nested_schema,
        [nested_batch],
        "id Int32, tags Array(Int16), pair Tuple(x String, y Nullable(UInt8)), attrs Map(String, UInt16)",
    )

    uuid_metadata = {b"ARROW:extension:name": b"arrow.uuid", b"ARROW:extension:metadata": b""}
    types_schema = pa.schema([
        pa.field("i64", pa.int64(), False),
        pa.field("u64", pa.uint64(), False),
        pa.field("d32", pa.decimal128(8, 2), False),
        pa.field("d64", pa.decimal128(18, 3), False),
        pa.field("d128", pa.decimal128(38, 4), False),
        pa.field("d256", pa.decimal256(76, 5), False),
        pa.field("uuid", pa.binary(16), False, metadata=uuid_metadata),
        pa.field("bytes", pa.binary(), False),
        pa.field("a", pa.list_(pa.field("item", pa.int16(), True)), False),
        pa.field("date", pa.date32(), False),
        pa.field("dt64", pa.timestamp("ms", tz="UTC"), False),
        pa.field("time64", pa.time64("us"), False),
        pa.field("interval", pa.duration("us"), False),
    ])
    import datetime
    import decimal

    types_batch = pa.record_batch([
        pa.array([-64], pa.int64()),
        pa.array([2**64 - 1], pa.uint64()),
        pa.array([decimal.Decimal("12.34")], pa.decimal128(8, 2)),
        pa.array([decimal.Decimal("123.456")], pa.decimal128(18, 3)),
        pa.array([decimal.Decimal("123.4567")], pa.decimal128(38, 4)),
        pa.array([decimal.Decimal("123.45678")], pa.decimal256(76, 5)),
        pa.array([uuid.UUID("00112233-4455-6677-8899-aabbccddeeff").bytes], pa.binary(16)),
        pa.array([b"\x00\xff"], pa.binary()),
        pa.array([[1, None]], pa.list_(pa.field("item", pa.int16(), True))),
        pa.array([datetime.date(2024, 1, 5)], pa.date32()),
        pa.array([datetime.datetime(2024, 1, 5, 10, 11, 12, tzinfo=datetime.timezone.utc)], pa.timestamp("ms", tz="UTC")),
        pa.array([datetime.time(10, 11, 12)], pa.time64("us")),
        pa.array([datetime.timedelta(microseconds=7)], pa.duration("us")),
    ], schema=types_schema)
    types_structure = "i64 Int64, u64 UInt64, d32 Decimal(8, 2), d64 Decimal(18, 3), d128 Decimal(38, 4), d256 Decimal(76, 5), uuid UUID, bytes String, a Array(Nullable(Int16)), date Date32, dt64 DateTime64(3, 'UTC'), time64 Time64(6), interval IntervalMicrosecond"
    write_arrow("types", types_schema, [types_batch], types_structure)
    write_parquet("types", types_schema, [types_batch], types_structure)
    write_parquet("nested", nested_schema, [nested_batch], "id Int32, tags Array(Int16), pair Tuple(x String, y Nullable(UInt8)), attrs Map(String, UInt16)")

    scalars_schema = pa.schema([
        pa.field("i8", pa.int8(), False), pa.field("i16", pa.int16(), False),
        pa.field("i32", pa.int32(), False), pa.field("i64", pa.int64(), False),
        pa.field("u8", pa.uint8(), False), pa.field("u16", pa.uint16(), False),
        pa.field("u32", pa.uint32(), False), pa.field("u64", pa.uint64(), False),
        pa.field("f32", pa.float32(), False), pa.field("f64", pa.float64(), False),
        pa.field("b", pa.bool_(), False), pa.field("date", pa.date32(), False),
        pa.field("dt", pa.timestamp("s", tz="UTC"), False),
        pa.field("dt_us", pa.timestamp("us", tz="UTC"), False),
        pa.field("dt_ns", pa.timestamp("ns", tz="UTC"), False),
        pa.field("time", pa.time32("s"), False), pa.field("time_ms", pa.time32("ms"), False),
        pa.field("time_us", pa.time64("us"), False), pa.field("time_ns", pa.time64("ns"), False),
        pa.field("duration_s", pa.duration("s"), False), pa.field("duration_ms", pa.duration("ms"), False),
        pa.field("duration_us", pa.duration("us"), False), pa.field("duration_ns", pa.duration("ns"), False),
    ])
    scalars_batch = pa.record_batch([
        pa.array([-8], pa.int8()), pa.array([-16], pa.int16()), pa.array([-32], pa.int32()), pa.array([-64], pa.int64()),
        pa.array([8], pa.uint8()), pa.array([16], pa.uint16()), pa.array([32], pa.uint32()), pa.array([64], pa.uint64()),
        pa.array([1.5], pa.float32()), pa.array([2.5], pa.float64()), pa.array([True], pa.bool_()),
        pa.array([datetime.date(2024, 1, 5)], pa.date32()),
        pa.array([datetime.datetime(2024, 1, 5, 10, 11, 12, tzinfo=datetime.timezone.utc)], pa.timestamp("s", tz="UTC")),
        pa.array([datetime.datetime(2024, 1, 5, 10, 11, 12, tzinfo=datetime.timezone.utc)], pa.timestamp("us", tz="UTC")),
        pa.array([1704449472123456789], pa.timestamp("ns", tz="UTC")),
        pa.array([36612], pa.time32("s")), pa.array([36612123], pa.time32("ms")),
        pa.array([36612123456], pa.time64("us")), pa.array([36612123456789], pa.time64("ns")),
        pa.array([1], pa.duration("s")), pa.array([2], pa.duration("ms")),
        pa.array([3], pa.duration("us")), pa.array([4], pa.duration("ns")),
    ], schema=scalars_schema)
    scalars_structure = "i8 Int8, i16 Int16, i32 Int32, i64 Int64, u8 UInt8, u16 UInt16, u32 UInt32, u64 UInt64, f32 Float32, f64 Float64, b Bool, date Date32, dt DateTime64(3, 'UTC'), dt_us DateTime64(6, 'UTC'), dt_ns DateTime64(9, 'UTC'), time Time64(3), time_ms Time64(3), time_us Time64(6), time_ns Time64(9), duration_s IntervalSecond, duration_ms IntervalMillisecond, duration_us IntervalMicrosecond, duration_ns IntervalNanosecond"
    write_parquet("scalars", scalars_schema, [scalars_batch], scalars_structure)

    for suffix, format_name in (("arrow", "arrow_file"), ("arrowstream", "arrow_stream")):
        for case, structure, rows in (
            ("simple", "id Int32, name Nullable(String)", 2),
            ("reordered", "name Nullable(String), id Int32", 2),
            ("empty", "id Int32, name Nullable(String)", 0),
            ("nested", "id Int32, tags Array(UInt16), pair Tuple(String, Nullable(UInt8))", 1),
            ("types", "i32 Int32, u64 UInt64, d32 Decimal(8, 2), d64 Decimal(18, 3), d128 Decimal(38, 4), d256 Decimal(76, 5), uuid UUID, m Map(String, UInt16), bytes String, a Array(Nullable(Int16))", 1),
            ("scalars", "i8 Int8, i16 Int16, i32 Int32, i64 Int64, i128 Int128, i256 Int256, u8 UInt8, u16 UInt16, u32 UInt32, u64 UInt64, u128 UInt128, u256 UInt256, f32 Float32, f64 Float64, bf BFloat16, b Bool, date Date, date32 Date32, dt DateTime('UTC'), dt64 DateTime64(3, 'UTC'), time Time, time64 Time64(6), ip4 IPv4, ip6 IPv6, fs FixedString(2), lc LowCardinality(String), e8 Enum8('on' = 1, 'off' = 2), e16 Enum16('up' = 1000, 'down' = 2000)", 1),
            ("multi", "id Int32, name Nullable(String)", 2),
            ("dictionary", "id Int32, name LowCardinality(Nullable(String))", 2),
        ):
            name = f"reference_{case}.{suffix}"
            if (ROOT / name).exists():
                entries[name] = ("Reference 26.8.34.13", format_name, structure, rows)

    for case, structure, rows in (
        ("simple", "id Int32, name Nullable(String)", 2),
        ("reordered", "name Nullable(String), id Int32", 2),
        ("empty", "id Int32, name Nullable(String)", 0),
        ("nested", "id Int32, tags Array(UInt16), pair Tuple(String, Nullable(UInt8))", 1),
        ("types", "i32 Int32, u64 UInt64, d32 Decimal(8, 2), d64 Decimal(18, 3), d128 Decimal(38, 4), d256 Decimal(76, 5), uuid UUID, m Map(String, UInt16), bytes String, a Array(Nullable(Int16))", 1),
        ("multi", "id Int32, name Nullable(String)", 2),
    ):
        name = f"reference_{case}.parquet"
        if (ROOT / name).exists():
            entries[name] = ("Reference 26.8.34.13", "parquet", structure, rows)

    write("simple.msgpack", b"".join(msgpack.packb(row) for row in ([1, "one"], [2, None])))
    np.save(ROOT / "simple.npy", np.array([1, 2], dtype="<i4"), allow_pickle=False)

    with tempfile.TemporaryDirectory(prefix="coordinator-format-golden-") as temporary:
        subprocess.run(
            ["protoc", "--python_out", temporary, "--proto_path", SCHEMA_ROOT, SCHEMA_ROOT / "simple.proto"],
            check=True,
        )
        import sys

        sys.path.insert(0, temporary)
        try:
            module = importlib.import_module("simple_pb2")
        finally:
            sys.path.pop(0)
        messages = []
        for identifier, name in ((1, "one"), (2, "")):
            event = module.Event(id=identifier, name=name)
            payload = event.SerializeToString()
            messages.append(bytes([len(payload)]) + payload)
        write("simple.protobuf", b"".join(messages))

    entries.update({
        "simple.msgpack": (f"msgpack {'.'.join(map(str, msgpack.version))}", "message_pack", "id Int32, name Nullable(String)", 2),
        "simple.npy": (f"numpy {np.__version__}", "numpy", "id Int32", 2),
        "simple.protobuf": (
            f"protoc {subprocess.check_output(['protoc', '--version'], text=True).strip().removeprefix('libprotoc ')}",
            "protobuf",
            "id Int32, name String",
            2,
        ),
    })
    return entries


def protobuf_fixtures() -> dict[str, tuple[str, str, str, int]]:
    with tempfile.TemporaryDirectory(prefix="coordinator-protobuf-golden-") as temporary:
        subprocess.run(
            [
                "protoc",
                "--python_out",
                temporary,
                "--proto_path",
                SCHEMA_ROOT,
                SCHEMA_ROOT / "complex2.proto",
                SCHEMA_ROOT / "complex3.proto",
                SCHEMA_ROOT / "unknown.proto",
            ],
            check=True,
        )
        import sys

        sys.path.insert(0, temporary)
        try:
            import complex2_pb2
            import complex3_pb2
            import unknown_pb2

            modules = (complex2_pb2, complex3_pb2)
            for module in modules:
                messages = []
                for populated in (True, False):
                    event = module.Event(id=1 if populated else 2, enabled=False)
                    if populated:
                        event.name = "one"
                        event.child.x = 7
                        event.child.y.extend(["a", "b"])
                        event.tags.extend([1, 2, 3])
                        event.optional_text = "present"
                        event.enabled = False
                        event.attrs.update({"a": 1, "b": 2})
                        event.birth_date = 20240105
                    payload = event.SerializeToString()
                    messages.append(_varint(len(payload)) + payload)
                write(f"{module.__name__.removesuffix('_pb2')}.protobuf", b"".join(messages))
            event = unknown_pb2.Event(id=3, name="unknown", unknown="ignored")
            payload = event.SerializeToString()
            write("unknown.protobuf", _varint(len(payload)) + payload)
        finally:
            sys.path.pop(0)
    producer = f"protoc {subprocess.check_output(['protoc', '--version'], text=True).strip().removeprefix('libprotoc ')}"
    structure = "id Int32, name String, child Tuple(x Nullable(Int32), y Array(String)), tags Array(UInt32), optional_text Nullable(String), enabled Bool, attrs Map(String, UInt32), birthDate UInt32"
    return {
        "complex2.protobuf": (producer, "protobuf", structure, 2),
        "complex3.protobuf": (producer, "protobuf", structure, 2),
        "unknown.protobuf": (producer, "protobuf", "id Int32, name String", 1),
    }


def _varint(value: int) -> bytes:
    out = bytearray()
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def msgpack_fixtures() -> dict[str, tuple[str, str, str, int]]:
    producer = f"msgpack {'.'.join(map(str, msgpack.version))}"
    widths = b"".join(
        [
            bytes([0x9A]),
            bytes([0xCC, 1]),
            bytes([0xCD]) + struct.pack(">H", 2),
            bytes([0xCE]) + struct.pack(">I", 3),
            bytes([0xCF]) + struct.pack(">Q", 4),
            bytes([0xD0]) + struct.pack(">b", -5),
            bytes([0xD1]) + struct.pack(">h", -6),
            bytes([0xD2]) + struct.pack(">i", -7),
            bytes([0xD3]) + struct.pack(">q", -8),
            bytes([0xCA]) + struct.pack(">f", 1.5),
            bytes([0xCB]) + struct.pack(">d", 2.5),
        ]
    )
    write("python_widths.msgpack", widths)
    write(
        "python_nested.msgpack",
        msgpack.packb([[1, 2], {"a": 3}, b"\x00\xff"]),
    )
    identifier = uuid.UUID("00112233-4455-6677-8899-aabbccddeeff")
    write("python_uuid_ext.msgpack", msgpack.packb([msgpack.ExtType(2, identifier.bytes)]))
    write("python_uuid_string.msgpack", msgpack.packb([str(identifier)]))
    return {
        "python_widths.msgpack": (
            producer,
            "message_pack",
            "u8 UInt8, u16 UInt16, u32 UInt32, u64 UInt64, i8 Int8, i16 Int16, i32 Int32, i64 Int64, f32 Float32, f64 Float64",
            1,
        ),
        "python_nested.msgpack": (
            producer,
            "message_pack",
            "a Array(UInt8), m Map(String, UInt8), bytes String",
            1,
        ),
        "python_uuid_ext.msgpack": (producer, "message_pack", "uuid UUID", 1),
        "python_uuid_string.msgpack": (producer, "message_pack", "uuid UUID", 1),
    }


def reference_msgpack_fixtures() -> dict[str, tuple[str, str, str, int]]:
    producer = "Reference 26.8.34.13"
    return {
        "reference_simple.msgpack": (producer, "message_pack", "id Int32, name Nullable(String)", 2),
        "reference_nested.msgpack": (
            producer,
            "message_pack",
            "id Int32, tags Array(UInt16), pair Tuple(String, Nullable(UInt8))",
            1,
        ),
        "reference_types.msgpack": (
            producer,
            "message_pack",
            "i32 Int32, u64 UInt64, d32 Decimal(8, 2), d64 Decimal(18, 3), d128 Decimal(38, 4), d256 Decimal(76, 5), uuid UUID, m Map(String, UInt16), bytes String, a Array(Nullable(Int16))",
            1,
        ),
        "reference_scalars.msgpack": (
            producer,
            "message_pack",
            "i8 Int8, i16 Int16, i32 Int32, i64 Int64, i128 Int128, i256 Int256, u8 UInt8, u16 UInt16, u32 UInt32, u64 UInt64, u128 UInt128, u256 UInt256, f32 Float32, f64 Float64, b Bool, date Date, date32 Date32, dt DateTime('UTC'), dt64 DateTime64(3, 'UTC'), ip4 IPv4, ip6 IPv6, fs FixedString(2), lc LowCardinality(String), e8 Enum8('on' = 1, 'off' = 2), e16 Enum16('up' = 1000, 'down' = 2000)",
            1,
        ),
        "reference_uuid_string.msgpack": (producer, "message_pack", "uuid UUID", 1),
    }


def numpy_fixtures() -> dict[str, tuple[str, str, str, int]]:
    entries = {}
    producer = f"numpy {np.__version__}"

    def save(name: str, array: np.ndarray, structure: str, version: tuple[int, int] = (1, 0)) -> None:
        with (ROOT / name).open("wb") as output:
            np.lib.format.write_array(output, array, version=version, allow_pickle=False)
        entries[name] = (producer, "numpy", structure, int(array.shape[0]))

    save("v2.npy", np.array([1, -1], dtype="<i2"), "array Int16", (2, 0))
    save("v3.npy", np.array([True, False], dtype=np.bool_), "array Bool", (3, 0))
    save("big_endian.npy", np.array([1, -2], dtype=">i4"), "array Int32")
    save("big_endian_float.npy", np.array([1.5, -2.5], dtype=">f8"), "array Float64")
    nested = np.arange(1, 9, dtype="<i4").reshape(2, 2, 2)
    save("nested.npy", nested, "array Array(Array(Int32))")
    save("fortran.npy", np.asfortranarray(nested), "array Array(Array(Int32))")
    save("empty.npy", np.array([], dtype="<i4"), "array Int32")
    save("empty_inner.npy", np.empty((2, 0, 3), dtype="<f8"), "array Array(Array(Float64))")
    for name, dtype, structure, values in [
        ("int8.npy", "i1", "Int8", [-1, 2]),
        ("int16.npy", "<i2", "Int16", [-2, 3]),
        ("int64.npy", "<i8", "Int64", [-3, 4]),
        ("uint8.npy", "u1", "UInt8", [1, 2]),
        ("uint16.npy", "<u2", "UInt16", [2, 3]),
        ("uint32.npy", "<u4", "UInt32", [3, 4]),
        ("uint64.npy", "<u8", "UInt64", [4, 5]),
        ("float32.npy", "<f4", "Float32", [1.5, -2.5]),
        ("float64.npy", "<f8", "Float64", [2.5, -3.5]),
        ("bool.npy", np.bool_, "Bool", [True, False]),
    ]:
        save(name, np.array(values, dtype=dtype), f"array {structure}")

    object_array = np.array([], dtype=object)
    with (ROOT / "object.npy").open("wb") as output:
        np.lib.format.write_array_header_1_0(
            output, np.lib.format.header_data_from_array_1_0(object_array)
        )
    entries["object.npy"] = (producer, "numpy", "array Unsupported(Object)", 0)
    return entries


def manifest(entries: dict[str, tuple[str, str, str, int]]) -> None:
    lines = ["fixture\tproducer\tformat\tstructure\trows\tsha256"]
    for name, (producer, format_name, structure, rows) in sorted(entries.items()):
        data = (ROOT / name).read_bytes()
        if re.search(rb"c[l]ick[\W_]*h[o]use", data, re.IGNORECASE):
            raise ValueError(f"fixture contains excluded producer wording: {name}")
        digest = hashlib.sha256(data).hexdigest()
        lines.append(f"{name}\t{producer}\t{format_name}\t{structure}\t{rows}\t{digest}")
    write("manifest.tsv", ("\n".join(lines) + "\n").encode())


def main() -> None:
    global SCHEMA_ROOT, msgpack, np, pa, ipc, pq
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--schema-dir", type=Path, required=True, help="Externally supplied protocol schemas")
    args = parser.parse_args()
    SCHEMA_ROOT = args.schema_dir.resolve()
    for name in ("simple", "complex2", "complex3", "unknown"):
        if not (SCHEMA_ROOT / f"{name}.proto").is_file():
            parser.error(f"missing schema: {SCHEMA_ROOT / (name + '.proto')}")
    if not shutil.which("protoc"):
        parser.error("protoc is required")
    # Check supplied schema syntax before writing any fixture or copying schema files.
    with tempfile.TemporaryDirectory(prefix="coordinator-schema-check-") as temporary:
        subprocess.run(
            ["protoc", "--proto_path", str(SCHEMA_ROOT), "--descriptor_set_out",
             str(Path(temporary) / "schemas.pb")]
            + [str(SCHEMA_ROOT / f"{name}.proto") for name in ("simple", "complex2", "complex3", "unknown")],
            check=True,
        )
    import msgpack
    import numpy as np
    import pyarrow as pa
    import pyarrow.ipc as ipc
    import pyarrow.parquet as pq
    from google.protobuf import descriptor as _descriptor

    for name in ("simple", "complex2", "complex3", "unknown"):
        write(f"{name}.proto", (SCHEMA_ROOT / f"{name}.proto").read_bytes())
    for path in ROOT.glob("reference_*.parquet"):
        sanitize_parquet(path)
    entries = ecosystem_fixtures()
    entries.update(protobuf_fixtures())
    entries.update(msgpack_fixtures())
    entries.update(reference_msgpack_fixtures())
    entries.update(numpy_fixtures())
    formats = [
        ("rowbinary", "binary_rows"),
        ("native", "binary_column_blocks"),
        ("csvwithnamesandtypes", "csv_with_column_names_and_types"),
        ("tabseparatedwithnames", "tsv_with_column_names"),
        ("tabseparatedwithnamesandtypes", "tsv_with_column_names_and_types"),
        ("rowbinarywithnames", "binary_rows_with_column_names"),
        ("rowbinarywithnamesandtypes", "binary_rows_with_column_names_and_types"),
    ]
    shared = "id Int32, name Nullable(String)"
    for suffix, format_name in formats:
        cases = [("simple", shared, 2)]
        if suffix == "native":
            cases.append(
                (
                    "multi",
                    "id Int32, tags Array(UInt16), pair Tuple(String, Nullable(UInt8))",
                    2,
                )
            )
        if suffix not in ("rowbinary", "native"):
            cases.extend(
                [
                    ("reordered", "name Nullable(String), id Int32", 2),
                    ("empty", shared, 0),
                    (
                        "nested",
                        "id Int32, tags Array(UInt16), pair Tuple(String, Nullable(UInt8))",
                        1,
                    ),
                    (
                        "types",
                        "i32 Int32, u64 UInt64, d32 Decimal(8, 2), d64 Decimal(18, 3), d128 Decimal(38, 4), d256 Decimal(76, 5), uuid UUID, m Map(String, UInt16), bytes String, a Array(Nullable(Int16))",
                        1,
                    ),
                    (
                        "scalars",
                        "i8 Int8, i16 Int16, i32 Int32, i64 Int64, i128 Int128, i256 Int256, u8 UInt8, u16 UInt16, u32 UInt32, u64 UInt64, u128 UInt128, u256 UInt256, f32 Float32, f64 Float64, bf BFloat16, b Bool, date Date, date32 Date32, dt DateTime('UTC'), dt64 DateTime64(3, 'UTC'), time Time, time64 Time64(6), ip4 IPv4, ip6 IPv6, fs FixedString(2), lc LowCardinality(String), e8 Enum8('on' = 1, 'off' = 2), e16 Enum16('up' = 1000, 'down' = 2000)",
                        1,
                    ),
                ]
            )
        for case_name, structure, rows in cases:
            name = f"{case_name}.{suffix}"
            if (ROOT / name).exists():
                entries[name] = (
                    "Reference 26.8.34.13",
                    format_name,
                    structure,
                    rows,
                )
    for name in (
        "reference_simple.protobuf",
        "reference_auto.protobuf",
        "reference_complex2.protobuf",
        "reference_complex3.protobuf",
        "reference_auto_complex.protobuf",
    ):
        if (ROOT / name).exists():
            structure = "id Int32, name String"
            if "complex" in name:
                structure = "id Int32, name String, child Tuple(x Nullable(Int32), y Array(String)), tags Array(UInt32), optional_text Nullable(String), enabled Bool, attrs Map(String, UInt32), birthDate UInt32"
            entries[name] = (
                "Reference 26.8.34.13",
                "protobuf",
                structure,
                2,
            )
    manifest(entries)


if __name__ == "__main__":
    main()
