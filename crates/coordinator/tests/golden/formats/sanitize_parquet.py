#!/usr/bin/env python3
"""Remove Parquet's optional producer field without rewriting any data pages."""

from pathlib import Path
import struct
import sys


def _varint(data: bytes, pos: int) -> tuple[int, int]:
    value = 0
    for shift in range(0, 70, 7):
        byte = data[pos]
        pos += 1
        value |= (byte & 127) << shift
        if byte < 128:
            return value, pos
    raise ValueError("invalid compact integer")


def _skip(data: bytes, pos: int, kind: int, collection: bool = False) -> int:
    if kind in (1, 2):
        return pos + int(collection)
    if kind == 3:
        return pos + 1
    if kind in (4, 5, 6):
        return _varint(data, pos)[1]
    if kind == 7:
        return pos + 8
    if kind == 8:
        size, pos = _varint(data, pos)
        return pos + size
    if kind in (9, 10):
        header = data[pos]
        pos += 1
        size = header >> 4
        if size == 15:
            size, pos = _varint(data, pos)
        for _ in range(size):
            pos = _skip(data, pos, header & 15, True)
        return pos
    if kind == 11:
        size, pos = _varint(data, pos)
        if size:
            kinds = data[pos]
            pos += 1
            for _ in range(size):
                pos = _skip(data, pos, kinds >> 4, True)
                pos = _skip(data, pos, kinds & 15, True)
        return pos
    if kind == 12:
        return _fields(data, pos)[1]
    raise ValueError(f"invalid compact type: {kind}")


def _fields(data: bytes, pos: int = 0) -> tuple[list[tuple[int, int, bytes]], int]:
    fields = []
    previous = 0
    while True:
        header = data[pos]
        pos += 1
        if not header:
            return fields, pos
        kind = header & 15
        delta = header >> 4
        if delta:
            field = previous + delta
        else:
            encoded, pos = _varint(data, pos)
            field = (encoded >> 1) ^ -(encoded & 1)
        start = pos
        pos = _skip(data, pos, kind)
        if pos > len(data):
            raise ValueError("truncated compact value")
        fields.append((field, kind, data[start:pos]))
        previous = field


def _encode_varint(value: int) -> bytes:
    out = bytearray()
    while value > 127:
        out.append((value & 127) | 128)
        value >>= 7
    out.append(value)
    return bytes(out)


def sanitize_parquet(path: Path) -> None:
    """Drop FileMetaData.created_by (field 6), retaining all other field payloads.

    Offsets refer to the unchanged file prefix. Compact field deltas following the
    removed field are recalculated; schema and row-group payloads stay byte exact.
    Invalid metadata raises ValueError before the file is changed.
    """
    data = path.read_bytes()
    if len(data) < 12 or data[:4] != b"PAR1" or data[-4:] != b"PAR1":
        raise ValueError(f"invalid Parquet file: {path}")
    length = struct.unpack("<I", data[-8:-4])[0]
    start = len(data) - 8 - length
    if start < 4:
        raise ValueError(f"invalid Parquet footer length: {path}")
    footer = data[start:-8]
    try:
        fields, end = _fields(footer)
    except (IndexError, RecursionError) as error:
        raise ValueError(f"invalid Parquet metadata: {path}") from error
    if end != len(footer):
        raise ValueError(f"trailing Parquet metadata: {path}")
    if not any(field == 6 for field, _, _ in fields):
        return
    cleaned = bytearray()
    previous = 0
    for field, kind, payload in fields:
        if field == 6:
            if kind != 8:
                raise ValueError(f"invalid producer field: {path}")
            continue
        delta = field - previous
        if 0 < delta <= 15:
            cleaned.append((delta << 4) | kind)
        else:
            cleaned.append(kind)
            cleaned.extend(_encode_varint((field << 1) ^ (field >> 15)))
        cleaned.extend(payload)
        previous = field
    cleaned.append(0)
    temporary = path.with_name(path.name + ".clean")
    temporary.write_bytes(data[:start] + cleaned + struct.pack("<I", len(cleaned)) + b"PAR1")
    temporary.replace(path)


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit("Usage: sanitize_parquet.py PATH [PATH ...]")
    for argument in sys.argv[1:]:
        sanitize_parquet(Path(argument))
