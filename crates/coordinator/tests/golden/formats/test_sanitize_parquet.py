"""Verify footer-only cleanup, including fields following the removed producer."""

from pathlib import Path
import struct
import tempfile
import unittest

from sanitize_parquet import _encode_varint, _fields, sanitize_parquet

HERE = Path(__file__).resolve().parent


def footer_start(data):
    return len(data) - 8 - struct.unpack("<I", data[-8:-4])[0]


def encode_fields(fields):
    out = bytearray()
    previous = 0
    for field, kind, payload in fields:
        delta = field - previous
        if 0 < delta <= 15:
            out.append((delta << 4) | kind)
        else:
            out.append(kind)
            out.extend(_encode_varint(field << 1))
        out.extend(payload)
        previous = field
    out.append(0)
    return out


class ParquetCleanupTests(unittest.TestCase):
    def test_every_reference_retains_pages_and_all_other_metadata(self):
        fixtures = sorted(HERE.glob("reference_*.parquet"))
        self.assertEqual(len(fixtures), 6)
        for fixture in fixtures:
            baseline = fixture.read_bytes()
            start = footer_start(baseline)
            fields, end = _fields(baseline[start:-8])
            self.assertEqual(end, len(baseline) - start - 8)
            self.assertNotIn(6, [field for field, _, _ in fields])
            with tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "fixture.parquet"
                # Field 7 exercises the delta header after field 6 is removed.
                following = fields if any(field == 7 for field, _, _ in fields) else fields + [(7, 9, b"\x0c")]
                with_producer = sorted(following + [(6, 8, b"\x07example")])
                footer = encode_fields(with_producer)
                path.write_bytes(baseline[:start] + footer + struct.pack("<I", len(footer)) + b"PAR1")
                sanitize_parquet(path)
                cleaned = path.read_bytes()
                clean_start = footer_start(cleaned)
                self.assertEqual(cleaned[:clean_start], baseline[:start])
                self.assertEqual(_fields(cleaned[clean_start:-8])[0], following)
                sanitize_parquet(path)
                self.assertEqual(path.read_bytes(), cleaned)

    def test_invalid_footer_leaves_input_unchanged(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "invalid.parquet"
            data = b"PAR1" + struct.pack("<I", 100) + b"PAR1"
            path.write_bytes(data)
            with self.assertRaises(ValueError):
                sanitize_parquet(path)
            self.assertEqual(path.read_bytes(), data)


if __name__ == "__main__":
    unittest.main()
