"""Check reproducible catalog generation and rejection before output changes."""

import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import export_docs

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
GENERATOR = HERE / "export_docs.py"
OUTPUTS = [ROOT / "src" / name for name in ("documentation.rs", "table_documentation.rs", "names.rs")]


class CatalogTests(unittest.TestCase):
    def test_committed_catalog_reproduces_every_output(self):
        subprocess.run([sys.executable, str(GENERATOR), "--check"], check=True)

    def test_excluded_input_is_rejected_before_any_output_changes(self):
        before = [path.read_bytes() for path in OUTPUTS]
        for spelling in ("".join(("c", "lick", "house")), "".join(("C", "LICK", "_", "HOUSE")), "".join(("C", "lick", "-", "House"))):
            catalog = json.loads((HERE / "catalog.json").read_text())
            catalog["documentation"][1]["description"] = spelling
            with tempfile.TemporaryDirectory() as directory:
                source = Path(directory) / "catalog.json"
                source.write_text(json.dumps(catalog))
                result = subprocess.run([sys.executable, str(GENERATOR), str(source)], capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("excluded database product name", result.stderr)
            self.assertEqual(before, [path.read_bytes() for path in OUTPUTS])

    def test_invalid_catalog_is_rejected_before_any_output_changes(self):
        before = [path.read_bytes() for path in OUTPUTS]
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "catalog.json"
            source.write_text('{}')
            result = subprocess.run([sys.executable, str(GENERATOR), str(source)], capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(before, [path.read_bytes() for path in OUTPUTS])

    def test_catalog_order_cannot_break_binary_name_lookup(self):
        catalog = json.loads((HERE / "catalog.json").read_text())
        catalog["names"].reverse()
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "catalog.json"
            source.write_text(json.dumps(catalog))
            subprocess.run([sys.executable, str(GENERATOR), str(source), "--check"], check=True)

    def test_bad_documentation_links_are_rejected_before_writing(self):
        before = [path.read_bytes() for path in OUTPUTS]
        catalog = json.loads((HERE / "catalog.json").read_text())
        catalog["names"][0]["documentation"] = "MISSING_DOCUMENTATION"
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "catalog.json"
            source.write_text(json.dumps(catalog))
            result = subprocess.run([sys.executable, str(GENERATOR), str(source)], capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("unknown documentation", result.stderr)
        self.assertEqual(before, [path.read_bytes() for path in OUTPUTS])

    def test_documentation_can_end_with_a_quotation_mark(self):
        literal = export_docs.raw('Ends with "')
        result = subprocess.run(
            ["rustfmt", "--edition=2024", "--emit=stdout"],
            input=f"const TEXT: &str = {literal};\n", capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_unicode_names_follow_the_rust_registry_order(self):
        catalog = json.loads((HERE / "catalog.json").read_text())
        catalog["names"] = catalog["names"][:2]
        catalog["names"][0]["name"] = "\u0130"
        catalog["names"][1]["name"] = "Z"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            copied = root / "tests/golden/export_docs.py"
            copied.parent.mkdir(parents=True)
            (root / "src").mkdir()
            shutil.copyfile(GENERATOR, copied)
            source = root / "catalog.json"
            source.write_text(json.dumps(catalog))
            subprocess.run([sys.executable, str(copied), str(source)], check=True)
            names = (root / "src/names.rs").read_text()
        self.assertLess(names.index('name: "Z"'), names.index('name: "\u0130"'))


if __name__ == "__main__":
    unittest.main()
