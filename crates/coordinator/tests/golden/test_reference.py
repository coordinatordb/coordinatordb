"""Check endpoint parameters, failed requests, and owned system descriptions."""

import contextlib
import http.server
import os
from pathlib import Path
import shlex
import socket
import subprocess
import tempfile
import threading
import unittest
from urllib.parse import parse_qs, urlsplit

import reference

HERE = Path(__file__).resolve().parent


@contextlib.contextmanager
def endpoint(drop_after_readiness=False, fail_once=False, version="26.8.34.13"):
    requests = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            if (drop_after_readiness and len(requests) > 2) or (fail_once and len(requests) == 3):
                self.connection.shutdown(socket.SHUT_RDWR)
                self.connection.close()
                return
            self.send_response(200)
            self.end_headers()
            sql = parse_qs(urlsplit(self.path).query).get("query", [""])[0]
            self.wfile.write((version + "\n").encode() if "version()" in sql else b"1\n")

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/sql?token=a%2Fb", requests
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


class ReferenceTests(unittest.TestCase):
    def run_shell(self, url, command):
        prelude = (
            "set -euo pipefail\n"
            f"REFERENCE_URL={shlex.quote(url)}\n"
            f"source {shlex.quote(str(HERE / 'reference.sh'))}\n"
            "reference_init\ntrap reference_cleanup EXIT\n"
        )
        return subprocess.run(["bash", "-c", prelude + command], capture_output=True, text=True)

    def test_url_preserves_existing_parameters_and_path(self):
        value = reference.endpoint("https://example.com/sql?token=a%2Fb", ["default_format=TSV"])
        self.assertEqual(value, "https://example.com/sql?token=a%2Fb&default_format=TSV")
        self.assertEqual(reference.endpoint("https://example.com", []), "https://example.com/")
        for url in ("file:///tmp/data", "https://example.com/#fragment"):
            with self.assertRaises(ValueError):
                reference.endpoint(url, [])

    def test_readiness_keeps_endpoint_query_parameters(self):
        with endpoint() as (url, requests):
            result = self.run_shell(url, "reference_url \"$REFERENCE_URL\" default_format=TSV\n")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(parse_qs(urlsplit(requests[0]).query)["token"], ["a/b"])
        self.assertIn("token=a%2Fb&default_format=TSV", result.stdout)

    def test_failed_request_cannot_publish_an_empty_result(self):
        with tempfile.TemporaryDirectory() as directory, endpoint(True) as (url, _):
            output = Path(directory) / "golden.tsv"
            output.write_text("keep original\n")
            temporary = output.with_suffix(".tmp")
            command = (
                'body="$(curl -sS "$REFERENCE_URL" || true)"\n'
                f"printf '%s' \"$body\" > {shlex.quote(str(temporary))}\n"
                f"reference_publish {shlex.quote(str(temporary))} {shlex.quote(str(output))}\n"
            )
            result = self.run_shell(url, command)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("existing fixture retained", result.stderr)
            self.assertEqual(output.read_text(), "keep original\n")
            self.assertFalse(temporary.exists())

    def test_excluded_output_cannot_be_published(self):
        with tempfile.TemporaryDirectory() as directory, endpoint() as (url, _):
            output = Path(directory) / "golden.tsv"
            output.write_text("keep original\n")
            temporary = output.with_suffix(".tmp")
            temporary.write_text("".join(("c", "lick", ".", "house")))
            result = self.run_shell(
                url, f"reference_publish {shlex.quote(str(temporary))} {shlex.quote(str(output))}\n"
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(output.read_text(), "keep original\n")
            self.assertFalse(temporary.exists())

    def test_a_successful_retry_can_publish_the_complete_result(self):
        with tempfile.TemporaryDirectory() as directory, endpoint(fail_once=True) as (url, requests):
            root = Path(directory)
            cases = root / "casts.cases"
            cases.write_text("UInt8\t1\n")
            (root / "a.csv").write_text("1\n")
            generator = reference.ROOT / "crates/coordinator-types/tests/golden/gen.sh"
            env = dict(os.environ, REFERENCE_URL=url, REFERENCE_USER_FILES=str(root))
            result = subprocess.run(["bash", str(generator), str(cases)], env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(cases.with_suffix(".tsv").read_text(), "UInt8\t1\t1\n")
            self.assertEqual(len(requests), 4)

    def test_a_wrong_catalog_version_is_rejected_before_writing(self):
        with tempfile.TemporaryDirectory() as directory, endpoint(version="0.1.0") as (url, _):
            output = Path(directory) / "golden.tsv"
            output.write_text("keep original\n")
            result = self.run_shell(url, f"printf changed > {shlex.quote(str(output))}\n")
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("catalog version 26.8.34.13", result.stderr)
            self.assertEqual(output.read_text(), "keep original\n")

    def test_system_descriptions_use_local_providers_and_reject_schema_drift(self):
        _, columns = reference.catalog_contract()["formats"]
        header = "name\ttype\tdefault_type\tdefault_expression\tcomment\tcodec_expression\tttl_expression"
        types = "\t".join(["String"] * 7)
        rows = [
            "\t".join([name, reference.escape_field(kind), "", "", "external prose", "", ""])
            for name, (_, kind, _) in columns.items()
        ]
        body = "\n".join([header, types, *rows]) + "\n"
        result = reference.descriptions("DESC TABLE system.formats", body)
        self.assertIn("format_name\tString", result)
        self.assertNotIn("external prose", result)
        self.assertIn("Reference catalog version", result)
        self.assertTrue(result.endswith("\n"))
        self.assertEqual(reference.descriptions("SELECT 1", "1\n\n"), "1\n\n")
        with self.assertRaises(ValueError):
            reference.descriptions("DESC system.formats", body.replace("name\tString\t", "name\tUInt8\t", 1))
        with self.assertRaises(ValueError):
            reference.descriptions("DESC system.formats", "\n".join(body.splitlines()[:-1]))

    def test_only_catalog_metadata_cells_are_renamed(self):
        body = "name\tengine\nString\tString\nparts\tSystemParts\ndatabases\tSystemDatabases\n"
        self.assertEqual(
            reference.catalog_result(reference.TABLE_ENGINES, body),
            "name\tengine\nString\tString\ndata_parts\tSystemParts\ndatabase_catalog\tSystemDatabases\n",
        )
        self.assertEqual(reference.catalog_result("SELECT name, engine FROM user_data", body), body)

    def test_disk_capacity_metadata_keeps_the_local_schema(self):
        _, columns = reference.catalog_contract()["disks"]
        header = "name\ttype\tdefault_type\tdefault_expression\tcomment\tcodec_expression\tttl_expression"
        rows = []
        for name, (_, kind, _) in columns.items():
            if name.endswith("_space_gb"):
                name, kind = name.removesuffix("_gb"), "UInt64"
            rows.append("\t".join([name, kind, "", "", "external prose", "", ""]))
        body = "\n".join([header, "\t".join(["String"] * 7), *rows])
        result = reference.descriptions("DESC system.disks", body)
        self.assertIn("free_gb\tFloat64", result)
        self.assertNotIn("free_space\tUInt64", result)


if __name__ == "__main__":
    unittest.main()
