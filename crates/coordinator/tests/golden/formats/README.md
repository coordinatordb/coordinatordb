# Binary format fixtures

`manifest.tsv` identifies every fixture, its producer or reference catalog version,
logical structure, row count, and SHA-256. Cargo tests embed the committed bytes and
need no external reference service. Test files named `reference_` and fixtures with
`reference_` prefixes retain their original assertions and values.

## Regeneration

Run `bash crates/coordinator/tests/golden/formats/generate.sh` with these explicit
parameters:

- `REFERENCE_URL`: externally managed HTTP SQL endpoint.
- `REFERENCE_SCHEMA_DIR`: local directory containing `simple.proto`, `complex2.proto`,
  `complex3.proto`, and `unknown.proto`, supplied to the independent protocol generator.
- `REFERENCE_SIMPLE_SCHEMA`, `REFERENCE_COMPLEX2_SCHEMA`, `REFERENCE_COMPLEX3_SCHEMA`:
  schema-and-message identifiers already installed on that endpoint, such as
  `simple.proto:Event`. Provision remote schemas externally.

Install Python 3 with PyArrow, NumPy, msgpack, and the protobuf runtime, plus `protoc`.
The generator validates required parameters and schema files before changing fixtures.
It never starts a service or assumes a reference product's data directory. To rebuild
only independent fixtures, pass `--schema-dir PATH` to `generate.py`.

Reference SQL catalogs use release `26.8.34.13`; this is provenance, not a CoordinatorDB
version. Generators check endpoint readiness and this release before publishing files.
URLs may include an existing path and query parameters. Failed requests never publish
an incomplete fixture. System DESCRIBE regeneration checks column names and types while
taking descriptions from the local system providers. The column and file-format
generators also require `REFERENCE_URL`. The type
catalog generator additionally requires `REFERENCE_USER_FILES`, a shared directory
provisioned as that endpoint's user-files root, containing the SQL cases' input files.
Use a dedicated endpoint: type and SQL cases create and drop test tables and databases.
Collation generation takes its locale list from `REFERENCE_URL` and keeps the pinned
ICU data source and checksum.

Reference Parquet files pass through `sanitize_parquet.py`, which removes only the
optional producer field in the footer. It preserves every data page, the schema, and
row groups. This cleanup also runs when rebuilding the independent fixture manifest.

## Coverage

The shared two rows are `(1, 'one')` and `(2, NULL)`, with structure
`id Int32, name Nullable(String)`. Arrow covers file and stream framing, multiple
batches, dictionaries, empty, reordered, missing, nested, and logical/scalar fields.
Parquet covers row groups, column projection, nested and logical values, empty input,
and uncompressed, gzip, zstd, Snappy, and mixed-codec files. Unsupported codecs remain
error cases, including a projection that avoids an unsupported column chunk.

Header variants preserve names, types, reordered fields, scalar widths, decimals,
UUIDs, maps, nullable arrays, temporal values, and binary strings. The `numpy` format covers version,
endianness, dtype, nested shape, C/Fortran layout, empty dimensions, and rejected object
headers without pickle payloads. MessagePack has one array per row; independent and
reference fixtures cover integer markers, nested values, decimals, time, and UUID forms.
Reference queries use `SELECT tuple(...) FORMAT MsgPack` to obtain that row framing.

Protobuf covers external and generated schemas, proto2/proto3, nested, repeated, packed,
required, optional, map, unknown, and missing fields. `birth_date` and `birthDate` remain
distinct; unmatched fields take their defaults. Tests compare the complete output bytes
in both schema modes and retain malformed/truncated input and exact error-code checks.
