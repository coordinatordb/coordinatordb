#!/usr/bin/env bash
# Regenerate all binary fixtures; ordinary Cargo tests never run this script.
set -euo pipefail

: "${REFERENCE_URL:?Set REFERENCE_URL to a reference HTTP endpoint}"
: "${REFERENCE_SCHEMA_DIR:?Set REFERENCE_SCHEMA_DIR to the local protocol schema directory}"
: "${REFERENCE_SIMPLE_SCHEMA:?Set REFERENCE_SIMPLE_SCHEMA to the externally installed simple schema and message}"
: "${REFERENCE_COMPLEX2_SCHEMA:?Set REFERENCE_COMPLEX2_SCHEMA to the externally installed proto2 schema and message}"
: "${REFERENCE_COMPLEX3_SCHEMA:?Set REFERENCE_COMPLEX3_SCHEMA to the externally installed proto3 schema and message}"
for schema in simple complex2 complex3 unknown; do
    [[ -r "$REFERENCE_SCHEMA_DIR/$schema.proto" ]] || { echo "Missing schema: $REFERENCE_SCHEMA_DIR/$schema.proto" >&2; exit 1; }
done
DIR="$(cd "$(dirname "$0")" && pwd)"
python3 -c 'import pyarrow, numpy, msgpack; from google.protobuf import descriptor'
command -v protoc >/dev/null || { echo "protoc is required" >&2; exit 1; }
source "$DIR/../reference.sh"
reference_init
trap reference_cleanup EXIT

for format in RowBinary Native; do
    suffix="$(printf '%s' "$format" | tr '[:upper:]' '[:lower:]')"
    query="SELECT toInt32(1) AS id, CAST('one', 'Nullable(String)') AS name UNION ALL SELECT toInt32(2), CAST(NULL, 'Nullable(String)') FORMAT $format"
    curl -fsS -G "$REFERENCE_URL" --data-urlencode "query=$query" > "$DIR/simple.$suffix.tmp"
    reference_publish "$DIR/simple.$suffix.tmp" "$DIR/simple.$suffix"
done

multi="SELECT * FROM (SELECT toInt32(1) AS id, [toUInt16(1), toUInt16(2)] AS tags, tuple('x', CAST(NULL, 'Nullable(UInt8)')) AS pair UNION ALL SELECT toInt32(2), [toUInt16(3)], tuple('y', toUInt8(4))) ORDER BY id SETTINGS max_block_size=1 FORMAT Native"
curl -fsS -G "$REFERENCE_URL" --data-urlencode "query=$multi" > "$DIR/multi.native.tmp"
reference_publish "$DIR/multi.native.tmp" "$DIR/multi.native"

for format in CSVWithNamesAndTypes TabSeparatedWithNames TabSeparatedWithNamesAndTypes RowBinaryWithNames RowBinaryWithNamesAndTypes; do
    suffix="$(printf '%s' "$format" | tr '[:upper:]' '[:lower:]')"
    simple="SELECT * FROM (SELECT toInt32(1) AS id, CAST('one', 'Nullable(String)') AS name UNION ALL SELECT toInt32(2), CAST(NULL, 'Nullable(String)')) ORDER BY id"
    reordered="SELECT * FROM (SELECT CAST('one', 'Nullable(String)') AS name, toInt32(1) AS id UNION ALL SELECT CAST(NULL, 'Nullable(String)'), toInt32(2)) ORDER BY id"
    nested="SELECT toInt32(1) AS id, [toUInt16(1), toUInt16(2)] AS tags, tuple('x', CAST(NULL, 'Nullable(UInt8)')) AS pair"
    types="SELECT toInt32(-2) AS i32, toUInt64(18446744073709551615) AS u64, CAST('12.34', 'Decimal(8, 2)') AS d32, CAST('123.456', 'Decimal(18, 3)') AS d64, CAST('123.4567', 'Decimal(38, 4)') AS d128, CAST('123.45678', 'Decimal(76, 5)') AS d256, toUUID('00112233-4455-6677-8899-aabbccddeeff') AS uuid, map('a', toUInt16(1)) AS m, unhex('00FF') AS bytes, [toInt16(1), CAST(NULL, 'Nullable(Int16)')] AS a"
    scalars="SELECT toInt8(-8) AS i8, toInt16(-16) AS i16, toInt32(-32) AS i32, toInt64(-64) AS i64, toInt128(-128) AS i128, toInt256(-256) AS i256, toUInt8(8) AS u8, toUInt16(16) AS u16, toUInt32(32) AS u32, toUInt64(64) AS u64, toUInt128(128) AS u128, toUInt256(256) AS u256, toFloat32(1.5) AS f32, toFloat64(2.5) AS f64, toBFloat16(0.5) AS bf, true AS b, toDate('2024-01-05') AS date, toDate32('2024-01-05') AS date32, toDateTime('2024-01-05 10:11:12', 'UTC') AS dt, toDateTime64('2024-01-05 10:11:12', 3, 'UTC') AS dt64, toTime('10:11:12') AS time, toTime64('10:11:12', 6) AS time64, toIPv4('127.0.0.1') AS ip4, toIPv6('::1') AS ip6, CAST('xy', 'FixedString(2)') AS fs, CAST('low', 'LowCardinality(String)') AS lc, CAST('on', 'Enum8(\\'on\\' = 1, \\'off\\' = 2)') AS e8, CAST('down', 'Enum16(\\'up\\' = 1000, \\'down\\' = 2000)') AS e16"
    for case_name in simple reordered empty nested types scalars; do
        case "$case_name" in
            simple) query="$simple" ;;
            reordered) query="$reordered" ;;
            empty) query="SELECT * FROM ($simple) LIMIT 0" ;;
            nested) query="$nested" ;;
            types) query="$types" ;;
            scalars) query="$scalars" ;;
        esac
        curl -fsS -G "$REFERENCE_URL" --data-urlencode "query=$query FORMAT $format" > "$DIR/$case_name.$suffix.tmp"
        reference_publish "$DIR/$case_name.$suffix.tmp" "$DIR/$case_name.$suffix"
    done
done

for format in Arrow ArrowStream; do
    suffix="$(printf '%s' "$format" | tr '[:upper:]' '[:lower:]')"
    for case_name in simple reordered empty nested types scalars multi dictionary; do
        case "$case_name" in
            simple) query="$simple" ;;
            reordered) query="$reordered" ;;
            empty) query="SELECT * FROM ($simple) LIMIT 0" ;;
            nested) query="$nested" ;;
            types) query="$types" ;;
            scalars) query="$scalars" ;;
            multi) query="$simple SETTINGS max_block_size=1" ;;
            dictionary) query="SELECT toInt32(1) AS id, CAST('one', 'LowCardinality(Nullable(String))') AS name UNION ALL SELECT toInt32(2), CAST(NULL, 'LowCardinality(Nullable(String))') SETTINGS max_block_size=1, output_format_arrow_low_cardinality_as_dictionary=1" ;;
        esac
        curl -fsS -G "$REFERENCE_URL" --data-urlencode "query=$query FORMAT $format" > "$DIR/reference_$case_name.$suffix.tmp"
        reference_publish "$DIR/reference_$case_name.$suffix.tmp" "$DIR/reference_$case_name.$suffix"
    done
done

for case_name in simple reordered empty nested types multi; do
    case "$case_name" in
        simple) query="$simple" ;;
        reordered) query="$reordered" ;;
        empty) query="SELECT * FROM ($simple) LIMIT 0" ;;
        nested) query="$nested" ;;
        types) query="$types SETTINGS output_format_parquet_string_as_string=0" ;;
        multi) query="$simple SETTINGS output_format_parquet_row_group_size=1" ;;
    esac
    curl -fsS -G "$REFERENCE_URL" --data-urlencode "query=$query FORMAT Parquet" > "$DIR/reference_$case_name.parquet.tmp"
    python3 "$DIR/sanitize_parquet.py" "$DIR/reference_$case_name.parquet.tmp"
    reference_publish "$DIR/reference_$case_name.parquet.tmp" "$DIR/reference_$case_name.parquet"
done

msgpack_simple="SELECT tuple(id, name) FROM (SELECT toInt32(1) AS id, CAST('one', 'Nullable(String)') AS name UNION ALL SELECT toInt32(2), CAST(NULL, 'Nullable(String)')) ORDER BY id FORMAT MsgPack"
curl -fsS -G "$REFERENCE_URL" --data-urlencode "query=$msgpack_simple" > "$DIR/reference_simple.msgpack.tmp"
reference_publish "$DIR/reference_simple.msgpack.tmp" "$DIR/reference_simple.msgpack"

msgpack_nested="SELECT tuple(toInt32(1), [toUInt16(1), toUInt16(2)], tuple('x', CAST(NULL, 'Nullable(UInt8)'))) FORMAT MsgPack"
curl -fsS -G "$REFERENCE_URL" --data-urlencode "query=$msgpack_nested" > "$DIR/reference_nested.msgpack.tmp"
reference_publish "$DIR/reference_nested.msgpack.tmp" "$DIR/reference_nested.msgpack"

msgpack_types="SELECT tuple(toInt32(-2), toUInt64(18446744073709551615), CAST('12.34', 'Decimal(8, 2)'), CAST('123.456', 'Decimal(18, 3)'), CAST('123.4567', 'Decimal(38, 4)'), CAST('123.45678', 'Decimal(76, 5)'), toUUID('00112233-4455-6677-8899-aabbccddeeff'), map('a', toUInt16(1)), unhex('00FF'), [toInt16(1), CAST(NULL, 'Nullable(Int16)')]) FORMAT MsgPack"
curl -fsS -G "$REFERENCE_URL" --data-urlencode "query=$msgpack_types" > "$DIR/reference_types.msgpack.tmp"
reference_publish "$DIR/reference_types.msgpack.tmp" "$DIR/reference_types.msgpack"

msgpack_scalars="SELECT tuple(toInt8(-8), toInt16(-16), toInt32(-32), toInt64(-64), toInt128(-128), toInt256(-256), toUInt8(8), toUInt16(16), toUInt32(32), toUInt64(64), toUInt128(128), toUInt256(256), toFloat32(1.5), toFloat64(2.5), true, toDate('2024-01-05'), toDate32('2024-01-05'), toDateTime('2024-01-05 10:11:12', 'UTC'), toDateTime64('2024-01-05 10:11:12', 3, 'UTC'), toIPv4('127.0.0.1'), toIPv6('::1'), CAST('xy', 'FixedString(2)'), CAST('low', 'LowCardinality(String)'), CAST('on', 'Enum8(\'on\' = 1, \'off\' = 2)'), CAST('down', 'Enum16(\'up\' = 1000, \'down\' = 2000)')) FORMAT MsgPack"
curl -fsS -G "$REFERENCE_URL" --data-urlencode "query=$msgpack_scalars" > "$DIR/reference_scalars.msgpack.tmp"
reference_publish "$DIR/reference_scalars.msgpack.tmp" "$DIR/reference_scalars.msgpack"

msgpack_uuid="SELECT tuple(toUUID('00112233-4455-6677-8899-aabbccddeeff')) SETTINGS output_format_msgpack_uuid_representation='str' FORMAT MsgPack"
curl -fsS -G "$REFERENCE_URL" --data-urlencode "query=$msgpack_uuid" > "$DIR/reference_uuid_string.msgpack.tmp"
reference_publish "$DIR/reference_uuid_string.msgpack.tmp" "$DIR/reference_uuid_string.msgpack"

protobuf_query="SELECT * FROM (SELECT toInt32(1) AS id, 'one' AS name UNION ALL SELECT toInt32(2), '') ORDER BY id"
curl -fsS -G "$REFERENCE_URL" --data-urlencode "query=$protobuf_query SETTINGS format_schema = '$REFERENCE_SIMPLE_SCHEMA' FORMAT Protobuf" > "$DIR/reference_simple.protobuf.tmp"
reference_publish "$DIR/reference_simple.protobuf.tmp" "$DIR/reference_simple.protobuf"
curl -fsS -G "$REFERENCE_URL" --data-urlencode "query=$protobuf_query FORMAT Protobuf" > "$DIR/reference_auto.protobuf.tmp"
reference_publish "$DIR/reference_auto.protobuf.tmp" "$DIR/reference_auto.protobuf"

complex_query="SELECT * FROM (SELECT toInt32(1) AS id, 'one' AS name, tuple(toInt32(7), ['a', 'b']) AS child, [toUInt32(1), toUInt32(2), toUInt32(3)] AS tags, 'present' AS optional_text, toBool(0) AS enabled, map('a', toUInt32(1)) AS attrs, toUInt32(20240105) AS birthDate UNION ALL SELECT toInt32(2), '', tuple(CAST(NULL, 'Nullable(Int32)'), []), [], CAST(NULL, 'Nullable(String)'), toBool(0), CAST(map(), 'Map(String, UInt32)'), toUInt32(0)) ORDER BY id"
curl -fsS -G "$REFERENCE_URL" --data-urlencode "query=$complex_query SETTINGS format_schema = '$REFERENCE_COMPLEX2_SCHEMA' FORMAT Protobuf" > "$DIR/reference_complex2.protobuf.tmp"
reference_publish "$DIR/reference_complex2.protobuf.tmp" "$DIR/reference_complex2.protobuf"
curl -fsS -G "$REFERENCE_URL" --data-urlencode "query=$complex_query SETTINGS format_schema = '$REFERENCE_COMPLEX3_SCHEMA' FORMAT Protobuf" > "$DIR/reference_complex3.protobuf.tmp"
reference_publish "$DIR/reference_complex3.protobuf.tmp" "$DIR/reference_complex3.protobuf"
curl -fsS -G "$REFERENCE_URL" --data-urlencode "query=$complex_query FORMAT Protobuf" > "$DIR/reference_auto_complex.protobuf.tmp"
reference_publish "$DIR/reference_auto_complex.protobuf.tmp" "$DIR/reference_auto_complex.protobuf"

PYTHONDONTWRITEBYTECODE=1 python3 "$DIR/generate.py" --schema-dir "$REFERENCE_SCHEMA_DIR"
