/*!
 * Column encoding: the values of one column of a block of rows as bytes, for table
 * engines that store their tables by column.
 *
 * These are the column payloads used by binary_column_blocks, after the column name and type.
 * `tests/reference_columns.rs` checks encoding and decoding against committed
 * reference bytes for every type.
 *
 * A column is written in two runs: first the prefixes of its types (the parts
 * that describe the data rather than hold it), a nested type's after its parent's; then
 * the data, nested columns in the same order.
 *
 * | Type | Prefix | Data for `n` rows |
 * |---|---|---|
 * | scalars: integers, floats, `Bool`, `Decimal`, `String`, `FixedString`, dates and times, `UUID`, `IPv4`, `IPv6`, `Enum`, `Interval` | — | the `n` values one after another, each as `RowBinary` writes it ([`coordinator_fileformat::value_codec`]) |
 * | `Nullable(T)` | `T`'s | `n` bytes, 1 for NULL; then the `T` column with `T`'s default value at each NULL |
 * | `LowCardinality(T)` | `UInt64` 1, the key version | the keys and each row's index in them (below) |
 * | `Array(T)`, `Nested(...)` (an array of the tuple) | `T`'s | `n` `UInt64` offsets (each array's end); then the `T` column of every element |
 * | `Tuple(T1, ...)` | each `Ti`'s | the column of each element in turn; for `Tuple()`, a byte `'0'` per row |
 * | `Map(K, V)` | `K`'s, `V`'s | `n` `UInt64` offsets; the column of the keys; the column of the values |
 * | `Variant(T0, ...)` | `UInt64` 0 (one discriminator per row); each `Ti`'s | `n` discriminators, 255 for NULL; then each member's column of its rows |
 * | `Dynamic` | its types (below) | as a `Variant` of them |
 * | `JSON` | its dynamic paths (below) | each typed and dynamic path's column; then the other paths of each row |
 * | `QBit(T, N)` | — | the elements' bits, bit plane after bit plane (below) |
 * | `Point`, `Ring`, `LineString`, `MultiLineString`, `Polygon`, `MultiPolygon`, `Geometry` | as their storage types | `Tuple(Float64, Float64)`, arrays of it, and a `Variant` of them |
 * | `AggregateFunction(...)` | — | each state's `VarUInt` length and bytes |
 * | `SimpleAggregateFunction(f, T)` | `T`'s | as `T` |
 * | `Nothing` (only under `Nullable`, every value NULL) | — | a byte `'0'` per row |
 *
 * Aggregate states are opaque bytes in the internal column codec, so each carries
 * its length, as in the row encoding. The public binary_column_blocks
 * reader and writer reject `AggregateFunction` until function-specific serializers exist;
 * this length-prefixed state representation remains available to internal storage callers.
 *
 * A `LowCardinality` column has this layout for one granule:
 *
 * ```text
 * UInt64   index type                0..3 for UInt8/16/32/64 indexes, | 0x200 keys follow, | 0x400 new dictionary
 * UInt64   k                         the number of keys
 * k keys   as a T column             the default value first; a Nullable column's NULL takes slot 0 and its default slot 1
 * UInt64   n                         the number of rows
 * n        indexes                   each row's slot in the keys, little-endian of the index type's width
 * ```
 *
 * The keys are the column's distinct values in order of first appearance after the
 * reserved slots, and the indexes have the narrowest width that holds the largest one,
 * . An empty column is the key version alone.
 *
 * A `Dynamic` column is a `Variant` of the types its values have, plus `SharedVariant`:
 * a `String` member holding, for a value of a type beyond the column's `max_types`, the
 * type's binary encoding and the value's `RowBinary`. Members are ordered by type name.
 * Its prefix is `UInt64` 1, the number of types twice as `VarUInt`, the type names
 * without `SharedVariant`, then the `Variant`'s prefix. The writer keeps the first
 * `max_types` types in order of first appearance.
 *
 * A `JSON` column holds its typed paths, its dynamic paths (each a `Dynamic` column,
 * NULL where a row lacks the path), and the other paths of each row as a
 * `Map(String, String)` sorted by path, each value the binary encoding of its type and
 * its `RowBinary`. Its prefix is `UInt64` 0, the number of dynamic paths twice, their
 * sorted names, then the typed paths' prefixes and the dynamic paths'. The writer makes
 * the first `max_dynamic_paths` paths, sorted, dynamic.
 *
 * A `QBit(T, N)` column of `B`-bit elements, stored in strides of `S` elements (`N` when
 * not strided), is `B` bit planes per stride, stride after stride, the most significant
 * bit first, each a `FixedString(⌈S / 8⌉)` per row; within a plane, element `i` of the
 * stride is bit `i ^ 7` counted from the plane's last bit, as the engine orders them.
 *
 * The reader also accepts Dynamic V2 and JSON V3 payloads with binary type names.
 * Flattened and string serializations are rejected.
 *
 * # Streams
 *
 * A table engine that stores a column in granules (runs of rows it can read alone)
 * splits it into streams, as `ColumnStore` does: [`streams`] names them,
 * [`encode_streams`] appends one granule to each, [`read_streams`] reads one back. A
 * stream's path is its segments joined by `.`; `""` is the column's own data. Every
 * granule is position-independent: it reads alone from where each stream stood before it.
 *
 * | Type at path `p`, array depth `d` | Streams, in order |
 * |---|---|
 * | `Nullable(T)` | `p.null`, the null map; then `T`'s at `p`, with `T`'s default under each NULL |
 * | `Array(T)`, `Nested(...)` | `p.size<d>`, each array's length as `UInt64`; then `T`'s at `p`, depth `d + 1`, for every element |
 * | `Map(K, V)` | `p.size<d>`; then `K`'s at `p.keys` and `V`'s at `p.values`, depth `d + 1` |
 * | `Tuple(T1, ...)` | each `Ti`'s at `p.<i>`, `i` from 1; `Tuple()` is one stream, as below |
 * | `Variant(T0, ...)` | `p.variant_discr`, the discriminators; then each `Ti`'s at `p.variant<i>`, for its rows |
 * | `QBit(T, N)` | each bit plane at `p.<j>`, `j` from 1 |
 * | geometries, `SimpleAggregateFunction(f, T)` | as their storage types, as `T` |
 * | every other type | `p`: each granule is the type's whole `Native` column, prefix included, so a `LowCardinality`, `Dynamic` or `JSON` granule carries its own keys, types or paths |
 *
 * A part of a composite type with no rows in a granule (the elements of empty arrays, a
 * variant member no row has) writes nothing to its streams. Position segments keep
 * paths short and avoid escaping element names and type names.
 *
 * # Examples
 *
 * ```
 * use coordinator_columns::{decode_column, encode_column};
 * use coordinator_types::{DataType, Value};
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let ty = DataType::from_name("Nullable(UInt16)").unwrap();
 * let values = [Value::UInt64(7), Value::Null];
 * let mut bytes = Vec::new();
 * encode_column(&ty, &values, &mut bytes)?;
 * assert_eq!(bytes, [0, 1, 7, 0, 0, 0]); // the null map, then 7 and the default 0
 * assert_eq!(decode_column(&ty, 2, &bytes)?, values);
 * # Ok(())
 * # }
 * ```
 */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

pub mod binary_blocks;
mod block;
mod buffer;
mod bytes;
mod dynamic;
mod low_cardinality;
mod native;
pub mod partition;
mod qbit;
mod streams;
pub mod wire;

pub use binary_blocks::{BinaryBlockDecoder, BinaryBlockWriter};
pub use block::{Block, BlockSchema, Column, RowSelection};
pub use buffer::{
    CodesView, ColumnBuffer, ColumnView, ColumnViewWithNulls, OffsetsView, StringCycle,
};
pub use coordinator_types::value_bytes;
pub use partition::{NullKeyPolicy, partition_block_by_hash};
pub use qbit::approximate_qbit;
pub use wire::{
    MAX_WIRE_DECOMPRESSED_BYTES, WireCompression, decode_block_wire, encode_block_wire,
    encode_block_wire_chunked,
};

use coordinator_types::{DataType, Error, ErrorCode, Result, Value};

/** An error of damaged column bytes. */
pub(crate) fn corrupt(what: impl std::fmt::Display) -> Error {
    Error::new(ErrorCode::FormatError, format!("malformed column: {what}"))
}

/**
 * The error of a value that is not one of the column's type: the values come typed from
 * the statement, so an engine bug.
 */
pub(crate) fn mismatch(ty: &DataType, value: &Value) -> Error {
    let mut shown = format!("{value:?}");
    if shown.len() > 80 {
        let end = (0..=80)
            .rev()
            .find(|&i| shown.is_char_boundary(i))
            .unwrap_or(0);
        shown.truncate(end);
        shown.push_str("...");
    }
    Error::internal(format!("a column of {ty} was handed the value {shown}"))
}

/** `n` bytes from the start of `input`, which advances past them. */
pub(crate) fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    take_with_eof(input, n, ErrorCode::FormatError)
}

/** `n` bytes, using `eof` when the remaining input is shorter. */
pub(crate) fn take_with_eof<'a>(
    input: &mut &'a [u8],
    n: usize,
    eof: ErrorCode,
) -> Result<&'a [u8]> {
    if input.len() < n {
        return Err(Error::new(eof, "the bytes end inside the column"));
    }
    let (bytes, rest) = input.split_at(n);
    *input = rest;
    Ok(bytes)
}

/** A little-endian `UInt64` from the start of `input`. */
#[cfg(test)]
pub(crate) fn read_u64(input: &mut &[u8]) -> Result<u64> {
    read_u64_with_eof(input, ErrorCode::FormatError)
}

/** A little-endian `UInt64`, using `eof` for an incomplete value. */
pub(crate) fn read_u64_with_eof(input: &mut &[u8], eof: ErrorCode) -> Result<u64> {
    let bytes = take_with_eof(input, 8, eof)?;
    Ok(u64::from_le_bytes(bytes.try_into().unwrap_or_default()))
}

/**
 * Append the whole `Native` column of `values` of `ty` to `out`: its prefix run, then
 * its data run. On an error `out` is left as it was.
 */
pub(crate) fn write_whole(ty: &DataType, values: &[&Value], out: &mut Vec<u8>) -> Result<()> {
    let start = out.len();
    let mut prefix = Vec::new();
    // The data goes straight to `out` and the prefix, known only once the values are seen
    // (a `Dynamic`'s types), is put in front of it: one copy of the data, and none for
    // the types that have no prefix.
    if let Err(e) = native::write(ty, values, &mut prefix, out) {
        out.truncate(start);
        return Err(e);
    }
    if !prefix.is_empty() {
        out.splice(start..start, prefix);
    }
    Ok(())
}

/**
 * Append the column of `values`, values of `ty`, to `out`.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` when a value is not one of `ty` (a NULL in a column that is not
 * `Nullable` included): the values come typed from the statement, so this is an engine
 * bug. `out` is then left as it was.
 */
pub fn encode_column(ty: &DataType, values: &[Value], out: &mut Vec<u8>) -> Result<()> {
    let values: Vec<&Value> = values.iter().collect();
    write_whole(ty, &values, out)
}

/**
 * The streams a column of `ty` is stored in, by path, in the order [`encode_streams`]
 * fills them and [`read_streams`] reads them (see the crate documentation). The paths
 * are the engine's, so an engine can name its files `<column>.bin` and
 * `<column>.<path>.bin` as `MergeTree` does.
 *
 * # Examples
 *
 * ```
 * use coordinator_columns::streams;
 * use coordinator_types::DataType;
 *
 * let ty = |name| DataType::from_name(name).unwrap();
 * assert_eq!(streams(&ty("Nullable(String)")), ["null", ""]);
 * assert_eq!(streams(&ty("LowCardinality(Nullable(String))")), [""]);
 * assert_eq!(streams(&ty("Array(Tuple(Int8, Array(Nullable(String))))")), ["size0", "1", "2.size1", "2.null", "2"]);
 * ```
 */
pub fn streams(ty: &DataType) -> Vec<String> {
    let mut paths = Vec::with_capacity(streams::count(ty));
    streams::paths(ty, "", 0, &mut paths);
    paths
}

/** The error of a stream list that does not match the type: an engine bug. */
pub(crate) fn stream_count(ty: &DataType, given: usize) -> Error {
    Error::internal(format!(
        "a {ty} column has {} streams, not {given}",
        streams::count(ty)
    ))
}

/**
 * Append one granule, the column of `values` of `ty`, to the streams `outs`: one buffer
 * per stream of [`streams`], in its order. The granule reads back alone with
 * [`read_streams`] from where each stream stood before the call, which is what a mark of
 * a column-based table points at.
 *
 * The values are taken by reference, so a caller writes a granule of rows it holds in
 * another order (a sort permutation) without copying them.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` when `outs` is not one buffer per stream, or a value is not one of
 * `ty` (as [`encode_column`]). On an error, the streams may hold part of the granule.
 *
 * # Examples
 *
 * ```
 * use coordinator_columns::{encode_streams, read_streams};
 * use coordinator_types::{DataType, Value};
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let ty = DataType::from_name("Nullable(UInt8)").unwrap();
 * let mut outs = [Vec::new(), Vec::new()]; // the null map, the values
 * encode_streams(&ty, &[Value::UInt64(7), Value::Null], &mut outs)?;
 * encode_streams(&ty, &[Value::UInt64(8)], &mut outs)?; // a second granule
 * assert_eq!(outs, [vec![0, 1, 0], vec![7, 0, 8]]);
 *
 * let mut inputs = [&outs[0][2..], &outs[1][2..]]; // the second granule's marks
 * let mut values = Vec::new();
 * read_streams(&ty, 1, &mut inputs, &mut values)?;
 * assert_eq!(values, [Value::UInt64(8)]);
 * # Ok(())
 * # }
 * ```
 */
pub fn encode_streams<'v>(
    ty: &DataType,
    values: impl IntoIterator<Item = &'v Value>,
    outs: &mut [Vec<u8>],
) -> Result<()> {
    if outs.len() != streams::count(ty) {
        return Err(stream_count(ty, outs.len()));
    }
    let values: Vec<&Value> = values.into_iter().collect();
    streams::encode(ty, &values, &mut outs.iter_mut())
}

/**
 * Read one granule of `rows` values of `ty` from the streams `inputs` (one per stream of
 * [`streams`], in its order, each starting at the granule), advancing each past the
 * granule, and append the values to `out`.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` - a stream ends inside the granule or holds what no granule of `ty`
 *   is (as [`decode_column`]; array sizes that add up past `u64` included).
 * * `INTERNAL_ERROR` - `inputs` is not one slice per stream.
 *
 * On an error, `out` may hold some of the granule's values.
 */
pub fn read_streams(
    ty: &DataType,
    rows: usize,
    inputs: &mut [&[u8]],
    out: &mut Vec<Value>,
) -> Result<()> {
    if inputs.len() != streams::count(ty) {
        return Err(stream_count(ty, inputs.len()));
    }
    streams::read(ty, rows, &mut inputs.iter_mut(), out)
}

/** Read a `QBit` granule from only the streams marked in `selected`. */
pub fn read_qbit_streams(
    ty: &DataType,
    rows: usize,
    inputs: &mut [&[u8]],
    selected: &[bool],
    precision: u32,
    used_dims: usize,
    out: &mut Vec<Value>,
) -> Result<()> {
    if inputs.len() != streams::count(ty) {
        return Err(stream_count(ty, inputs.len()));
    }
    streams::read_qbit(ty, rows, inputs, selected, precision, used_dims, out)
}

/**
 * Decode a column of `rows` values of `ty` that fills `bytes` exactly.
 *
 * # Errors
 *
 * `FORMAT_ERROR` - the bytes are not such a column: they end early, have bytes left
 * over, or hold a value `ty` does not have (a `Bool` of 2, an `Enum` number with no
 * element, a null flag of 2, a `LowCardinality` index past its keys, array offsets that
 * decrease, a `Variant` discriminator past its members, a `Dynamic` type name that is
 * not a type, ...).
 */
pub fn decode_column(ty: &DataType, rows: usize, bytes: &[u8]) -> Result<Vec<Value>> {
    let mut input = bytes;
    let mut out = Vec::with_capacity(rows);
    read_column(ty, rows, &mut input, &mut out)?;
    if !input.is_empty() {
        return Err(corrupt(format!(
            "{} bytes follow the {rows} rows of a {ty} column",
            input.len()
        )));
    }
    Ok(out)
}

/**
 * Read a column of `rows` values of `ty` from the start of `input`, advancing it past
 * the column, and append the values to `out`: for several columns in one buffer.
 *
 * # Errors
 *
 * As [`decode_column`], except that bytes after the column are left in `input`. On an
 * error, `out` may hold some of the column's values.
 */
pub fn read_column(
    ty: &DataType,
    rows: usize,
    input: &mut &[u8],
    out: &mut Vec<Value>,
) -> Result<()> {
    read_column_with_eof(ty, rows, input, out, ErrorCode::FormatError)
}

/** Read a column, using `eof` when its bytes are incomplete rather than malformed. */
pub fn read_column_with_eof(
    ty: &DataType,
    rows: usize,
    input: &mut &[u8],
    out: &mut Vec<Value>,
    eof: ErrorCode,
) -> Result<()> {
    let prefix = native::read_prefix(ty, input, eof)?;
    let mut memory = None;
    native::read_data(ty, &prefix, rows, input, out, eof, &mut memory)
}

/** Read a column while reserving nested values at their actual allocation points. */
pub fn read_column_with_budget(
    ty: &DataType,
    rows: usize,
    input: &mut &[u8],
    out: &mut Vec<Value>,
    eof: ErrorCode,
    reservation: &mut coordinator_memory::Reservation,
) -> Result<()> {
    let before = reservation.bytes();
    let mut memory = Some(reservation);
    let result = (|| {
        let prefix = native::read_prefix(ty, input, eof)?;
        native::read_data(ty, &prefix, rows, input, out, eof, &mut memory)?;
        let bytes = out.iter().try_fold(0usize, |total, value| {
            total.checked_add(value_bytes(value)).ok_or_else(|| {
                Error::new(
                    ErrorCode::FormatError,
                    "Native column memory size overflows usize",
                )
            })
        })? as u64;
        let temporary = memory
            .as_ref()
            .expect("column reservation")
            .bytes()
            .saturating_sub(before);
        memory
            .as_mut()
            .expect("column reservation")
            .shrink(temporary);
        memory.as_mut().expect("column reservation").grow(bytes)
    })();
    if result.is_err() {
        let held = memory
            .as_ref()
            .expect("column reservation")
            .bytes()
            .saturating_sub(before);
        memory.as_mut().expect("column reservation").shrink(held);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ty(name: &str) -> DataType {
        DataType::from_name(name).unwrap()
    }

    fn round_trip(t: &DataType, values: &[Value]) -> Vec<u8> {
        let mut bytes = Vec::new();
        encode_column(t, values, &mut bytes).unwrap();
        assert_eq!(
            decode_column(t, values.len(), &bytes).unwrap(),
            values,
            "{t}"
        );
        bytes
    }

    #[test]
    fn scalars_are_their_values_in_a_row() {
        let bytes = round_trip(&ty("Int16"), &[Value::Int64(-2), Value::Int64(3)]);
        assert_eq!(bytes, [0xfe, 0xff, 3, 0]);
        let bytes = round_trip(&ty("String"), &[Value::string("ab"), Value::string("")]);
        assert_eq!(bytes, [2, b'a', b'b', 0]);
        round_trip(&ty("FixedString(2)"), &[Value::string("xy")]);
        round_trip(
            &ty("SimpleAggregateFunction(sum, UInt64)"),
            &[Value::UInt64(5)],
        );
    }

    #[test]
    fn empty_columns() {
        for name in [
            "UInt8",
            "Nullable(String)",
            "LowCardinality(String)",
            "LowCardinality(Nullable(UInt32))",
        ] {
            let bytes = round_trip(&ty(name), &[]);
            let expected: &[u8] = if name.starts_with("Low") {
                &[1, 0, 0, 0, 0, 0, 0, 0]
            } else {
                &[]
            };
            assert_eq!(bytes, expected, "{name}");
        }
    }

    #[test]
    fn low_cardinality_layout() {
        let t = ty("LowCardinality(String)");
        let bytes = round_trip(
            &t,
            &[
                Value::string("b"),
                Value::string(""),
                Value::string("b"),
                Value::string("c"),
            ],
        );
        let mut expected = vec![
            1, 0, 0, 0, 0, 0, 0, 0, 0x00, 0x06, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0,
        ];
        expected.extend_from_slice(&[0, 1, b'b', 1, b'c']); // keys: '', 'b', 'c'
        expected.extend_from_slice(&[4, 0, 0, 0, 0, 0, 0, 0, 1, 0, 1, 2]);
        assert_eq!(bytes, expected);
    }

    #[test]
    fn nullable_low_cardinality_reserves_null_and_default() {
        let t = ty("LowCardinality(Nullable(UInt8))");
        let bytes = round_trip(&t, &[Value::Null, Value::UInt64(0), Value::UInt64(9)]);
        // keys: NULL placeholder 0, default 0, 9; indexes 0, 1, 2
        assert_eq!(&bytes[16..24], &3u64.to_le_bytes());
        assert_eq!(&bytes[24..27], &[0, 0, 9]);
        assert_eq!(&bytes[35..], &[0, 1, 2]);
    }

    #[test]
    fn low_cardinality_index_width_follows_the_largest_index() {
        let t = ty("LowCardinality(UInt32)");
        // Under Miri's interpreter, 65k-row dictionary builds take ~3 hours; test the
        // `u8 -> u16` promotion boundary under Miri and full `u8 -> u16 -> u32` natively.
        let cases: &[(usize, u8)] = if cfg!(miri) {
            &[(255, 0), (256, 1)]
        } else {
            &[(255, 0), (256, 1), (65_535, 1), (65_536, 2)]
        };
        for &(distinct, code) in cases {
            let values: Vec<Value> = (1..=distinct as u64).map(Value::UInt64).collect();
            let bytes = round_trip(&t, &values);
            assert_eq!(bytes[8], code, "{distinct} distinct values");
        }
    }

    #[test]
    fn nullable_column_holds_defaults_under_nulls() {
        let bytes = round_trip(&ty("Nullable(String)"), &[Value::Null, Value::string("x")]);
        assert_eq!(bytes, [1, 0, 0, 1, b'x']);
    }

    #[test]
    fn bad_values_are_engine_bugs() {
        let mut out = vec![9];
        for (name, value) in [
            ("Array(UInt8)", Value::Null),
            ("Array(UInt8)", Value::Array(Box::new([Value::Null]))),
            ("Map(String, UInt8)", Value::UInt64(1)),
            (
                "Tuple(UInt8, UInt8)",
                Value::Tuple(Box::new([Value::UInt64(1)])),
            ),
            (
                "Variant(String, UInt8)",
                Value::Variant(Box::new((2, Value::UInt64(1)))),
            ),
            ("Dynamic", Value::UInt64(1)),
            (
                "QBit(Float32, 2)",
                Value::Array(Box::new([Value::Float64(1.0)])),
            ),
            ("Nullable(Nothing)", Value::UInt64(1)),
        ] {
            let err = encode_column(&ty(name), &[value], &mut out).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::InternalError, "{name}");
            assert_eq!(
                out,
                [9],
                "{name}: a failed column leaves the buffer as it was"
            );
        }
        let err = encode_column(&ty("UInt8"), &[Value::Null], &mut out).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InternalError);
        let err =
            encode_column(&ty("LowCardinality(String)"), &[Value::Null], &mut out).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InternalError);
        let err = encode_column(&ty("UInt8"), &[Value::string("x")], &mut out).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InternalError);
    }

    /** Assert that decoding `bytes` as `rows` of `name` fails with `FORMAT_ERROR`. */
    fn damaged(name: &str, rows: usize, bytes: &[u8]) {
        let err = decode_column(&ty(name), rows, bytes).unwrap_err();
        assert_eq!(
            err.error_code(),
            ErrorCode::FormatError,
            "{name} {bytes:?}: {}",
            err.message()
        );
    }

    #[test]
    fn truncated_columns() {
        let cases: [(&str, &[Value]); 4] = [
            ("UInt32", &[Value::UInt64(1), Value::UInt64(2)]),
            ("String", &[Value::string("abc")]),
            ("Nullable(Int8)", &[Value::Null, Value::Int64(1)]),
            (
                "LowCardinality(Nullable(String))",
                &[Value::string("a"), Value::Null],
            ),
        ];
        for (name, values) in cases {
            let mut bytes = Vec::new();
            encode_column(&ty(name), values, &mut bytes).unwrap();
            for cut in 0..bytes.len() {
                damaged(name, values.len(), &bytes[..cut]);
            }
        }
    }

    #[test]
    fn extra_bytes() {
        damaged("UInt8", 1, &[1, 2]);
        let mut bytes = Vec::new();
        encode_column(
            &ty("LowCardinality(String)"),
            &[Value::string("a")],
            &mut bytes,
        )
        .unwrap();
        bytes.push(0);
        damaged("LowCardinality(String)", 1, &bytes);
        let mut rest = &bytes[..];
        let mut out = Vec::new();
        read_column(&ty("LowCardinality(String)"), 1, &mut rest, &mut out).unwrap();
        assert_eq!(rest, [0], "read_column leaves what follows");
    }

    #[test]
    fn values_the_type_does_not_have() {
        damaged("Bool", 1, &[2]);
        damaged("Enum8('a' = 1)", 1, &[2]);
        damaged("Nullable(UInt8)", 1, &[2, 0]);
    }

    #[test]
    fn damaged_low_cardinality() {
        let t = ty("LowCardinality(String)");
        let mut good = Vec::new();
        encode_column(&t, &[Value::string("a"), Value::string("b")], &mut good).unwrap();
        // An index past the keys.
        let mut bad = good.clone();
        *bad.last_mut().unwrap() = 3;
        damaged("LowCardinality(String)", 2, &bad);
        // Another key version.
        let mut bad = good.clone();
        bad[0] = 2;
        damaged("LowCardinality(String)", 2, &bad);
        // An unknown index width or flag; a dictionary outside the column.
        for index_type in [0x604u64, 0x1600, 0x700] {
            let mut bad = good.clone();
            bad[8..16].copy_from_slice(&index_type.to_le_bytes());
            damaged("LowCardinality(String)", 2, &bad);
        }
        // A key count no bytes could hold.
        let mut bad = good.clone();
        bad[16..24].copy_from_slice(&u64::MAX.to_le_bytes());
        damaged("LowCardinality(String)", 2, &bad);
        // A granule longer than the column, and an empty one.
        for rows in [3u64, 0] {
            let mut bad = good.clone();
            let at = bad.len() - 2 - 8;
            bad[at..at + 8].copy_from_slice(&rows.to_le_bytes());
            damaged("LowCardinality(String)", 2, &bad);
        }
    }

    /**
     * Write `granules` through the streams of `name`, assert each granule reads back alone
     * from where the streams stood before it, and return the streams.
     */
    fn stream_round_trip(name: &str, granules: &[&[Value]]) -> Vec<Vec<u8>> {
        let t = ty(name);
        let mut outs = vec![Vec::new(); streams(&t).len()];
        let mut marks = Vec::new();
        for granule in granules {
            marks.push(outs.iter().map(Vec::len).collect::<Vec<_>>());
            encode_streams(&t, granule.iter(), &mut outs).unwrap();
        }
        for (granule, mark) in granules.iter().zip(&marks) {
            let mut inputs: Vec<&[u8]> = outs.iter().zip(mark).map(|(o, &m)| &o[m..]).collect();
            let mut values = Vec::new();
            read_streams(&t, granule.len(), &mut inputs, &mut values).unwrap();
            assert_eq!(values, *granule, "{name}");
        }
        outs
    }

    #[test]
    fn streams_of_each_shape() {
        let cases: [(&str, &[&str]); 14] = [
            ("Int32", &[""]),
            (
                "SimpleAggregateFunction(max, Nullable(UInt8))",
                &["null", ""],
            ),
            ("LowCardinality(String)", &[""]),
            (
                "Array(Array(Nullable(UInt8)))",
                &["size0", "size1", "null", ""],
            ),
            (
                "Map(String, Array(UInt8))",
                &["size0", "keys", "values.size1", "values"],
            ),
            ("Tuple(a Int8, b Nullable(String))", &["1", "2.null", "2"]),
            ("Tuple()", &[""]),
            // Members in the type's order, by name.
            (
                "Variant(String, Array(UInt8))",
                &["variant_discr", "variant0.size0", "variant0", "variant1"],
            ),
            ("Nested(a Int8, b String)", &["size0", "1", "2"]),
            ("Point", &["1", "2"]),
            ("Ring", &["size0", "1", "2"]),
            ("QBit(Int8, 3)", &["1", "2", "3", "4", "5", "6", "7", "8"]),
            ("Dynamic", &[""]),
            ("JSON(a UInt8)", &[""]),
        ];
        for (name, paths) in cases {
            assert_eq!(streams(&ty(name)), paths, "{name}");
        }
        // The discriminators; LineString, MultiLineString, MultiPolygon, Point, Polygon, Ring, MultiPoint.
        assert_eq!(
            streams(&ty("Geometry")).len(),
            1 + 3 + 4 + 5 + 2 + 4 + 3 + 3
        );
    }

    #[test]
    fn a_granule_of_streams_is_the_column_split() {
        // One granule: a scalar stream and a LowCardinality stream are the column itself,
        // a Nullable column's two streams are its null map and its values.
        let cases: [(&str, &[Value]); 4] = [
            ("UInt16", &[Value::UInt64(1), Value::UInt64(300)]),
            (
                "Nullable(String)",
                &[Value::Null, Value::string("x"), Value::string("")],
            ),
            (
                "LowCardinality(Nullable(String))",
                &[Value::string("a"), Value::Null, Value::string("a")],
            ),
            ("Nullable(UInt8)", &[]),
        ];
        for (name, values) in cases {
            let outs = stream_round_trip(name, &[values]);
            let mut column = Vec::new();
            encode_column(&ty(name), values, &mut column).unwrap();
            assert_eq!(outs.concat(), column, "{name}");
        }
    }

    #[test]
    fn granules_read_alone() {
        let a: &[Value] = &[Value::string("a"), Value::string("b")];
        let b: &[Value] = &[Value::string("c")];
        stream_round_trip("String", &[a, b]);
        stream_round_trip("LowCardinality(String)", &[a, b, &[]]);
        stream_round_trip(
            "Nullable(Int64)",
            &[&[Value::Null, Value::Int64(-1)], &[Value::Int64(2)]],
        );
        // Each LowCardinality granule has a dictionary of its own.
        let outs = stream_round_trip("LowCardinality(String)", &[a, a]);
        assert_eq!(outs[0][..outs[0].len() / 2], outs[0][outs[0].len() / 2..]);
    }

    #[test]
    fn streams_that_do_not_match_the_type_are_engine_bugs() {
        let t = ty("Nullable(UInt8)");
        let err = encode_streams(&t, &[Value::Null], &mut [Vec::new()]).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InternalError);
        assert!(
            err.message().contains("has 2 streams, not 1"),
            "{}",
            err.message()
        );
        let err =
            read_streams(&ty("UInt8"), 0, &mut [&[][..], &[][..]], &mut Vec::new()).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InternalError);
        let err = encode_streams(&ty("UInt8"), &[Value::Null], &mut [Vec::new()]).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InternalError);
    }

    #[test]
    fn damaged_streams() {
        let t = ty("Nullable(UInt32)");
        let mut outs = [Vec::new(), Vec::new()];
        encode_streams(&t, &[Value::Null, Value::UInt64(5)], &mut outs).unwrap();
        for (map_cut, data_cut) in [(1, 8), (2, 7), (2, 3)] {
            let mut inputs = [&outs[0][..map_cut], &outs[1][..data_cut]];
            let err = read_streams(&t, 2, &mut inputs, &mut Vec::new()).unwrap_err();
            assert_eq!(
                err.error_code(),
                ErrorCode::FormatError,
                "{map_cut} {data_cut}"
            );
        }
        let mut inputs = [&[2u8, 0][..], &outs[1][..]];
        let err = read_streams(&t, 2, &mut inputs, &mut Vec::new()).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FormatError);
    }

    #[test]
    fn low_cardinality_reads_several_granules() {
        // Two granules, the second with keys of its own, as the engine may write them.
        let mut bytes = 1u64.to_le_bytes().to_vec();
        for (keys, indexes) in [
            (&["", "x"][..], &[1u8, 0][..]),
            (&["", "y"][..], &[1u8][..]),
        ] {
            bytes.extend_from_slice(&0x600u64.to_le_bytes());
            bytes.extend_from_slice(&(keys.len() as u64).to_le_bytes());
            for k in keys {
                bytes.push(k.len() as u8);
                bytes.extend_from_slice(k.as_bytes());
            }
            bytes.extend_from_slice(&(indexes.len() as u64).to_le_bytes());
            bytes.extend_from_slice(indexes);
        }
        let values = decode_column(&ty("LowCardinality(String)"), 3, &bytes).unwrap();
        assert_eq!(
            values,
            [Value::string("x"), Value::string(""), Value::string("y")]
        );
    }

    /** The values of `name` the texts are, as `CAST` reads them. */
    fn parse(name: &str, texts: &[&str]) -> Vec<Value> {
        let t = ty(name);
        texts
            .iter()
            .map(|text| {
                coordinator_types::read_text(&t, text.as_bytes())
                    .unwrap_or_else(|e| panic!("{name} {text}: {e}"))
            })
            .collect()
    }

    /** Composite columns, each with values that take every path of its streams. */
    const COMPOSITES: [(&str, &[&str]); 16] = [
        (
            "Array(Nullable(String))",
            &["['a', NULL]", "[]", "[NULL, '', 'bc']"],
        ),
        ("Array(Array(UInt8))", &["[[1, 2], []]", "[]", "[[3]]"]),
        (
            "Map(String, Array(Int32))",
            &["{'a': [1, -2], 'b': []}", "{}", "{'c': [3]}"],
        ),
        (
            "Tuple(a Int8, b Nullable(String), c Array(UInt16))",
            &["(1, 'x', [1, 2])", "(-1, NULL, [])"],
        ),
        ("Tuple()", &["()", "()"]),
        ("Array(Tuple())", &["[(), ()]", "[]"]),
        (
            "Variant(String, UInt64, Array(UInt8))",
            &["a", "NULL", "7", "[1, 2]", "b"],
        ),
        ("Nested(a Int8, b String)", &["[(1, 'x'), (2, 'y')]", "[]"]),
        (
            "LowCardinality(Nullable(String))",
            &["'a'", "NULL", "'a'", "''"],
        ),
        (
            "Array(LowCardinality(String))",
            &["['a', 'b', 'a']", "[]", "['c']"],
        ),
        ("Point", &["(1.5, -2)", "(0, 0)"]),
        ("Polygon", &["[[(0, 0), (1, 0), (1, 1)], []]", "[]"]),
        ("Geometry", &["(1, 2)", "[(1, 2), (3, 4)]", "NULL"]),
        (
            "QBit(Float32, 9)",
            &[
                "[1, -2, 3.5, 0, 0, 0, 0, 0, 9]",
                "[0, 0, 0, 0, 0, 0, 0, 0, -1]",
            ],
        ),
        ("QBit(Int8, 3)", &["[-128, 127, 1]", "[0, -1, 5]"]),
        ("Array(Nullable(Nothing))", &["[NULL, NULL]", "[]"]),
    ];

    #[test]
    fn composite_columns_round_trip() {
        for (name, texts) in COMPOSITES {
            round_trip(&ty(name), &parse(name, texts));
            round_trip(&ty(name), &[]);
        }
    }

    #[test]
    fn composite_granules_read_alone() {
        for (name, texts) in COMPOSITES {
            let values = parse(name, texts);
            let (a, b) = values.split_at(values.len() / 2);
            stream_round_trip(name, &[a, &[], b, &values]);
        }
    }

    #[test]
    fn empty_parts_of_a_granule_write_nothing() {
        // Arrays that are all empty leave the elements' streams untouched, and a variant
        // member no row has leaves its own.
        let outs = stream_round_trip(
            "Array(LowCardinality(String))",
            &[&parse("Array(LowCardinality(String))", &["[]", "[]"])],
        );
        assert_eq!(outs, [vec![0; 16], vec![]]);
        let outs = stream_round_trip(
            "Variant(String, UInt64)",
            &[&parse("Variant(String, UInt64)", &["a", "NULL"])],
        );
        assert_eq!(outs, [vec![0, 255], vec![1, b'a'], vec![]]);
    }

    /** A `Dynamic` value of `type_name` that is `text`. */
    fn dynamic(type_name: &str, text: &str) -> Value {
        Value::Dynamic(Box::new((
            ty(type_name),
            parse(type_name, &[text]).remove(0),
        )))
    }

    #[test]
    fn dynamic_keeps_max_types_and_shares_the_rest() {
        let values = [
            dynamic("Int64", "1"),
            dynamic("String", "'a'"),
            Value::Null,
            dynamic("Array(UInt8)", "[1, 2]"),
            dynamic("Int64", "-5"),
            dynamic("Tuple(a Int8)", "(3)"),
        ];
        for name in ["Dynamic", "Dynamic(max_types=2)", "Dynamic(max_types=0)"] {
            let bytes = round_trip(&ty(name), &values);
            let mut input = &bytes[..];
            assert_eq!(read_u64(&mut input).unwrap(), 1, "{name}: V1");
            let kept = if name == "Dynamic" {
                4
            } else if name.contains('2') {
                2
            } else {
                0
            };
            assert_eq!(&input[..2], &[kept, kept], "{name}: the type count, twice");
            stream_round_trip(name, &[&values[..3], &values[3..]]);
        }
        // The first two types seen stay members: Int64 and String, members by name with
        // SharedVariant between them.
        let bytes = round_trip(&ty("Dynamic(max_types=2)"), &values);
        let names = [
            5, b'I', b'n', b't', b'6', b'4', 6, b'S', b't', b'r', b'i', b'n', b'g',
        ];
        assert_eq!(&bytes[10..23], &names);
        assert_eq!(&bytes[23 + 8..23 + 8 + 6], &[0, 2, 255, 1, 0, 1]);
    }

    #[test]
    fn json_paths_are_typed_dynamic_or_shared() {
        let name = "JSON(max_dynamic_paths=1, a UInt8)";
        let values = parse(
            name,
            &[
                r#"{"a": 1, "b": "x", "c": [1, 2]}"#,
                r#"{"c": 3.5, "d": {"e": true}}"#,
                "{}",
            ],
        );
        let bytes = round_trip(&ty(name), &values);
        let mut input = &bytes[..];
        assert_eq!(read_u64(&mut input).unwrap(), 0, "V1");
        // One dynamic path, the first in order: b.
        assert_eq!(&input[..4], &[1, 1, 1, b'b']);
        stream_round_trip(name, &[&values[..1], &values[1..]]);
        round_trip(&ty("JSON"), &parse("JSON", &[r#"{"k": [1, "x"]}"#, "{}"]));
    }

    #[test]
    fn truncated_composite_columns() {
        for (name, texts) in COMPOSITES {
            let values = parse(name, texts);
            let mut bytes = Vec::new();
            encode_column(&ty(name), &values, &mut bytes).unwrap();
            for cut in 0..bytes.len() {
                damaged(name, values.len(), &bytes[..cut]);
            }
        }
    }

    #[test]
    fn damaged_composite_columns() {
        // Array offsets that decrease.
        let mut bad = 2u64.to_le_bytes().to_vec();
        bad.extend_from_slice(&1u64.to_le_bytes());
        bad.extend_from_slice(&[1, 2]);
        damaged("Array(UInt8)", 2, &bad);
        // A count of elements no bytes could hold.
        damaged("Array(UInt8)", 1, &u64::MAX.to_le_bytes());
        damaged("Array(Tuple())", 1, &u64::MAX.to_le_bytes());
        // A discriminator past the members; another discriminators mode.
        damaged("Variant(String, UInt8)", 1, &[0, 0, 0, 0, 0, 0, 0, 0, 2]);
        damaged("Variant(String, UInt8)", 1, &[1, 0, 0, 0, 0, 0, 0, 0, 1, 7]);
        // A Dynamic type name that is not a type, too many types, another version.
        let mut bad = vec![1, 0, 0, 0, 0, 0, 0, 0, 1, 1, 4, b'N', b'o', b'p', b'e'];
        bad.extend_from_slice(&[0; 8]);
        bad.push(255);
        damaged("Dynamic", 1, &bad);
        damaged("Dynamic", 1, &[1, 0, 0, 0, 0, 0, 0, 0, 255, 1, 255, 1]);
        damaged("Dynamic", 1, &[3, 0, 0, 0, 0, 0, 0, 0, 0]);
        // JSON in the string serialization the engine writes only on request.
        damaged("JSON", 1, &[1, 0, 0, 0, 0, 0, 0, 0, 2, b'{', b'}']);
    }

    #[test]
    fn damaged_composite_streams() {
        let t = ty("Array(UInt8)");
        // Sizes that add up past u64.
        let sizes: Vec<u8> = [u64::MAX, 1].iter().flat_map(|s| s.to_le_bytes()).collect();
        let err = read_streams(&t, 2, &mut [&sizes[..], &[1u8][..]], &mut Vec::new()).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FormatError);
        // More elements than the streams hold.
        let err = read_streams(
            &t,
            1,
            &mut [&5u64.to_le_bytes()[..], &[1u8][..]],
            &mut Vec::new(),
        )
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FormatError);
        let err = read_streams(
            &ty("Variant(String, UInt8)"),
            1,
            &mut [&[3u8][..], &[][..], &[][..]],
            &mut Vec::new(),
        )
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FormatError);
        let err = encode_streams(&ty("Tuple(UInt8, String)"), &[], &mut [Vec::new()]).unwrap_err();
        assert!(
            err.message().contains("has 2 streams, not 1"),
            "{}",
            err.message()
        );
    }

    #[test]
    fn read_column_with_budget_does_not_multiply_memory_for_deeply_nested_arrays() {
        let data_type = ty("Array(Array(Array(Array(Array(String)))))");
        let payload = Value::String(vec![b'x'; 2048].into());
        let values: Vec<Value> = (0..8)
            .map(|_| {
                let mut v = payload.clone();
                for _ in 0..5 {
                    v = Value::Array(Box::new([v]));
                }
                v
            })
            .collect();
        let mut encoded = Vec::new();
        encode_column(&data_type, &values, &mut encoded).unwrap();

        let actual: u64 = values.iter().map(value_bytes).sum::<usize>() as u64;
        // Budget allows realistic overhead (< 2x actual), whereas charging once per array layer
        // previously required ~6x actual and failed with MEMORY_LIMIT_EXCEEDED.
        let budget = actual + 4096;
        let tracker = coordinator_memory::MemoryTracker::new(budget);
        let mut reservation = coordinator_memory::Reservation::new(&tracker);
        let mut input = encoded.as_slice();
        let mut decoded = Vec::new();
        read_column_with_budget(
            &data_type,
            values.len(),
            &mut input,
            &mut decoded,
            ErrorCode::FormatError,
            &mut reservation,
        )
        .expect("deeply nested arrays should fit within realistic memory budget");

        assert_eq!(decoded, values);
        assert_eq!(reservation.bytes(), actual);
        assert!(tracker.peak() <= budget);
    }

    #[test]
    fn read_column_with_budget_does_not_double_count_nested_low_cardinality_and_composites() {
        let lc_type = ty("Array(LowCardinality(String))");
        let big = Value::String(vec![b'a'; 1024].into());
        let lc_values: Vec<Value> = (0..8)
            .map(|_| Value::Array(Box::new([big.clone(), big.clone()])))
            .collect();
        let mut lc_encoded = Vec::new();
        encode_column(&lc_type, &lc_values, &mut lc_encoded).unwrap();

        let lc_actual: u64 = lc_values.iter().map(value_bytes).sum::<usize>() as u64;
        // Include dictionary key (~1 KiB) + small Value-header headroom, strictly below 2x actual.
        let lc_budget = lc_actual + 4096;
        let tracker = coordinator_memory::MemoryTracker::new(lc_budget);
        let mut reservation = coordinator_memory::Reservation::new(&tracker);
        let mut input = lc_encoded.as_slice();
        let mut decoded = Vec::new();
        read_column_with_budget(
            &lc_type,
            lc_values.len(),
            &mut input,
            &mut decoded,
            ErrorCode::FormatError,
            &mut reservation,
        )
        .expect("Array(LowCardinality(String)) must not double-count expanded strings");
        assert_eq!(decoded, lc_values);
        assert_eq!(reservation.bytes(), lc_actual);

        let tuple_type = ty("Array(Tuple(Array(String), Map(String, String)))");
        let row_val = Value::Array(Box::new([Value::Tuple(Box::new([
            Value::Array(Box::new([Value::String(vec![b's'; 2048].into())])),
            Value::Map(Box::new([(
                Value::String(vec![b'k'; 512].into()),
                Value::String(vec![b'v'; 2048].into()),
            )])),
        ]))]));
        let tuple_values = vec![row_val; 4];
        let mut tuple_encoded = Vec::new();
        encode_column(&tuple_type, &tuple_values, &mut tuple_encoded).unwrap();

        let tuple_actual: u64 = tuple_values.iter().map(value_bytes).sum::<usize>() as u64;
        let tuple_budget = tuple_actual + 4096;
        let tracker = coordinator_memory::MemoryTracker::new(tuple_budget);
        let mut reservation = coordinator_memory::Reservation::new(&tracker);
        let mut input = tuple_encoded.as_slice();
        let mut decoded = Vec::new();
        read_column_with_budget(
            &tuple_type,
            tuple_values.len(),
            &mut input,
            &mut decoded,
            ErrorCode::FormatError,
            &mut reservation,
        )
        .expect("nested Tuple/Array/Map must not charge child payloads at every level");
        assert_eq!(decoded, tuple_values);
        assert_eq!(reservation.bytes(), tuple_actual);
    }
}
