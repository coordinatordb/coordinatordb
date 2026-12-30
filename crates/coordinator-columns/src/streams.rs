/*!
 * The streams of a column, for engines that store a column in granules (runs of rows
 * read alone), with every granule
 * position-independent, so a mark (where each stream stood before a granule) is all a
 * reader needs.
 *
 * A stream has a path, segments joined by `.`: `""` is the column's own data. Composite
 * types split their parts into streams of their own, so a reader of an array's sizes
 * or of one tuple element reads no other bytes:
 *
 * | Type at path `p`, array depth `d` | Streams, in order |
 * |---|---|
 * | `Nullable(T)` | `p.null` (one byte per row, 1 for NULL); then `T`'s at `p`, `T`'s default under each NULL |
 * | `Array(T)`, `Nested(...)` | `p.size<d>` (each array's length, `UInt64`); then `T`'s at `p`, depth `d + 1`, for every element |
 * | `Map(K, V)` | `p.size<d>`; then `K`'s at `p.keys`, `V`'s at `p.values`, depth `d + 1` |
 * | `Tuple(T1, ...)` | each `Ti`'s at `p.<i>` (`i` from 1) |
 * | `Variant(T0, ...)` | `p.variant_discr` (one discriminator per row, 255 for NULL); then each `Ti`'s at `p.variant<i>`, for its rows |
 * | `QBit(T, N)` | each bit plane `p.<j>` (`j` from 1), a `FixedString` per row |
 * | `Point`, ..., `Geometry` | as their storage types |
 * | `SimpleAggregateFunction(f, T)` | `T`'s |
 * | any other type | `p`: each granule is the type's whole `Native` column, its prefix included |
 *
 * The last row covers scalars, and the types whose `Native` column starts with what the
 * granule's values hold (`LowCardinality`'s keys, `Dynamic`'s types, `JSON`'s paths):
 * each granule carries its own, so it reads alone. A part of a composite type with no
 * rows in a granule writes nothing to its stream.
 *
 * Tuple elements and variant members use position segments, keeping stream names
 * short and avoiding name and type escaping.
 */

use std::slice::IterMut;

use coordinator_types::{DataType, Error, ErrorCode, MapDef, QBitDef, Result, TupleDef, Value};

use crate::native::{self, check_count};
use crate::{corrupt, mismatch, qbit, take};

/** The segment of a `Nullable`'s null map. */
const NULL_MAP: &str = "null";
/** The segment of a `Variant`'s discriminators. */
const VARIANT_DISCRIMINATORS: &str = "variant_discr";

/** How a column of a type splits into streams. */
enum Layout<'t> {
    /** One stream, the whole column. */
    Whole,
    Nullable(&'t DataType),
    Array(&'t DataType),
    Map(&'t MapDef),
    Tuple(&'t TupleDef),
    Variant(&'t [DataType]),
    QBit(&'t QBitDef),
    /** As another type: a geometry's or a `Nested`'s storage type. */
    As(DataType),
}

fn layout(ty: &DataType) -> Layout<'_> {
    match ty {
        DataType::SimpleAggregateFunction(sig) => layout(&sig.args[0]),
        DataType::Nullable(inner) => Layout::Nullable(inner),
        DataType::Array(element) => Layout::Array(element),
        DataType::Map(def) => Layout::Map(def),
        // An empty tuple has a stream of its own, a byte per row.
        DataType::Tuple(def) if !def.elements.is_empty() => Layout::Tuple(def),
        DataType::Variant(def) => Layout::Variant(&def.members),
        DataType::QBit(def) => Layout::QBit(def),
        DataType::Geo(_) | DataType::Nested(_) => Layout::As(ty.storage_type()),
        _ => Layout::Whole,
    }
}

/** `path` and `segment` joined by `.`. */
fn join(path: &str, segment: &str) -> String {
    if path.is_empty() {
        segment.to_owned()
    } else {
        format!("{path}.{segment}")
    }
}

/** Append the paths of the streams of a column of `ty` at `path` and array depth `depth`. */
pub(crate) fn paths(ty: &DataType, path: &str, depth: usize, out: &mut Vec<String>) {
    match layout(ty) {
        Layout::Whole => out.push(path.to_owned()),
        Layout::Nullable(inner) => {
            out.push(join(path, NULL_MAP));
            paths(inner, path, depth, out);
        }
        Layout::Array(element) => {
            out.push(join(path, &format!("size{depth}")));
            paths(element, path, depth + 1, out);
        }
        Layout::Map(def) => {
            out.push(join(path, &format!("size{depth}")));
            paths(&def.key, &join(path, "keys"), depth + 1, out);
            paths(&def.value, &join(path, "values"), depth + 1, out);
        }
        Layout::Tuple(def) => {
            for (i, element) in def.elements.iter().enumerate() {
                paths(element, &join(path, &(i + 1).to_string()), depth, out);
            }
        }
        Layout::Variant(members) => {
            out.push(join(path, VARIANT_DISCRIMINATORS));
            for (i, member) in members.iter().enumerate() {
                paths(member, &join(path, &format!("variant{i}")), depth, out);
            }
        }
        Layout::QBit(def) => {
            out.extend((1..=qbit::Planes::of(def).count()).map(|j| join(path, &j.to_string())))
        }
        Layout::As(storage) => paths(&storage, path, depth, out),
    }
}

/** The number of streams of a column of `ty`. */
pub(crate) fn count(ty: &DataType) -> usize {
    match layout(ty) {
        Layout::Whole => 1,
        Layout::Nullable(inner) => 1 + count(inner),
        Layout::Array(element) => 1 + count(element),
        Layout::Map(def) => 1 + count(&def.key) + count(&def.value),
        Layout::Tuple(def) => def.elements.iter().map(count).sum(),
        Layout::Variant(members) => 1 + members.iter().map(count).sum::<usize>(),
        Layout::QBit(def) => qbit::Planes::of(def).count(),
        Layout::As(storage) => count(&storage),
    }
}

/**
 * Read a `QBit` granule from the streams selected by `selected`, leaving every other
 * stream untouched. Each selected stream contributes one plane of every row.
 */
pub(crate) fn read_qbit(
    ty: &DataType,
    rows: usize,
    inputs: &mut [&[u8]],
    selected: &[bool],
    precision: u32,
    used_dims: usize,
    out: &mut Vec<Value>,
) -> Result<()> {
    let DataType::QBit(def) = ty else {
        return Err(Error::internal("partial QBit read requires a QBit column"));
    };
    let planes = qbit::Planes::of(def);
    if precision == 0
        || precision > def.element_bits()
        || used_dims == 0
        || used_dims > def.dimension as usize
        || !used_dims.is_multiple_of(planes.stride)
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "QBit precision and used dimensions are outside the type's domain",
        ));
    }
    if inputs.len() != planes.count() || selected.len() != planes.count() {
        return Err(missing_stream(ty));
    }
    let strides = used_dims / planes.stride;
    for stride in 0..strides {
        for plane in 0..precision as usize {
            if !selected[stride * planes.bits + plane] {
                return Err(Error::internal("a required QBit plane is not selected"));
            }
        }
    }
    let plane_bytes = rows
        .checked_mul(planes.bytes)
        .ok_or_else(|| corrupt("too many rows"))?;
    let mut columns = Vec::with_capacity(planes.count());
    for (input, selected) in inputs.iter_mut().zip(selected) {
        columns.push(if *selected {
            Some(take(input, plane_bytes)?)
        } else {
            None
        });
    }
    qbit::untranspose_rows_approx(def, &planes, &columns, rows, precision, used_dims, out);
    Ok(())
}

/** The error of a stream list shorter than the type's: [`count`] is checked first, so an engine bug. */
fn missing_stream(ty: &DataType) -> Error {
    Error::internal(format!("a stream of a {ty} column is missing"))
}

/**
 * Append one granule, the column of `values` of `ty`, to the next streams of `outs`.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` when a value is not one of `ty`, or `outs` ends first.
 */
pub(crate) fn encode(
    ty: &DataType,
    values: &[&Value],
    outs: &mut IterMut<'_, Vec<u8>>,
) -> Result<()> {
    let mut next = || outs.next().ok_or_else(|| missing_stream(ty));
    match layout(ty) {
        Layout::Whole => {
            let out = next()?;
            if !values.is_empty() {
                crate::write_whole(ty, values, out)?;
            }
            Ok(())
        }
        Layout::Nullable(inner) => {
            next()?.extend(values.iter().map(|v| u8::from(v.is_null())));
            let default = inner.default_value();
            let inner_values: Vec<&Value> = values
                .iter()
                .map(|&v| if v.is_null() { &default } else { v })
                .collect();
            encode(inner, &inner_values, outs)
        }
        Layout::Array(element) => {
            let sizes = next()?;
            let mut items = Vec::new();
            for &value in values {
                let Value::Array(elements) = value else {
                    return Err(mismatch(ty, value));
                };
                sizes.extend_from_slice(&(elements.len() as u64).to_le_bytes());
                items.extend(elements.iter());
            }
            encode(element, &items, outs)
        }
        Layout::Map(def) => {
            let sizes = next()?;
            let (mut keys, mut entries) = (Vec::new(), Vec::new());
            for &value in values {
                let Value::Map(pairs) = value else {
                    return Err(mismatch(ty, value));
                };
                sizes.extend_from_slice(&(pairs.len() as u64).to_le_bytes());
                keys.extend(pairs.iter().map(|(k, _)| k));
                entries.extend(pairs.iter().map(|(_, v)| v));
            }
            encode(&def.key, &keys, outs)?;
            encode(&def.value, &entries, outs)
        }
        Layout::Tuple(def) => {
            for (i, element) in def.elements.iter().enumerate() {
                let fields = values
                    .iter()
                    .map(|&v| match v {
                        Value::Tuple(fields) if fields.len() == def.elements.len() => {
                            Ok(&fields[i])
                        }
                        _ => Err(mismatch(ty, v)),
                    })
                    .collect::<Result<Vec<_>>>()?;
                encode(element, &fields, outs)?;
            }
            Ok(())
        }
        Layout::Variant(members) => {
            let (discriminators, groups) = native::split_variant(ty, members, values)?;
            next()?.extend_from_slice(&discriminators);
            for (member, group) in members.iter().zip(&groups) {
                encode(member, group, outs)?;
            }
            Ok(())
        }
        Layout::QBit(def) => {
            let planes = qbit::Planes::of(def);
            let rows = qbit::transpose_rows(ty, def, &planes, values)?;
            for p in 0..planes.count() {
                let out = next()?;
                qbit::plane(&planes, &rows, p).for_each(|bytes| out.extend_from_slice(bytes));
            }
            Ok(())
        }
        Layout::As(storage) => encode(&storage, values, outs),
    }
}

/** The bytes left in the next `streams` streams of `inputs` after skipping `skip`: a bound on the values they hold. */
fn bytes_left(inputs: &IterMut<'_, &[u8]>, skip: usize, streams: usize) -> usize {
    inputs
        .as_slice()
        .iter()
        .skip(skip)
        .take(streams)
        .map(|input| input.len())
        .sum()
}

/**
 * Read `rows` array sizes from `input` and return each array's end offset.
 *
 * # Errors
 *
 * `FORMAT_ERROR` when the bytes end first or the sizes add up past `u64`.
 */
fn read_sizes(rows: usize, input: &mut &[u8]) -> Result<Vec<u64>> {
    let bytes = take(
        input,
        rows.checked_mul(8)
            .ok_or_else(|| corrupt("too many rows"))?,
    )?;
    let mut ends = Vec::with_capacity(rows);
    let mut total = 0u64;
    for chunk in bytes.as_chunks::<8>().0 {
        let size = u64::from_le_bytes(*chunk);
        total = total
            .checked_add(size)
            .ok_or_else(|| corrupt(format!("array sizes add up past {}", u64::MAX)))?;
        ends.push(total);
    }
    Ok(ends)
}

/**
 * Read one granule of `rows` values of `ty` from the next streams of `inputs`, advancing
 * each past the granule, and append the values to `out`.
 *
 * # Errors
 *
 * `FORMAT_ERROR` when a stream ends inside the granule or holds what no granule of `ty`
 * is; `INTERNAL_ERROR` when `inputs` ends first.
 */
pub(crate) fn read(
    ty: &DataType,
    rows: usize,
    inputs: &mut IterMut<'_, &[u8]>,
    out: &mut Vec<Value>,
) -> Result<()> {
    match layout(ty) {
        Layout::Whole => {
            let input = inputs.next().ok_or_else(|| missing_stream(ty))?;
            if rows > 0 {
                // Every non-empty column takes at least one byte per row; reject truncated
                // streams before nested codecs (such as JSON) allocate per-row vectors.
                check_count(ty, rows as u64, input.len())?;
                crate::read_column(ty, rows, input, out)?;
            }
            Ok(())
        }
        Layout::Nullable(inner) => {
            let map = take(inputs.next().ok_or_else(|| missing_stream(ty))?, rows)?;
            native::read_nullable(map, out, |n, values| read(inner, n, inputs, values))
        }
        Layout::Array(element) => {
            let ends = read_sizes(rows, inputs.next().ok_or_else(|| missing_stream(ty))?)?;
            let total = ends.last().copied().unwrap_or(0);
            check_count(element, total, bytes_left(inputs, 0, count(element)))?;
            let mut items = Vec::with_capacity(total as usize);
            read(element, total as usize, inputs, &mut items)?;
            native::split_arrays(&ends, items, out);
            Ok(())
        }
        Layout::Map(def) => {
            let ends = read_sizes(rows, inputs.next().ok_or_else(|| missing_stream(ty))?)?;
            let total = ends.last().copied().unwrap_or(0);
            let key_streams = count(&def.key);
            let val_streams = count(&def.value);
            check_count(&def.key, total, bytes_left(inputs, 0, key_streams))?;
            check_count(
                &def.value,
                total,
                bytes_left(inputs, key_streams, val_streams),
            )?;
            let (mut keys, mut entries) = (
                Vec::with_capacity(total as usize),
                Vec::with_capacity(total as usize),
            );
            read(&def.key, total as usize, inputs, &mut keys)?;
            read(&def.value, total as usize, inputs, &mut entries)?;
            native::split_maps(&ends, keys, entries, out);
            Ok(())
        }
        Layout::Tuple(def) => {
            let mut skip = 0;
            for element in def.elements.iter() {
                let n = count(element);
                if inputs.as_slice().len() < skip + n {
                    return Err(missing_stream(ty));
                }
                // Check every element's stream byte bound before allocating per-row storage.
                check_count(element, rows as u64, bytes_left(inputs, skip, n))?;
                skip += n;
            }
            let mut columns = Vec::with_capacity(def.elements.len());
            for element in def.elements.iter() {
                let mut column = Vec::with_capacity(rows);
                read(element, rows, inputs, &mut column)?;
                columns.push(column.into_iter());
            }
            native::zip_tuples(rows, columns, out);
            Ok(())
        }
        Layout::Variant(members) => {
            let discriminators = take(inputs.next().ok_or_else(|| missing_stream(ty))?, rows)?;
            native::read_variant(members, discriminators, out, |member, n, values| {
                read(&members[member], n, inputs, values)
            })
        }
        Layout::QBit(def) => {
            let planes = qbit::Planes::of(def);
            let plane_bytes = rows
                .checked_mul(planes.bytes)
                .ok_or_else(|| corrupt("too many rows"))?;
            let columns = (0..planes.count())
                .map(|_| {
                    take(
                        inputs.next().ok_or_else(|| missing_stream(ty))?,
                        plane_bytes,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            qbit::untranspose_rows(def, &planes, &columns, rows, out);
            Ok(())
        }
        Layout::As(storage) => read(&storage, rows, inputs, out),
    }
}

#[cfg(test)]
mod tests {
    use coordinator_types::{DataType, ErrorCode};

    #[test]
    fn tuple_and_json_streams_reject_oversized_row_count_before_allocating() {
        let tuple_ty = DataType::from_name("Tuple(UInt8, String)").unwrap();
        let mut inputs = [&[][..], &[][..]];
        let mut out = Vec::new();
        let err =
            crate::read_streams(&tuple_ty, u32::MAX as usize, &mut inputs, &mut out).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FormatError);
        assert!(out.is_empty());

        let json_ty = DataType::from_name("JSON").unwrap();
        // Minimal valid JSON v3 prefix (version = 3, 0 dynamic paths, shared map = 0) with no row data.
        let mut prefix = Vec::new();
        prefix.extend_from_slice(&3u64.to_le_bytes());
        prefix.push(0);
        prefix.push(0);
        let mut inputs = [prefix.as_slice()];
        let err =
            crate::read_streams(&json_ty, u32::MAX as usize, &mut inputs, &mut out).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FormatError);
        assert!(out.is_empty());
    }
}
