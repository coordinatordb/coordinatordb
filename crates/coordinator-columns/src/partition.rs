/*!
 * Deterministic 64-bit hash partitioning of columnar [`Block`]s for distributed shuffle.
 *
 * Uses fixed-key `SipHasher13` so every node in a heterogeneous cluster (x86_64, aarch64,
 * different process restarts) routes equal key tuples to the exact same destination bucket.
 * Partitioning produces zero-copy [`Block`] views backed by [`RowSelection`] without
 * copying column buffers.
 */

use std::hash::{Hash, Hasher};

use coordinator_types::{
    BitmapValue, Collation, DataType, Error, ErrorCode, Result, Value, bf16_to_f32, f16_to_f64,
    sort_key_bytes,
};
use siphasher::sip::SipHasher13;

use crate::{Block, CodesView, Column, ColumnView, OffsetsView, RowSelection};

/** Fixed SipHash-1-3 key 0 shared across all cluster nodes for deterministic routing. */
const SHUFFLE_HASH_K0: u64 = 0x5348_5546_464c_4530;
/** Fixed SipHash-1-3 key 1 shared across all cluster nodes for deterministic routing. */
const SHUFFLE_HASH_K1: u64 = 0x434f_4f52_4449_4e41;

/**
 * How rows containing at least one `NULL` join/group key are routed during hash shuffle.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NullKeyPolicy {
    /**
     * `GROUP BY` / `DISTINCT`: `NULL` is a regular group key and routes to the
     * deterministic hash bucket of the full key tuple.
     */
    HashNull,
    /**
     * `INNER JOIN` / `SEMI JOIN`: rows with a `NULL` join key can never match any peer row
     * and are discarded at the sender before network serialization.
     */
    DropNull,
    /**
     * `LEFT` / `RIGHT` / `FULL` / `ANTI JOIN`: rows with a `NULL` join key never match
     * remote rows, so they remain on the sender's own `local_bucket` without network traffic.
     */
    KeepLocal(usize),
}

/**
 * Partition `block` into `bucket_count` disjoint zero-copy [`Block`] slices according to
 * the deterministic 64-bit hash of `key_columns` (with optional per-key `collations`).
 *
 * Returns a vector of length `bucket_count` where empty buckets are `None`. When every
 * row in `block` routes to a single bucket, that bucket reuses `block.clone()` directly
 * without allocating a row-index array.
 *
 * # Errors
 *
 * Returns `INVALID_ARGUMENT` if `bucket_count == 0`, `key_columns` is empty, or
 * `KeepLocal(bucket)` is out of bounds; returns `INTERNAL_ERROR` if any key column index
 * is not materialized in `block`.
 */
pub fn partition_block_by_hash(
    block: &Block,
    key_columns: &[usize],
    collations: &[Collation],
    bucket_count: usize,
    null_policy: NullKeyPolicy,
) -> Result<Vec<Option<Block>>> {
    if bucket_count == 0 {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "shuffle bucket_count must be at least 1",
        ));
    }
    if key_columns.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "shuffle key_columns must not be empty",
        ));
    }
    if let NullKeyPolicy::KeepLocal(local) = null_policy
        && local >= bucket_count
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("KeepLocal bucket {local} out of bounds for {bucket_count} buckets"),
        ));
    }

    let row_count = block.rows();
    if row_count == 0 {
        return Ok(vec![None; bucket_count]);
    }

    let mut cols: Vec<&Column> = Vec::with_capacity(key_columns.len());
    for &col_idx in key_columns {
        cols.push(block.column(col_idx)?);
    }

    // Fast path for single-bucket shuffle when NULL rows are retained.
    if bucket_count == 1 && !matches!(null_policy, NullKeyPolicy::DropNull) {
        return Ok(vec![Some(block.clone())]);
    }

    let mut buckets: Vec<Vec<u32>> = (0..bucket_count)
        .map(|_| Vec::with_capacity((row_count / bucket_count).max(8)))
        .collect();

    for row in 0..row_count {
        let mut hasher = SipHasher13::new_with_keys(SHUFFLE_HASH_K0, SHUFFLE_HASH_K1);
        let mut saw_null = false;

        for (i, col) in cols.iter().enumerate() {
            let collation = collations.get(i).copied().unwrap_or(Collation::Binary);
            let is_null = hash_column_cell(col, row, collation, &mut hasher)?;
            if is_null {
                saw_null = true;
                if !matches!(null_policy, NullKeyPolicy::HashNull) {
                    break;
                }
            }
        }

        if saw_null {
            match null_policy {
                NullKeyPolicy::HashNull => {
                    let b = (hasher.finish() as usize) % bucket_count;
                    buckets[b].push(row as u32);
                }
                NullKeyPolicy::DropNull => {}
                NullKeyPolicy::KeepLocal(local) => {
                    buckets[local].push(row as u32);
                }
            }
        } else {
            let b = (hasher.finish() as usize) % bucket_count;
            buckets[b].push(row as u32);
        }
    }

    let mut out = Vec::with_capacity(bucket_count);
    for indices in buckets {
        if indices.is_empty() {
            out.push(None);
        } else if indices.len() == row_count {
            out.push(Some(block.clone()));
        } else {
            out.push(Some(block.selected(RowSelection::indices(indices))?));
        }
    }
    Ok(out)
}

/**
 * Hash a single cell `(col, row)` into `hasher` and return `true` when the cell is `NULL`.
 */
fn hash_column_cell(
    col: &Column,
    row: usize,
    collation: Collation,
    hasher: &mut SipHasher13,
) -> Result<bool> {
    match col {
        Column::Constant { value, .. } => {
            if value.is_null() {
                hasher.write_u8(0);
                return Ok(true);
            }
            hasher.write_u8(1);
            hash_value(value, collation, hasher);
            Ok(false)
        }
        Column::Buffer { values, selection } => {
            let src = selection.source_row(row);
            let view = values.view();
            if let Some(nulls) = view.nulls
                && nulls[src] != 0
            {
                hasher.write_u8(0);
                return Ok(true);
            }
            hash_view_cell(&view.values, src, collation, hasher)
        }
    }
}

fn hash_view_cell(
    view: &ColumnView<'_>,
    src: usize,
    collation: Collation,
    hasher: &mut SipHasher13,
) -> Result<bool> {
    match view {
        ColumnView::UInt8(v) => {
            hasher.write_u8(1);
            hasher.write_u64(u64::from(v[src]));
            Ok(false)
        }
        ColumnView::UInt16(v) => {
            hasher.write_u8(1);
            hasher.write_u64(u64::from(v[src]));
            Ok(false)
        }
        ColumnView::UInt32(v) => {
            hasher.write_u8(1);
            hasher.write_u64(u64::from(v[src]));
            Ok(false)
        }
        ColumnView::UInt64(v) => {
            hasher.write_u8(1);
            hasher.write_u64(v[src]);
            Ok(false)
        }
        ColumnView::Int8(v) => {
            hasher.write_u8(1);
            hasher.write_i64(i64::from(v[src]));
            Ok(false)
        }
        ColumnView::Int16(v) => {
            hasher.write_u8(1);
            hasher.write_i64(i64::from(v[src]));
            Ok(false)
        }
        ColumnView::Int32(v) => {
            hasher.write_u8(1);
            hasher.write_i64(i64::from(v[src]));
            Ok(false)
        }
        ColumnView::Int64(v) => {
            hasher.write_u8(1);
            hasher.write_i64(v[src]);
            Ok(false)
        }
        ColumnView::UInt128(v) => {
            hasher.write_u8(1);
            hasher.write(&v[src].to_le_bytes());
            Ok(false)
        }
        ColumnView::Int128(v) => {
            hasher.write_u8(1);
            hasher.write(&v[src].to_le_bytes());
            Ok(false)
        }
        ColumnView::Float32(v) => {
            hasher.write_u8(1);
            hasher.write_u64(canonical_f64_bits(f64::from(v[src])));
            Ok(false)
        }
        ColumnView::Float64(v) => {
            hasher.write_u8(1);
            hasher.write_u64(canonical_f64_bits(v[src]));
            Ok(false)
        }
        ColumnView::Fixed { ty, width, bytes } => {
            hasher.write_u8(1);
            let slice = &bytes[src * *width..(src + 1) * *width];
            match ty {
                DataType::Float16 => {
                    let bits = u16::from_le_bytes([slice[0], slice[1]]);
                    hasher.write_u64(canonical_f64_bits(f16_to_f64(bits)));
                }
                DataType::BFloat16 => {
                    let bits = u16::from_le_bytes([slice[0], slice[1]]);
                    hasher.write_u64(canonical_f64_bits(f64::from(bf16_to_f32(bits))));
                }
                DataType::FixedString(_) => hash_string_bytes(slice, collation, hasher),
                DataType::Uuid => {
                    // ColumnBuffer stores UUID as [high_le, low_le], while Value::UInt128 stores
                    // [low_le, high_le]. Swap halves so Fixed and Constant/Values hash identically.
                    hasher.write(&slice[8..16]);
                    hasher.write(&slice[0..8]);
                }
                DataType::IPv6 => {
                    // ColumnBuffer stores IPv6 big-endian, while Value::UInt128 hashes little-endian.
                    let mut be = [0u8; 16];
                    be.copy_from_slice(slice);
                    hasher.write(&u128::from_be_bytes(be).to_le_bytes());
                }
                _ => {
                    // UInt256, Int256, wide Decimals: raw little-endian bytes
                    // matching `Value::UInt128` / `Value::Int128` / `Value::UInt256` / `Value::Int256`.
                    hasher.write(slice);
                }
            }
            Ok(false)
        }
        ColumnView::Strings { ends, bytes } => {
            hasher.write_u8(1);
            let start = if src == 0 {
                0
            } else {
                match ends {
                    OffsetsView::U32(e) => e[src - 1] as usize,
                    OffsetsView::U64(e) => e[src - 1] as usize,
                }
            };
            let end = ends.end(src);
            hash_string_bytes(&bytes[start..end], collation, hasher);
            Ok(false)
        }
        ColumnView::Bitmaps { ends, bytes } => {
            hasher.write_u8(1);
            let start = if src == 0 {
                0
            } else {
                match ends {
                    OffsetsView::U32(e) => e[src - 1] as usize,
                    OffsetsView::U64(e) => e[src - 1] as usize,
                }
            };
            let end = ends.end(src);
            let bm = BitmapValue::from_bytes(&bytes[start..end])?;
            bm.hash_canonical(hasher);
            Ok(false)
        }
        ColumnView::Dictionary {
            keys,
            codes,
            nullable,
        } => {
            let code = match codes {
                CodesView::U8(c) => c[src] as usize,
                CodesView::U16(c) => c[src] as usize,
                CodesView::U32(c) => c[src] as usize,
                CodesView::U64(c) => c[src] as usize,
            };
            if *nullable && code == 0 {
                hasher.write_u8(0);
                return Ok(true);
            }
            hash_view_cell(keys, code, collation, hasher)
        }
        ColumnView::Values(vals) => {
            let val = &vals[src];
            if val.is_null() {
                hasher.write_u8(0);
                return Ok(true);
            }
            hasher.write_u8(1);
            hash_value(val, collation, hasher);
            Ok(false)
        }
    }
}

#[inline]
fn canonical_f64_bits(f: f64) -> u64 {
    if f.is_nan() {
        f64::NAN.to_bits()
    } else if f == 0.0 {
        // SQL treats -0.0 and +0.0 as equal, so both must route to the same bucket.
        0.0f64.to_bits()
    } else {
        f.to_bits()
    }
}

#[inline]
fn hash_string_bytes(bytes: &[u8], collation: Collation, hasher: &mut SipHasher13) {
    if collation.is_binary() {
        hasher.write_u64(bytes.len() as u64);
        hasher.write(bytes);
    } else {
        let key = sort_key_bytes(bytes, collation);
        hasher.write_u64(key.len() as u64);
        hasher.write(&key);
    }
}

fn hash_value(val: &Value, collation: Collation, hasher: &mut SipHasher13) {
    match val {
        Value::Null => hasher.write_u8(0),
        Value::UInt64(v) => hasher.write_u64(*v),
        Value::Int64(v) => hasher.write_i64(*v),
        Value::UInt128(limbs) | Value::Int128(limbs) => {
            hasher.write(&limbs[0].to_le_bytes());
            hasher.write(&limbs[1].to_le_bytes());
        }
        Value::UInt256(v) => {
            for limb in v.0 {
                hasher.write(&limb.to_le_bytes());
            }
        }
        Value::Int256(v) => {
            for limb in v.0 {
                hasher.write(&limb.to_le_bytes());
            }
        }
        Value::Float64(f) => {
            hasher.write_u64(canonical_f64_bits(*f));
        }
        Value::String(bytes) => hash_string_bytes(bytes, collation, hasher),
        Value::AggState(bytes) => {
            hasher.write_u64(bytes.len() as u64);
            hasher.write(bytes);
        }
        Value::Bitmap(bm) => bm.hash_canonical(hasher),
        Value::Array(items) | Value::Tuple(items) => {
            hasher.write_u64(items.len() as u64);
            for item in items {
                hash_value(item, Collation::Binary, hasher);
            }
        }
        Value::Map(entries) => {
            hasher.write_u64(entries.len() as u64);
            for (k, v) in entries {
                hash_value(k, Collation::Binary, hasher);
                hash_value(v, Collation::Binary, hasher);
            }
        }
        Value::Variant(member) => {
            hasher.write_u8(member.0);
            hash_value(&member.1, Collation::Binary, hasher);
        }
        Value::Dynamic(boxed) => {
            boxed.0.hash(hasher);
            hash_value(&boxed.1, Collation::Binary, hasher);
        }
        Value::Json(obj) => {
            hasher.write_u64(obj.paths.len() as u64);
            for (path, v) in &obj.paths {
                hasher.write_u64(path.len() as u64);
                hasher.write(path.as_bytes());
                hash_value(v, Collation::Binary, hasher);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::BlockSchema;
    use coordinator_types::DataType;
    use std::sync::Arc;

    #[test]
    fn equal_numeric_keys_of_different_widths_hash_identically() {
        let s32 = Arc::new(BlockSchema::new(vec![DataType::UInt32]));
        let s64 = Arc::new(BlockSchema::new(vec![DataType::UInt64]));
        let b32 =
            Block::from_rows(s32, vec![vec![Value::UInt64(42)], vec![Value::UInt64(99)]]).unwrap();
        let b64 =
            Block::from_rows(s64, vec![vec![Value::UInt64(42)], vec![Value::UInt64(99)]]).unwrap();

        let p32 = partition_block_by_hash(&b32, &[0], &[], 7, NullKeyPolicy::HashNull).unwrap();
        let p64 = partition_block_by_hash(&b64, &[0], &[], 7, NullKeyPolicy::HashNull).unwrap();
        for b in 0..7 {
            let r32 = p32[b].as_ref().map(|blk| blk.to_rows().unwrap());
            let r64 = p64[b].as_ref().map(|blk| blk.to_rows().unwrap());
            assert_eq!(r32, r64);
        }
    }

    #[test]
    fn null_policies_route_as_specified() {
        let schema = Arc::new(BlockSchema::new(vec![
            DataType::Nullable(Arc::new(DataType::Int64)),
            DataType::UInt64,
        ]));
        let block = Block::from_rows(
            schema,
            vec![
                vec![Value::Null, Value::UInt64(1)],
                vec![Value::Int64(10), Value::UInt64(2)],
                vec![Value::Null, Value::UInt64(3)],
            ],
        )
        .unwrap();

        let dropped =
            partition_block_by_hash(&block, &[0], &[], 4, NullKeyPolicy::DropNull).unwrap();
        let dropped_total: usize = dropped.iter().flatten().map(Block::rows).sum();
        assert_eq!(dropped_total, 1);

        let local =
            partition_block_by_hash(&block, &[0], &[], 4, NullKeyPolicy::KeepLocal(2)).unwrap();
        let local_total: usize = local.iter().flatten().map(Block::rows).sum();
        assert_eq!(local_total, 3);
        let null_rows_in_bucket_2 = local[2]
            .as_ref()
            .unwrap()
            .to_rows()
            .unwrap()
            .into_iter()
            .filter(|r| r[0].is_null())
            .count();
        assert_eq!(null_rows_in_bucket_2, 2);
    }
}
