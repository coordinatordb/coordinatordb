/*!
 * Metadata-driven table and column statistics for `ColumnStore`.
 *
 * Computes `rows` and `total_bytes` in O(parts) from cached part metadata and, when
 * [`StatsRequest::columns`] is requested, populates [`ColumnStats`] cheaply without
 * full-table scans:
 * - `avg_byte_width` from part column uncompressed stream bytes divided by rows.
 * - `min_value` / `max_value` from part numeric bounds, primary-key bounds, partition
 *   column bounds, or bounded single-column `MinMax` skipping index blocks.
 * - `null_count` and `distinct_count` from primary-key `PrefixStats`, `LowCardinality`
 *   dictionaries, and a strictly bounded lightweight sample of granule 0 across at most
 *   [`MAX_SAMPLE_PARTS`] active parts.
 */

use std::collections::HashMap;
use std::sync::Arc;

use coordinator_catalog::{SkippingIndex, SkippingIndexKind};
use coordinator_columns::{CodesView, ColumnBuffer, ColumnView as BufferView, OffsetsView};
use coordinator_files::FileStore;
use coordinator_storage::{ColumnStats, StatsRequest, TableStats};
use coordinator_types::{Collation, DataType, NullOrder, Result, Value, compare_values};

use crate::cache::PartSource;
use crate::columns::{ColumnView, PartColumns};
use crate::mask::GranuleSkips;
use crate::parts::PartEntry;
use crate::scan::{ReadSchema, column_bounds};
use crate::tx::TxOverlay;

/** Maximum number of active parts touched by the lightweight granule-0 sample. */
const MAX_SAMPLE_PARTS: usize = 4;

/** Maximum live rows inspected per sampled granule. */
const MAX_SAMPLE_ROWS_PER_PART: usize = 8_192;

/** Maximum total `MinMax` skipping index blocks inspected across all parts in one stats call. */
const MAX_SKIPPING_INDEX_BLOCKS: usize = 64;

/** Mix a 64-bit value deterministically for lightweight sample NDV counting. */
#[inline(always)]
fn mix64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/** Deterministic 64-bit hash of a byte slice for lightweight sample NDV counting. */
#[inline]
fn hash_bytes(bytes: &[u8]) -> u64 {
    const SEED: u64 = 0x9e37_79b9_7f4a_7c15;
    const K1: u64 = 0xa076_1d64_78bd_642f;
    const K2: u64 = 0xe703_7ed1_a0b4_28db;
    let mut h = (bytes.len() as u64).wrapping_mul(K1) ^ SEED;
    let (chunks, rem) = bytes.as_chunks::<8>();
    for chunk in chunks {
        h = mix64(h ^ u64::from_le_bytes(*chunk).wrapping_mul(K2));
    }
    if !rem.is_empty() {
        let mut tail = [0u8; 8];
        tail[..rem.len()].copy_from_slice(rem);
        h = mix64(h ^ u64::from_le_bytes(tail).wrapping_mul(K2));
    }
    mix64(h)
}

/** Conservative fallback byte width for a column type when no stored stream bytes exist. */
pub(crate) fn fallback_type_width(ty: &DataType) -> u32 {
    match ty {
        DataType::Nullable(inner) | DataType::LowCardinality(inner) => {
            fallback_type_width(inner).saturating_add(1)
        }
        DataType::SimpleAggregateFunction(sig) => fallback_type_width(&sig.args[0]),
        DataType::Bool | DataType::Int8 | DataType::UInt8 | DataType::Enum8(_) => 1,
        DataType::Int16
        | DataType::UInt16
        | DataType::Date
        | DataType::Float16
        | DataType::BFloat16
        | DataType::Enum16(_) => 2,
        DataType::Int32
        | DataType::UInt32
        | DataType::Float32
        | DataType::Date32
        | DataType::DateTime(_)
        | DataType::IPv4
        | DataType::Time => 4,
        DataType::Int64
        | DataType::UInt64
        | DataType::Float64
        | DataType::DateTime64(..)
        | DataType::Time64(_)
        | DataType::Interval(_) => 8,
        DataType::Int128 | DataType::UInt128 | DataType::Uuid | DataType::IPv6 => 16,
        DataType::Int256 | DataType::UInt256 => 32,
        DataType::Decimal { precision, .. } => {
            if *precision <= 9 {
                4
            } else if *precision <= 18 {
                8
            } else if *precision <= 38 {
                16
            } else {
                32
            }
        }
        DataType::FixedString(n) => *n,
        DataType::String => 16,
        _ => 16,
    }
}

/** Merge `(lo, hi)` into an optional running `(min, max)` accumulator for `ty`. */
fn merge_min_max(ty: &DataType, slot: &mut Option<(Value, Value)>, lo: Value, hi: Value) {
    if lo.is_null() || hi.is_null() {
        return;
    }
    match slot {
        None => *slot = Some((lo, hi)),
        Some((cur_lo, cur_hi)) => {
            if compare_values(ty, &lo, cur_lo, NullOrder::Greatest, Collation::Binary).is_lt() {
                *cur_lo = lo;
            }
            if compare_values(ty, &hi, cur_hi, NullOrder::Greatest, Collation::Binary).is_gt() {
                *cur_hi = hi;
            }
        }
    }
}

/** Merge a single observed non-NULL `value` into `(min, max)` for `ty`. */
fn observe_value_bounds(ty: &DataType, slot: &mut Option<(Value, Value)>, value: &Value) {
    if value.is_null() || matches!(value, Value::Float64(v) if v.is_nan()) {
        return;
    }
    match slot {
        None => *slot = Some((value.clone(), value.clone())),
        Some((cur_lo, cur_hi)) => {
            if compare_values(ty, value, cur_lo, NullOrder::Greatest, Collation::Binary).is_lt() {
                *cur_lo = value.clone();
            }
            if compare_values(ty, value, cur_hi, NullOrder::Greatest, Collation::Binary).is_gt() {
                *cur_hi = value.clone();
            }
        }
    }
}

/** Hash a single dynamically typed non-NULL value deterministically. */
fn hash_value(value: &Value) -> u64 {
    match value {
        Value::Null => 0,
        Value::UInt64(v) => mix64(*v),
        Value::Int64(v) => mix64(*v as u64),
        Value::Float64(v) => {
            let bits = if *v == 0.0 {
                0.0f64.to_bits()
            } else {
                v.to_bits()
            };
            mix64(bits)
        }
        Value::String(bytes) => hash_bytes(bytes),
        Value::UInt128(limbs) => mix64(limbs[0] ^ mix64(limbs[1])),
        Value::Int128(limbs) => mix64(limbs[0] ^ mix64(limbs[1])),
        other => hash_bytes(format!("{other:?}").as_bytes()),
    }
}

/** Lightweight streaming sample accumulator for one column across sampled granules. */
#[derive(Default)]
struct ColumnSampleAcc {
    sampled_rows: u64,
    sampled_nulls: u64,
    /** Frequency table of observed 64-bit hashes (used to compute distinct count and singletons). */
    counts: HashMap<u64, u32>,
    /** Running min/max observed in sampled rows (used only when sampling covers the whole table). */
    bounds: Option<(Value, Value)>,
}

impl ColumnSampleAcc {
    fn observe_constant(&mut self, ty: &DataType, value: &Value, rows: u64, track_bounds: bool) {
        if rows == 0 {
            return;
        }
        self.sampled_rows = self.sampled_rows.saturating_add(rows);
        if value.is_null() {
            self.sampled_nulls = self.sampled_nulls.saturating_add(rows);
            return;
        }
        let h = hash_value(value);
        let inc = rows.min(u32::MAX as u64) as u32;
        *self.counts.entry(h).or_insert(0) = self
            .counts
            .get(&h)
            .copied()
            .unwrap_or(0)
            .saturating_add(inc);
        if track_bounds {
            observe_value_bounds(ty, &mut self.bounds, value);
        }
    }

    /**
     * Ingest live rows from `buffer`, iterating either all rows `0..len.min(MAX_SAMPLE_ROWS_PER_PART)`
     * (when `live_rows` is `None`) or the explicit live row indices in `live_rows`.
     */
    fn observe_buffer(
        &mut self,
        ty: &DataType,
        buffer: &ColumnBuffer,
        live_rows: Option<&[usize]>,
        track_bounds: bool,
    ) -> Result<()> {
        let len = buffer.len();
        if len == 0 {
            return Ok(());
        }
        let view = buffer.view();
        let nulls = view.nulls;
        let default_end = len.min(MAX_SAMPLE_ROWS_PER_PART);

        // Fast path for LowCardinality dictionary columns: hash each dictionary key once
        // and tally code frequencies without per-row hashing.
        if let BufferView::Dictionary {
            keys,
            codes,
            nullable,
        } = &view.values
        {
            let dict_len = dictionary_key_len(keys);
            if dict_len == 0 {
                return Ok(());
            }
            let mut code_counts = vec![0u32; dict_len];
            let mut visited = 0u64;
            let mut record_row = |row: usize| {
                visited += 1;
                let code = match codes {
                    CodesView::U8(c) => c[row] as usize,
                    CodesView::U16(c) => c[row] as usize,
                    CodesView::U32(c) => c[row] as usize,
                    CodesView::U64(c) => c[row] as usize,
                };
                let is_null = nulls.is_some_and(|n| n[row] != 0) || (*nullable && code == 0);
                if is_null {
                    self.sampled_nulls += 1;
                } else if code < dict_len {
                    code_counts[code] = code_counts[code].saturating_add(1);
                }
            };
            if let Some(rows) = live_rows {
                for &row in rows {
                    if row < len {
                        record_row(row);
                    }
                }
            } else {
                for row in 0..default_end {
                    record_row(row);
                }
            }
            self.sampled_rows += visited;
            let start = usize::from(*nullable);
            for (code, &freq) in code_counts.iter().enumerate().skip(start) {
                if freq == 0 {
                    continue;
                }
                let h = hash_dict_entry(keys, code);
                let entry = self.counts.entry(h).or_insert(0);
                *entry = entry.saturating_add(freq);
                if track_bounds && let Ok(val) = dict_entry_value(keys, code) {
                    observe_value_bounds(ty, &mut self.bounds, &val);
                }
            }
            return Ok(());
        }

        let mut visited = 0u64;
        let mut record_row = |row: usize| {
            visited += 1;
            if nulls.is_some_and(|n| n[row] != 0) {
                self.sampled_nulls += 1;
                return;
            }
            let h = match &view.values {
                BufferView::UInt8(v) => mix64(u64::from(v[row])),
                BufferView::UInt16(v) => mix64(u64::from(v[row])),
                BufferView::UInt32(v) => mix64(u64::from(v[row])),
                BufferView::UInt64(v) => mix64(v[row]),
                BufferView::Int8(v) => mix64(i64::from(v[row]) as u64),
                BufferView::Int16(v) => mix64(i64::from(v[row]) as u64),
                BufferView::Int32(v) => mix64(i64::from(v[row]) as u64),
                BufferView::Int64(v) => mix64(v[row] as u64),
                BufferView::UInt128(v) => {
                    let x = v[row];
                    mix64((x as u64) ^ mix64((x >> 64) as u64))
                }
                BufferView::Int128(v) => {
                    let x = v[row] as u128;
                    mix64((x as u64) ^ mix64((x >> 64) as u64))
                }
                BufferView::Float32(v) => {
                    let f = f64::from(v[row]);
                    mix64(if f == 0.0 {
                        0.0f64.to_bits()
                    } else {
                        f.to_bits()
                    })
                }
                BufferView::Float64(v) => {
                    let f = v[row];
                    mix64(if f == 0.0 {
                        0.0f64.to_bits()
                    } else {
                        f.to_bits()
                    })
                }
                BufferView::Strings { ends, bytes } => {
                    let lo = if row == 0 { 0 } else { ends.end(row - 1) };
                    let hi = ends.end(row);
                    hash_bytes(&bytes[lo..hi])
                }
                BufferView::Fixed { width, bytes, .. } => {
                    let w = *width;
                    hash_bytes(&bytes[row * w..(row + 1) * w])
                }
                BufferView::Values(vals) => {
                    if vals[row].is_null() {
                        self.sampled_nulls += 1;
                        return;
                    }
                    hash_value(&vals[row])
                }
                BufferView::Bitmaps { ends, bytes } => {
                    let lo = if row == 0 { 0 } else { ends.end(row - 1) };
                    let hi = ends.end(row);
                    hash_bytes(&bytes[lo..hi])
                }
                BufferView::Dictionary { .. } => unreachable!("handled above"),
            };
            let entry = self.counts.entry(h).or_insert(0);
            *entry = entry.saturating_add(1);
            if track_bounds && let Ok(val) = buffer.value(row) {
                observe_value_bounds(ty, &mut self.bounds, &val);
            }
        };
        if let Some(rows) = live_rows {
            for &row in rows {
                if row < len {
                    record_row(row);
                }
            }
        } else {
            for row in 0..default_end {
                record_row(row);
            }
        }
        self.sampled_rows += visited;
        Ok(())
    }

    /**
     * Estimate `(null_count, distinct_count)` scaled to `total_rows`.
     *
     * Uses exact counts when `full_coverage` holds, and Good-Turing / Haas-Stokes singleton
     * extrapolation otherwise so low-cardinality columns are not over-scaled while high-NDV
     * columns scale cleanly toward `non_null_total`.
     */
    fn finalize(
        &self,
        ty: &DataType,
        total_rows: u64,
        full_coverage: bool,
    ) -> (Option<u64>, Option<u64>) {
        let null_count = if !ty.holds_null() {
            Some(0)
        } else if self.sampled_rows == 0 {
            None
        } else if full_coverage {
            Some(self.sampled_nulls.min(total_rows))
        } else {
            let rate = self.sampled_nulls as f64 / self.sampled_rows as f64;
            Some(
                (rate * total_rows as f64)
                    .round()
                    .clamp(0.0, total_rows as f64) as u64,
            )
        };

        let distinct_count = if self.sampled_rows == 0 {
            None
        } else {
            let s = self.sampled_rows.saturating_sub(self.sampled_nulls);
            let non_null_total = total_rows.saturating_sub(null_count.unwrap_or(0));
            if s == 0 || non_null_total == 0 {
                Some(0)
            } else {
                let d = self.counts.len() as u64;
                if full_coverage {
                    Some(d.min(non_null_total))
                } else {
                    let f1 = self.counts.values().filter(|&&c| c == 1).count() as u64;
                    let unseen = (non_null_total.saturating_sub(s) as f64) * (f1 as f64 / s as f64);
                    let est = (d as f64 + unseen)
                        .round()
                        .clamp(d as f64, non_null_total as f64)
                        as u64;
                    Some(est)
                }
            }
        };

        (null_count, distinct_count)
    }
}

fn dictionary_key_len(view: &BufferView<'_>) -> usize {
    match view {
        BufferView::UInt8(v) => v.len(),
        BufferView::UInt16(v) => v.len(),
        BufferView::UInt32(v) => v.len(),
        BufferView::UInt64(v) => v.len(),
        BufferView::Int8(v) => v.len(),
        BufferView::Int16(v) => v.len(),
        BufferView::Int32(v) => v.len(),
        BufferView::Int64(v) => v.len(),
        BufferView::UInt128(v) => v.len(),
        BufferView::Int128(v) => v.len(),
        BufferView::Float32(v) => v.len(),
        BufferView::Float64(v) => v.len(),
        BufferView::Fixed { width, bytes, .. } => bytes.len().checked_div(*width).unwrap_or(0),
        BufferView::Strings { ends, .. } | BufferView::Bitmaps { ends, .. } => match ends {
            OffsetsView::U32(v) => v.len(),
            OffsetsView::U64(v) => v.len(),
        },
        BufferView::Values(v) => v.len(),
        BufferView::Dictionary { .. } => 0,
    }
}

fn hash_dict_entry(keys: &BufferView<'_>, code: usize) -> u64 {
    match keys {
        BufferView::UInt8(v) => mix64(u64::from(v[code])),
        BufferView::UInt16(v) => mix64(u64::from(v[code])),
        BufferView::UInt32(v) => mix64(u64::from(v[code])),
        BufferView::UInt64(v) => mix64(v[code]),
        BufferView::Int8(v) => mix64(i64::from(v[code]) as u64),
        BufferView::Int16(v) => mix64(i64::from(v[code]) as u64),
        BufferView::Int32(v) => mix64(i64::from(v[code]) as u64),
        BufferView::Int64(v) => mix64(v[code] as u64),
        BufferView::UInt128(v) => {
            let x = v[code];
            mix64((x as u64) ^ mix64((x >> 64) as u64))
        }
        BufferView::Int128(v) => {
            let x = v[code] as u128;
            mix64((x as u64) ^ mix64((x >> 64) as u64))
        }
        BufferView::Float32(v) => {
            let f = f64::from(v[code]);
            mix64(if f == 0.0 {
                0.0f64.to_bits()
            } else {
                f.to_bits()
            })
        }
        BufferView::Float64(v) => {
            let f = v[code];
            mix64(if f == 0.0 {
                0.0f64.to_bits()
            } else {
                f.to_bits()
            })
        }
        BufferView::Strings { ends, bytes } => {
            let lo = if code == 0 { 0 } else { ends.end(code - 1) };
            let hi = ends.end(code);
            hash_bytes(&bytes[lo..hi])
        }
        BufferView::Fixed { width, bytes, .. } => {
            let w = *width;
            hash_bytes(&bytes[code * w..(code + 1) * w])
        }
        BufferView::Values(vals) => hash_value(&vals[code]),
        BufferView::Bitmaps { ends, bytes } => {
            let lo = if code == 0 { 0 } else { ends.end(code - 1) };
            let hi = ends.end(code);
            hash_bytes(&bytes[lo..hi])
        }
        BufferView::Dictionary { .. } => mix64(code as u64),
    }
}

fn dict_entry_value(keys: &BufferView<'_>, code: usize) -> Result<Value> {
    Ok(match keys {
        BufferView::UInt8(v) => Value::UInt64(u64::from(v[code])),
        BufferView::UInt16(v) => Value::UInt64(u64::from(v[code])),
        BufferView::UInt32(v) => Value::UInt64(u64::from(v[code])),
        BufferView::UInt64(v) => Value::UInt64(v[code]),
        BufferView::Int8(v) => Value::Int64(i64::from(v[code])),
        BufferView::Int16(v) => Value::Int64(i64::from(v[code])),
        BufferView::Int32(v) => Value::Int64(i64::from(v[code])),
        BufferView::Int64(v) => Value::Int64(v[code]),
        BufferView::UInt128(v) => Value::from_u128(v[code]),
        BufferView::Int128(v) => Value::from_i128(v[code]),
        BufferView::Float32(v) => Value::Float64(f64::from(v[code])),
        BufferView::Float64(v) => Value::Float64(v[code]),
        BufferView::Strings { ends, bytes } => {
            let lo = if code == 0 { 0 } else { ends.end(code - 1) };
            let hi = ends.end(code);
            Value::string(&bytes[lo..hi])
        }
        BufferView::Fixed { ty, width, bytes } => {
            let w = *width;
            let mut slice = &bytes[code * w..(code + 1) * w];
            coordinator_fileformat::value_codec::read_value(ty, &mut slice)?
        }
        BufferView::Values(vals) => vals[code].clone(),
        _ => Value::Null,
    })
}

/** Pick up to `MAX_SAMPLE_PARTS` evenly spaced indices into `0..len`. */
fn select_sample_part_indices(len: usize) -> Vec<usize> {
    if len <= MAX_SAMPLE_PARTS {
        return (0..len).collect();
    }
    let mut indices = Vec::with_capacity(MAX_SAMPLE_PARTS);
    for i in 0..MAX_SAMPLE_PARTS {
        let idx = (i * (len - 1)) / (MAX_SAMPLE_PARTS - 1);
        if indices.last() != Some(&idx) {
            indices.push(idx);
        }
    }
    indices
}

/**
 * Compute [`TableStats`] for one pinned `ColumnStore` snapshot.
 *
 * # Errors
 *
 * Storage I/O or format errors when reading cached part metadata or sampled granules.
 */
pub(crate) fn table_statistics(
    files: &dyn FileStore,
    table_id: u128,
    overlay: Option<Arc<TxOverlay>>,
    schema: &ReadSchema,
    parts: &[Arc<PartEntry>],
    request: &StatsRequest,
) -> Result<TableStats> {
    let live_rows: u64 = parts
        .iter()
        .map(|part| part.rows.saturating_sub(part.deleted))
        .sum();
    let total_bytes: u64 = parts.iter().map(|part| part.bytes).sum();

    if !request.columns {
        return Ok(TableStats {
            rows: request.rows.then_some(live_rows),
            total_bytes: request.rows.then_some(total_bytes),
            columns: Vec::new(),
        });
    }

    let def = &schema.shape.def;
    let key = &schema.shape.key;
    let col_count = def.columns.len();
    let active_parts: Vec<&Arc<PartEntry>> = parts.iter().filter(|part| !part.is_empty()).collect();

    if active_parts.is_empty() || live_rows == 0 {
        let columns = (0..col_count)
            .map(|column| ColumnStats {
                column,
                null_count: Some(0),
                distinct_count: Some(0),
                min_value: None,
                max_value: None,
                avg_byte_width: Some(0),
            })
            .collect();
        return Ok(TableStats {
            rows: request.rows.then_some(live_rows),
            total_bytes: Some(total_bytes),
            columns,
        });
    }

    let has_overlay = overlay.is_some();
    let source = PartSource::with_overlay(files, table_id, overlay);

    // Map column positions to partition-key minmax slots and single-column MinMax skipping indexes.
    let mut partition_slots: Vec<Option<usize>> = vec![None; col_count];
    if let Some(pk) = &def.storage.partition_key {
        for (slot, &col_pos) in pk.columns.iter().enumerate() {
            if col_pos < col_count {
                partition_slots[col_pos] = Some(slot);
            }
        }
    }
    let mut minmax_indexes: Vec<Option<&SkippingIndex>> = vec![None; col_count];
    for index in def.skipping_indexes() {
        if index.kind == SkippingIndexKind::MinMax
            && let [col_pos] = index.dependencies.as_slice()
            && *col_pos < col_count
            && matches!(
                &index.expr,
                coordinator_sql::Expr::Column {
                    schema: None,
                    table: None,
                    name,
                } if name == &def.columns[*col_pos].name
            )
            && index.data_type == def.columns[*col_pos].data_type
        {
            minmax_indexes[*col_pos] = Some(index);
        }
    }

    let mut uncompressed_bytes = vec![0u64; col_count];
    let mut byte_rows = vec![0u64; col_count];
    let mut meta_bounds: Vec<Option<(Value, Value)>> = vec![None; col_count];
    let mut bounds_complete = vec![schema.pending.is_empty(); col_count];

    let pk0 = (key.primary_len > 0).then(|| key.columns[0]);
    let mut pk0_distinct_sum = 0u64;
    let mut pk0_distinct_complete = pk0.is_some() && schema.pending.is_empty() && !has_overlay;

    let mut remaining_skip_blocks = MAX_SKIPPING_INDEX_BLOCKS;

    // Pass 1: O(parts) metadata aggregation via cached PartMeta (no column data files opened).
    for part in &active_parts {
        let meta = source.meta(part.name)?;
        let part_clean =
            schema.pending.is_empty() && meta.patch_bytes == 0 && !source.has_tx_patch(part.name);

        if pk0_distinct_complete {
            if part.deleted == 0
                && let Some(stats) = part.key_stats.first()
            {
                pk0_distinct_sum = pk0_distinct_sum.saturating_add(stats.distinct);
            } else {
                pk0_distinct_complete = false;
            }
        }

        let mut opened_reader = None;

        for pos in 0..col_count {
            let col_def = &def.columns[pos];
            if let Some(stored_idx) = meta.find_column(&col_def.name, pos) {
                let stored = &meta.columns[stored_idx];
                if !stored.expired {
                    let col_uncompressed: u64 =
                        stored.streams.iter().map(|s| s.uncompressed_bytes).sum();
                    uncompressed_bytes[pos] =
                        uncompressed_bytes[pos].saturating_add(col_uncompressed);
                    byte_rows[pos] = byte_rows[pos].saturating_add(part.rows);
                }
            }

            if !bounds_complete[pos] {
                continue;
            }
            if !part_clean {
                bounds_complete[pos] = false;
                meta_bounds[pos] = None;
                continue;
            }
            // 1. Part-level numeric column bounds in PartMeta.
            if let Some([lo, hi]) = column_bounds(pos, schema, &meta) {
                merge_min_max(&col_def.data_type, &mut meta_bounds[pos], lo, hi);
                continue;
            }
            // 2. Leading primary-key column bounds in PartEntry.
            if pk0 == Some(pos)
                && !part.min_key.is_empty()
                && !part.max_key.is_empty()
                && !part.min_key[0].is_null()
                && !part.max_key[0].is_null()
                && meta.find_column(&col_def.name, pos).is_some_and(|i| {
                    !meta.columns[i].expired && meta.columns[i].ty == col_def.data_type
                })
            {
                merge_min_max(
                    &col_def.data_type,
                    &mut meta_bounds[pos],
                    part.min_key[0].clone(),
                    part.max_key[0].clone(),
                );
                continue;
            }
            // 3. Partition-column bounds in PartPartitionMeta.
            if let Some(slot) = partition_slots[pos]
                && part.partition.col_minmax_types.get(slot) == Some(&col_def.data_type)
                && let Some((Some(lo), Some(hi))) = part.partition.col_minmax.get(slot)
                && meta.find_column(&col_def.name, pos).is_some_and(|i| {
                    !meta.columns[i].expired && meta.columns[i].ty == col_def.data_type
                })
            {
                merge_min_max(
                    &col_def.data_type,
                    &mut meta_bounds[pos],
                    lo.clone(),
                    hi.clone(),
                );
                continue;
            }
            // 4. Bounded single-column MinMax skipping index fallback.
            if let Some(index) = minmax_indexes[pos]
                && remaining_skip_blocks > 0
            {
                if opened_reader.is_none() {
                    opened_reader = Some(source.open(part.name, def, key)?);
                }
                if let Some(reader) = opened_reader.as_ref()
                    && let Some((lo, hi, read_blocks)) = crate::part::skipping::minmax_bounds(
                        reader,
                        index,
                        def.storage.metadata_revision,
                        remaining_skip_blocks,
                    )?
                {
                    remaining_skip_blocks = remaining_skip_blocks.saturating_sub(read_blocks);
                    merge_min_max(&col_def.data_type, &mut meta_bounds[pos], lo, hi);
                    continue;
                }
            }
            bounds_complete[pos] = false;
            meta_bounds[pos] = None;
        }
    }

    // Pass 2: Strictly bounded lightweight sample of granule 0 across up to MAX_SAMPLE_PARTS parts.
    let sample_indices = select_sample_part_indices(active_parts.len());
    let full_coverage = sample_indices.len() == active_parts.len()
        && active_parts
            .iter()
            .all(|part| part.marks <= 1 && part.rows as usize <= MAX_SAMPLE_ROWS_PER_PART);

    let sample_cols: Vec<usize> = schema
        .shape
        .stored
        .iter()
        .copied()
        .filter(|&pos| {
            let need_ndv = !(pk0 == Some(pos) && pk0_distinct_complete);
            let need_nulls = def.columns[pos].data_type.holds_null();
            let need_bounds = full_coverage && meta_bounds[pos].is_none();
            need_ndv || need_nulls || need_bounds
        })
        .collect();

    let mut samples: Vec<ColumnSampleAcc> =
        (0..col_count).map(|_| ColumnSampleAcc::default()).collect();
    let mut computed_skipped = vec![false; col_count];

    if !sample_cols.is_empty() {
        let view = ColumnView {
            def,
            fills: &schema.shape.fills,
            pending: &schema.pending,
            upto: u64::MAX,
        };
        let mut skips = GranuleSkips::default();
        for part_idx in sample_indices {
            let part = active_parts[part_idx];
            if part.marks == 0 {
                continue;
            }
            let reader = source.open(part.name, def, key)?;
            let mask = source.mask(part)?;
            let granule_rows = reader.granule_rows(0);
            if granule_rows == 0 {
                continue;
            }
            let first = reader.meta().layout().first(0);
            skips.load(mask.as_deref(), first, granule_rows);
            let live_indices: Option<Vec<usize>> = if skips.is_empty() {
                None
            } else {
                let mut rows = Vec::with_capacity(
                    (skips.left(0, granule_rows) as usize).min(MAX_SAMPLE_ROWS_PER_PART),
                );
                let mut r = skips.next_kept(0);
                while r < granule_rows && rows.len() < MAX_SAMPLE_ROWS_PER_PART {
                    rows.push(r);
                    r = skips.next_kept(r + 1);
                }
                Some(rows)
            };
            let live_in_granule = match &live_indices {
                Some(rows) => rows.len() as u64,
                None => granule_rows.min(MAX_SAMPLE_ROWS_PER_PART) as u64,
            };
            if live_in_granule == 0 {
                continue;
            }
            let mut opened = PartColumns::open(files, &reader, &view, part.name, &sample_cols)?;
            for col in &mut opened.stored {
                let ty = &def.columns[col.position].data_type;
                let mut buf = ColumnBuffer::new(ty);
                buf.reserve(granule_rows);
                if let Some(cast) = &col.cast {
                    let mut decoded = Vec::with_capacity(granule_rows);
                    col.reader.read_granule(0, &mut decoded)?;
                    for value in decoded {
                        buf.push(cast.cast(value)?)?;
                    }
                } else {
                    col.reader.read_granule_into(0, &mut buf)?;
                }
                let track_bounds = full_coverage && meta_bounds[col.position].is_none();
                samples[col.position].observe_buffer(
                    ty,
                    &buf,
                    live_indices.as_deref(),
                    track_bounds,
                )?;
            }
            for (pos, value) in &opened.constants {
                let ty = &def.columns[*pos].data_type;
                let track_bounds = full_coverage && meta_bounds[*pos].is_none();
                samples[*pos].observe_constant(ty, value, live_in_granule, track_bounds);
            }
            for &(pos, _) in &opened.computed {
                computed_skipped[pos] = true;
            }
        }
    }

    let mut columns = Vec::with_capacity(col_count);
    for pos in 0..col_count {
        let ty = &def.columns[pos].data_type;
        let avg_byte_width = if byte_rows[pos] > 0 && uncompressed_bytes[pos] > 0 {
            Some((uncompressed_bytes[pos] / byte_rows[pos]).clamp(1, u32::MAX as u64) as u32)
        } else {
            Some(fallback_type_width(ty))
        };

        let col_full_coverage = full_coverage && !computed_skipped[pos];
        let (sample_nulls, sample_distinct) =
            samples[pos].finalize(ty, live_rows, col_full_coverage);
        let null_count = if !ty.holds_null() {
            Some(0)
        } else {
            sample_nulls
        };
        let distinct_count = if pk0 == Some(pos) && pk0_distinct_complete {
            Some(pk0_distinct_sum.min(live_rows))
        } else {
            sample_distinct
        };

        let bounds = meta_bounds[pos].take().or_else(|| {
            col_full_coverage
                .then(|| samples[pos].bounds.take())
                .flatten()
        });
        let (min_value, max_value) = match bounds {
            Some((lo, hi)) => (Some(lo), Some(hi)),
            None => (None, None),
        };

        columns.push(ColumnStats {
            column: pos,
            null_count,
            distinct_count,
            min_value,
            max_value,
            avg_byte_width,
        });
    }

    Ok(TableStats {
        rows: request.rows.then_some(live_rows),
        total_bytes: Some(total_bytes),
        columns,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    use coordinator_catalog::{ColumnDef, ConstraintDefs, SortingKey, StorageBinding, TableDef};
    use coordinator_columns::BlockSchema;
    use coordinator_files::{FileStore, MemFiles};
    use coordinator_memory::MemoryTracker;
    use coordinator_sql::{Literal, NumberLiteral, NumberValue, Setting, StorageClause};
    use coordinator_storage::{
        DEFAULT_RUNTIME_FILTER_MAX_BYTES, EngineState, ReadCtx, RowLocator, RuntimeFilter,
        RuntimeFilterBinding, RuntimeFilterBuilder, ScanRequest, StatsRequest, StorageEngine,
        WriteCtx,
    };
    use coordinator_types::{DataType, Value};

    use crate::{ColumnStoreEngine, Observer};

    #[derive(Default)]
    struct ScanObserver {
        granules: AtomicU64,
        granule_cols: Mutex<Vec<Vec<usize>>>,
    }

    impl Observer for ScanObserver {
        fn granules_selected(&self, _table: &str, granules: u64) {
            self.granules.fetch_add(granules, Ordering::Relaxed);
        }

        fn granule_columns_read(&self, _table: &str, positions: &[usize]) {
            self.granule_cols.lock().unwrap().push(positions.to_vec());
        }
    }

    fn make_table_def(index_step: u64) -> TableDef {
        let mut storage = StorageBinding {
            engine: crate::ENGINE_NAME.to_owned(),
            table_id: 42,
            sorting_key: Some(SortingKey {
                columns: vec![0],
                primary_len: 1,
            }),
            clause: Some(StorageClause {
                settings: vec![Setting {
                    name: "index_step".to_owned(),
                    value: Literal::Number(NumberLiteral {
                        text: index_step.to_string(),
                        value: NumberValue::UInt64(index_step),
                    }),
                }],
                ..StorageClause::default()
            }),
            ..StorageBinding::default()
        };
        storage.metadata_revision = 1;
        TableDef {
            name: "events".to_owned(),
            columns: vec![
                ColumnDef::new("id", DataType::UInt64),
                ColumnDef::new("cat", DataType::LowCardinality(Arc::new(DataType::String))),
                ColumnDef::new("opt", DataType::Nullable(Arc::new(DataType::Int64))),
                ColumnDef::new("payload", DataType::String),
            ],
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage,
        }
    }

    fn insert_rows(
        engine: &ColumnStoreEngine,
        files: &Arc<dyn FileStore>,
        def: &TableDef,
        rows: Vec<Vec<Value>>,
    ) {
        let state = EngineState::new(Arc::clone(files));
        let table = engine.open_table(&state, def, &[]).unwrap();
        let rctx = ReadCtx::new(files);
        for row in rows {
            table.append(rctx, row).unwrap();
        }
        let mut wctx = WriteCtx::new(files);
        table.prepare_statement(&mut wctx).unwrap();
        table.finish_statement(&mut wctx).unwrap();
    }

    #[test]
    fn statistics_populates_table_and_column_stats() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = ColumnStoreEngine::new();
        let def = make_table_def(16);

        let mut part1 = Vec::new();
        for i in 0..32u64 {
            let cat = if i % 2 == 0 { "alpha" } else { "beta" };
            let opt = if i % 4 == 0 {
                Value::Null
            } else {
                Value::Int64((i as i64) * 10)
            };
            part1.push(vec![
                Value::UInt64(i),
                Value::string(cat.as_bytes()),
                opt,
                Value::string(format!("payload-{i:04}").as_bytes()),
            ]);
        }
        insert_rows(&engine, &files, &def, part1);

        let state = EngineState::new(Arc::clone(&files));
        let table = engine.open_table(&state, &def, &[]).unwrap();
        let rctx = ReadCtx::new(&files);

        let rows_only = table.statistics(rctx, &StatsRequest::rows_only()).unwrap();
        assert_eq!(rows_only.rows, Some(32));
        assert!(rows_only.total_bytes.unwrap_or(0) > 0);
        assert!(rows_only.columns.is_empty());

        let full = table
            .statistics(rctx, &StatsRequest::with_columns())
            .unwrap();
        assert_eq!(full.rows, Some(32));
        assert_eq!(full.columns.len(), 4);

        // id: non-nullable UInt64 primary key [0, 31], NDV 32.
        assert_eq!(full.columns[0].null_count, Some(0));
        assert_eq!(full.columns[0].min_value, Some(Value::UInt64(0)));
        assert_eq!(full.columns[0].max_value, Some(Value::UInt64(31)));
        assert!(full.columns[0].distinct_count.unwrap() >= 16);
        assert!(full.columns[0].avg_byte_width.unwrap_or(0) >= 1);

        // cat: LowCardinality(String) with 2 distinct values ("alpha", "beta").
        assert_eq!(full.columns[1].null_count, Some(0));
        assert_eq!(full.columns[1].distinct_count, Some(2));

        // opt: Nullable(Int64) with 25% NULLs (8 out of 32).
        let null_est = full.columns[2].null_count.unwrap();
        assert!(
            (6..=10).contains(&null_est),
            "unexpected null estimate {null_est}"
        );
        assert!(full.columns[2].distinct_count.unwrap() >= 10);
    }

    #[test]
    fn runtime_filter_prunes_pk_granules_and_skips_payload_columns() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let observer = Arc::new(ScanObserver::default());
        let engine = ColumnStoreEngine::with_observer(Arc::clone(&observer) as Arc<dyn Observer>);
        let def = make_table_def(10);

        // 100 rows => 10 granules of 10 rows each.
        let mut rows = Vec::new();
        for i in 0..100u64 {
            let cat = if i == 55 { "needle" } else { "haystack" };
            rows.push(vec![
                Value::UInt64(i),
                Value::string(cat.as_bytes()),
                Value::Int64(i as i64),
                Value::string(format!("large-payload-{i:06}").as_bytes()),
            ]);
        }
        insert_rows(&engine, &files, &def, rows);

        let memory = MemoryTracker::unlimited();

        // 1. Primary-key runtime filter on `id` in {55} -> must prune granules via PK MinMaxEnvelope!
        let pk_rf = Arc::new(RuntimeFilter::new(1, DataType::UInt64));
        let mut builder =
            RuntimeFilterBuilder::new(DataType::UInt64, DEFAULT_RUNTIME_FILTER_MAX_BYTES, &memory);
        builder.insert_u64(55);
        assert!(builder.finish_into(&pk_rf));

        let state = EngineState::new(Arc::clone(&files));
        let table = engine.open_table(&state, &def, &[]).unwrap();
        let rctx = ReadCtx::new(&files);
        let binding = [RuntimeFilterBinding {
            column: 0,
            filter: Arc::clone(&pk_rf),
        }];
        let req = ScanRequest {
            runtime_filters: &binding,
            ..ScanRequest::default()
        };

        let schema = Arc::new(BlockSchema::new(
            def.columns
                .iter()
                .map(|c| c.data_type.clone())
                .collect::<Vec<_>>(),
        ));
        let mut cur = table.scan(rctx, &req).unwrap();
        let mut matched_ids = Vec::new();
        while let Some(block) = cur.next_block(&schema).unwrap() {
            for r in 0..block.rows() {
                matched_ids.push(block.column(0).unwrap().value(r).unwrap());
            }
        }
        assert_eq!(matched_ids, vec![Value::UInt64(55)]);
        // Out of 10 granules, PK envelope [55, 55] must select at most 2 granules.
        assert!(
            observer.granules.load(Ordering::Relaxed) <= 2,
            "expected PK granule pruning, selected {}",
            observer.granules.load(Ordering::Relaxed)
        );

        // Verify count() respects runtime filter.
        assert_eq!(table.scan(rctx, &req).unwrap().count().unwrap(), 1);

        // 2. Non-PK LowCardinality runtime filter on `cat` == "needle":
        //    only 1 out of 10 granules has "needle", so payload column (3) must be read ONLY once!
        observer.granules.store(0, Ordering::Relaxed);
        observer.granule_cols.lock().unwrap().clear();

        let cat_rf = Arc::new(RuntimeFilter::new(2, DataType::String));
        let mut builder =
            RuntimeFilterBuilder::new(DataType::String, DEFAULT_RUNTIME_FILTER_MAX_BYTES, &memory);
        builder.insert_bytes(b"needle");
        assert!(builder.finish_into(&cat_rf));

        let binding = [RuntimeFilterBinding {
            column: 1,
            filter: Arc::clone(&cat_rf),
        }];
        let req = ScanRequest {
            runtime_filters: &binding,
            ..ScanRequest::default()
        };
        let mut cur = table.scan(rctx, &req).unwrap();
        let mut out = Vec::new();
        while let Some(row) = cur.next_row().unwrap() {
            out.push(row);
        }
        assert_eq!(out.len(), 1);
        assert_eq!(out[0][0], Value::UInt64(55));

        let payload_reads = observer
            .granule_cols
            .lock()
            .unwrap()
            .iter()
            .filter(|cols| cols.contains(&3))
            .count();
        assert_eq!(
            payload_reads, 1,
            "payload column must only be read for the 1 surviving granule, not all 10"
        );

        // 3. Parallel morsel scan with runtime filter produces identical results.
        let morsels = table.parallel_scan(rctx, &req, 25).unwrap().unwrap();
        let mut par_ids = Vec::new();
        for m in 0..morsels.len() {
            let mut cur = morsels.open(m).unwrap();
            while let Some(block) = cur.next_block(&schema).unwrap() {
                for r in 0..block.rows() {
                    par_ids.push(block.column(0).unwrap().value(r).unwrap());
                }
            }
        }
        assert_eq!(par_ids, vec![Value::UInt64(55)]);

        // 4. Empty runtime filter skips all rows (0 rows, 0 count).
        let empty_rf = Arc::new(RuntimeFilter::new(3, DataType::UInt64));
        let empty_builder =
            RuntimeFilterBuilder::new(DataType::UInt64, DEFAULT_RUNTIME_FILTER_MAX_BYTES, &memory);
        assert!(empty_builder.finish_into(&empty_rf));
        let empty_binding = [RuntimeFilterBinding {
            column: 0,
            filter: empty_rf,
        }];
        let empty_req = ScanRequest {
            runtime_filters: &empty_binding,
            ..ScanRequest::default()
        };
        assert_eq!(table.scan(rctx, &empty_req).unwrap().count().unwrap(), 0);
        assert!(table.parallel_scan(rctx, &empty_req, 25).unwrap().is_none());

        // 5. Row locator + delete mask + runtime filter work cleanly together.
        let loc_req = ScanRequest {
            include_row_locator: true,
            runtime_filters: &binding,
            ..ScanRequest::default()
        };
        let mut loc_cur = table.scan(rctx, &loc_req).unwrap();
        let row = loc_cur.next_row().unwrap().unwrap();
        assert_eq!(row[0], Value::UInt64(55));
        let loc = RowLocator::from_u128(row[4].as_u128().unwrap());
        assert_eq!(loc.row, 55);
        assert!(loc_cur.next_row().unwrap().is_none());
    }

    #[test]
    fn low_cardinality_fixed_types_report_typed_min_max_bounds() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = ColumnStoreEngine::new();
        let mut storage = StorageBinding {
            engine: crate::ENGINE_NAME.to_owned(),
            table_id: 99,
            sorting_key: Some(SortingKey {
                columns: vec![0],
                primary_len: 1,
            }),
            ..StorageBinding::default()
        };
        storage.metadata_revision = 1;
        let def = TableDef {
            name: "lc_fixed".to_owned(),
            columns: vec![
                ColumnDef::new("id", DataType::UInt64),
                ColumnDef::new("u", DataType::LowCardinality(Arc::new(DataType::Uuid))),
                ColumnDef::new("f", DataType::LowCardinality(Arc::new(DataType::Float16))),
            ],
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage,
        };

        let u1 = Value::from_u128(1);
        let u2 = Value::from_u128(2);
        insert_rows(
            &engine,
            &files,
            &def,
            vec![
                vec![Value::UInt64(1), u2.clone(), Value::Float64(3.5)],
                vec![Value::UInt64(2), u1.clone(), Value::Float64(1.5)],
            ],
        );

        let state = EngineState::new(Arc::clone(&files));
        let table = engine.open_table(&state, &def, &[]).unwrap();
        let full = table
            .statistics(ReadCtx::new(&files), &StatsRequest::with_columns())
            .unwrap();
        assert_eq!(full.columns[1].min_value, Some(u1));
        assert_eq!(full.columns[1].max_value, Some(u2));
        assert_eq!(full.columns[2].min_value, Some(Value::Float64(1.5)));
        assert_eq!(full.columns[2].max_value, Some(Value::Float64(3.5)));
    }
}
