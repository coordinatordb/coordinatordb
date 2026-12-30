/*!
 * Lightweight RAM-block table and column statistics for `MemoryStore`.
 *
 * Returns exact `rows` and `total_bytes` from [`Version`] metadata in O(1). When
 * [`StatsRequest::columns`] is set, computes per-column `avg_byte_width` across blocks
 * in O(blocks) and estimates `null_count`, `distinct_count`, `min_value`, and `max_value`
 * from `LowCardinality` dictionaries and a strictly bounded sample of up to
 * [`MAX_SAMPLE_BLOCKS`] live blocks.
 */

use std::collections::HashMap;

use coordinator_catalog::TableDef;
use coordinator_columns::{CodesView, ColumnBuffer, ColumnView as BufferView, OffsetsView};
use coordinator_fileformat::value_codec::read_value;
use coordinator_storage::{ColumnStats, StatsRequest, TableStats};
use coordinator_types::{Collation, DataType, NullOrder, Result, Value, compare_values};
use roaring::RoaringTreemap;

use crate::block::BlockRef;
use crate::columns::{BlockLayout, ColumnSource, ReadColumn};
use crate::version::Version;

/** Maximum number of live blocks inspected per `statistics()` call. */
const MAX_SAMPLE_BLOCKS: usize = 4;

/** Maximum live rows inspected per sampled block. */
const MAX_SAMPLE_ROWS_PER_BLOCK: usize = 4_096;

#[inline(always)]
fn mix64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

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
        Value::UInt128(limbs) | Value::Int128(limbs) => mix64(limbs[0] ^ mix64(limbs[1])),
        Value::UInt256(v) => mix64(v.0[0] ^ mix64(v.0[1] ^ mix64(v.0[2] ^ mix64(v.0[3])))),
        Value::Int256(v) => mix64(v.0[0] ^ mix64(v.0[1] ^ mix64(v.0[2] ^ mix64(v.0[3])))),
        other => hash_bytes(format!("{other:?}").as_bytes()),
    }
}

fn hash_fixed(ty: &DataType, slice: &[u8]) -> u64 {
    if matches!(ty, DataType::FixedString(_)) {
        return hash_bytes(slice);
    }
    let mut input = slice;
    match read_value(ty, &mut input) {
        Ok(value) => hash_value(&value),
        Err(_) => hash_bytes(slice),
    }
}

fn fallback_type_width(ty: &DataType) -> u32 {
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
        _ => 16,
    }
}

fn observe_bounds(ty: &DataType, slot: &mut Option<(Value, Value)>, value: &Value) {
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

#[derive(Default)]
struct ColumnSampleAcc {
    sampled_rows: u64,
    sampled_nulls: u64,
    counts: HashMap<u64, u32>,
    bounds: Option<(Value, Value)>,
}

impl ColumnSampleAcc {
    fn observe_constant(&mut self, ty: &DataType, value: &Value, rows: u64) {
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
        let entry = self.counts.entry(h).or_insert(0);
        *entry = entry.saturating_add(inc);
        observe_bounds(ty, &mut self.bounds, value);
    }

    fn observe_buffer(
        &mut self,
        ty: &DataType,
        buffer: &ColumnBuffer,
        removed: Option<&RoaringTreemap>,
    ) -> Result<()> {
        let len = buffer.len();
        if len == 0 {
            return Ok(());
        }
        let view = buffer.view();
        let nulls = view.nulls;

        // LowCardinality fast path: inspect dictionary keys directly and count code frequencies.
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
            let mut visited = 0usize;
            for row in 0..len {
                if removed.is_some_and(|m| m.contains(row as u64)) {
                    continue;
                }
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
                if visited >= MAX_SAMPLE_ROWS_PER_BLOCK {
                    break;
                }
            }
            self.sampled_rows += visited as u64;
            let start = usize::from(*nullable);
            for (code, &freq) in code_counts.iter().enumerate().skip(start) {
                if freq == 0 {
                    continue;
                }
                let h = hash_dict_entry(keys, code);
                let entry = self.counts.entry(h).or_insert(0);
                *entry = entry.saturating_add(freq);
                if let Ok(val) = dict_entry_value(keys, code) {
                    observe_bounds(ty, &mut self.bounds, &val);
                }
            }
            return Ok(());
        }

        let mut visited = 0usize;
        for row in 0..len {
            if removed.is_some_and(|m| m.contains(row as u64)) {
                continue;
            }
            visited += 1;
            if nulls.is_some_and(|n| n[row] != 0) {
                self.sampled_nulls += 1;
                if visited >= MAX_SAMPLE_ROWS_PER_BLOCK {
                    break;
                }
                continue;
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
                BufferView::Fixed { ty, width, bytes } => {
                    let w = *width;
                    hash_fixed(ty, &bytes[row * w..(row + 1) * w])
                }
                BufferView::Values(vals) => {
                    if vals[row].is_null() {
                        self.sampled_nulls += 1;
                        if visited >= MAX_SAMPLE_ROWS_PER_BLOCK {
                            break;
                        }
                        continue;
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
            if let Ok(val) = buffer.value(row) {
                observe_bounds(ty, &mut self.bounds, &val);
            }
            if visited >= MAX_SAMPLE_ROWS_PER_BLOCK {
                break;
            }
        }
        self.sampled_rows += visited as u64;
        Ok(())
    }

    fn observe_casted(
        &mut self,
        ty: &DataType,
        source: &ColumnSource,
        columns: &[std::sync::Arc<ColumnBuffer>],
        rows: u64,
        removed: Option<&RoaringTreemap>,
    ) -> Result<()> {
        let mut visited = 0usize;
        for row in 0..rows as usize {
            if removed.is_some_and(|m| m.contains(row as u64)) {
                continue;
            }
            visited += 1;
            let val = source.value(columns, row)?;
            if val.is_null() {
                self.sampled_nulls += 1;
            } else {
                let h = hash_value(&val);
                let entry = self.counts.entry(h).or_insert(0);
                *entry = entry.saturating_add(1);
                observe_bounds(ty, &mut self.bounds, &val);
            }
            if visited >= MAX_SAMPLE_ROWS_PER_BLOCK {
                break;
            }
        }
        self.sampled_rows += visited as u64;
        Ok(())
    }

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
        BufferView::Fixed { ty, width, bytes } => {
            let w = *width;
            hash_fixed(ty, &bytes[code * w..(code + 1) * w])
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
            read_value(ty, &mut slice)?
        }
        BufferView::Values(vals) => vals[code].clone(),
        _ => Value::Null,
    })
}

fn select_sample_indices(len: usize) -> Vec<usize> {
    if len <= MAX_SAMPLE_BLOCKS {
        return (0..len).collect();
    }
    let mut indices = Vec::with_capacity(MAX_SAMPLE_BLOCKS);
    for i in 0..MAX_SAMPLE_BLOCKS {
        let idx = (i * (len - 1)) / (MAX_SAMPLE_BLOCKS - 1);
        if indices.last() != Some(&idx) {
            indices.push(idx);
        }
    }
    indices
}

/**
 * Compute [`TableStats`] for one pinned `MemoryStore` table [`Version`].
 *
 * # Errors
 *
 * Conversion errors only if a historical block requires an unsupported type cast.
 */
pub(crate) fn table_statistics(
    def: &TableDef,
    version: &Version,
    all_read: &[ReadColumn],
    req: &StatsRequest,
) -> Result<TableStats> {
    if !req.columns {
        return Ok(TableStats {
            rows: req.rows.then_some(version.rows),
            total_bytes: req.rows.then_some(version.bytes),
            columns: Vec::new(),
        });
    }

    let col_count = def.columns.len();
    if version.rows == 0 {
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
            rows: req.rows.then_some(0),
            total_bytes: Some(version.bytes),
            columns,
        });
    }

    let live_blocks: Vec<&BlockRef> = version
        .blocks
        .iter()
        .filter(|block| block.live() > 0)
        .collect();

    // O(blocks) pass for exact per-column byte widths from RAM buffers.
    let mut col_bytes = vec![0u64; col_count];
    let mut col_rows = vec![0u64; col_count];
    for block in &live_blocks {
        let schema = &block.block.schema;
        for read_col in all_read {
            if let Some(idx) = schema.index_of(&read_col.name) {
                col_bytes[read_col.position] = col_bytes[read_col.position]
                    .saturating_add(block.block.columns[idx].allocated_bytes());
                col_rows[read_col.position] =
                    col_rows[read_col.position].saturating_add(block.block.rows);
            }
        }
    }

    // Bounded sample of up to MAX_SAMPLE_BLOCKS live blocks.
    let sample_indices = select_sample_indices(live_blocks.len());
    let full_coverage = sample_indices.len() == live_blocks.len()
        && live_blocks
            .iter()
            .all(|block| block.live() <= MAX_SAMPLE_ROWS_PER_BLOCK as u64);

    let mut samples: Vec<ColumnSampleAcc> =
        (0..col_count).map(|_| ColumnSampleAcc::default()).collect();

    for idx in sample_indices {
        let block = live_blocks[idx];
        let layout = BlockLayout::of(&block.block.schema, all_read)?;
        let live_cap = block.live().min(MAX_SAMPLE_ROWS_PER_BLOCK as u64);
        for (read_col, source) in all_read.iter().zip(&layout.sources) {
            let acc = &mut samples[read_col.position];
            match source {
                ColumnSource::Stored { index, cast: None } => {
                    acc.observe_buffer(
                        &read_col.ty,
                        &block.block.columns[*index],
                        block.removed.as_deref(),
                    )?;
                }
                ColumnSource::Stored { cast: Some(_), .. } => {
                    acc.observe_casted(
                        &read_col.ty,
                        source,
                        &block.block.columns,
                        block.block.rows,
                        block.removed.as_deref(),
                    )?;
                }
                ColumnSource::Missing(value) => {
                    acc.observe_constant(&read_col.ty, value, live_cap);
                }
            }
        }
    }

    let mut columns = Vec::with_capacity(col_count);
    for pos in 0..col_count {
        let ty = &def.columns[pos].data_type;
        let avg_byte_width = if col_rows[pos] > 0 && col_bytes[pos] > 0 {
            Some((col_bytes[pos] / col_rows[pos]).clamp(1, u32::MAX as u64) as u32)
        } else {
            Some(fallback_type_width(ty))
        };
        let (null_count, distinct_count) = samples[pos].finalize(ty, version.rows, full_coverage);
        let (min_value, max_value) = match samples[pos].bounds.take() {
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
        rows: req.rows.then_some(version.rows),
        total_bytes: Some(version.bytes),
        columns,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use coordinator_catalog::{ColumnDef, ConstraintDefs, StorageBinding, TableDef};
    use coordinator_columns::BlockSchema;
    use coordinator_files::{FileStore, MemFiles};
    use coordinator_memory::MemoryTracker;
    use coordinator_storage::{
        DEFAULT_RUNTIME_FILTER_MAX_BYTES, EngineState, ReadCtx, RowLocator, RuntimeFilter,
        RuntimeFilterBinding, RuntimeFilterBuilder, ScanRequest, StatsRequest, StorageEngine,
        WriteCtx,
    };
    use coordinator_types::{DataType, Value};

    use crate::MemoryStoreEngine;

    fn sample_def() -> TableDef {
        TableDef {
            name: "mem_t".to_owned(),
            columns: vec![
                ColumnDef::new("id", DataType::UInt64),
                ColumnDef::new("tag", DataType::LowCardinality(Arc::new(DataType::String))),
                ColumnDef::new("score", DataType::Nullable(Arc::new(DataType::Int64))),
                ColumnDef::new("payload", DataType::String),
            ],
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage: StorageBinding {
                engine: crate::ENGINE_NAME.to_owned(),
                table_id: 77,
                ..StorageBinding::default()
            },
        }
    }

    #[test]
    fn memory_statistics_and_runtime_filters_work_end_to_end() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = MemoryStoreEngine::new();
        let def = sample_def();
        let state = EngineState::new(Arc::clone(&files));

        // Insert 2 blocks of 40 rows each (80 rows total).
        for batch in 0..2u64 {
            let table = engine.open_table(&state, &def, &[]).unwrap();
            let rctx = ReadCtx::new(&files);
            for i in (batch * 40)..((batch + 1) * 40) {
                let tag = if i % 4 == 0 { "hot" } else { "cold" };
                let score = if i % 10 == 0 {
                    Value::Null
                } else {
                    Value::Int64(i as i64)
                };
                table
                    .append(
                        rctx,
                        vec![
                            Value::UInt64(i),
                            Value::string(tag.as_bytes()),
                            score,
                            Value::string(format!("val-{i}").as_bytes()),
                        ],
                    )
                    .unwrap();
            }
            let mut wctx = WriteCtx::new(&files);
            table.prepare_statement(&mut wctx).unwrap();
            table.finish_statement(&mut wctx).unwrap();
        }

        let table = engine.open_table(&state, &def, &[]).unwrap();
        let rctx = ReadCtx::new(&files);

        // 1. Statistics with columns.
        let stats = table
            .statistics(rctx, &StatsRequest::with_columns())
            .unwrap();
        assert_eq!(stats.rows, Some(80));
        assert!(stats.total_bytes.unwrap_or(0) > 0);
        assert_eq!(stats.columns.len(), 4);
        assert_eq!(stats.columns[0].null_count, Some(0));
        assert_eq!(stats.columns[0].distinct_count, Some(80));
        assert_eq!(stats.columns[0].min_value, Some(Value::UInt64(0)));
        assert_eq!(stats.columns[0].max_value, Some(Value::UInt64(79)));
        assert_eq!(stats.columns[1].distinct_count, Some(2));
        assert_eq!(stats.columns[2].null_count, Some(8));

        // 2. Runtime filter on LowCardinality column `tag` = "hot" (20 rows).
        let memory = MemoryTracker::unlimited();
        let rf = Arc::new(RuntimeFilter::new(1, DataType::String));
        let mut builder =
            RuntimeFilterBuilder::new(DataType::String, DEFAULT_RUNTIME_FILTER_MAX_BYTES, &memory);
        builder.insert_bytes(b"hot");
        assert!(builder.finish_into(&rf));

        let bindings = [RuntimeFilterBinding {
            column: 1,
            filter: Arc::clone(&rf),
        }];
        let req = ScanRequest {
            columns: Some(&[0, 3]),
            runtime_filters: &bindings,
            ..ScanRequest::default()
        };

        let schema = Arc::new(BlockSchema::new(
            def.columns
                .iter()
                .map(|c| c.data_type.clone())
                .collect::<Vec<_>>(),
        ));
        let mut cur = table.scan(rctx, &req).unwrap();
        let mut block_ids = Vec::new();
        while let Some(block) = cur.next_block(&schema).unwrap() {
            for r in 0..block.rows() {
                block_ids.push(block.column(0).unwrap().value(r).unwrap().as_u64().unwrap());
            }
        }
        assert_eq!(block_ids.len(), 20);
        assert!(block_ids.iter().all(|id| id % 4 == 0));

        // Row scan & count must agree.
        let mut row_count = 0usize;
        let mut cur = table.scan(rctx, &req).unwrap();
        while cur.next_row().unwrap().is_some() {
            row_count += 1;
        }
        assert_eq!(row_count, 20);
        assert_eq!(table.scan(rctx, &req).unwrap().count().unwrap(), 20);

        // Parallel scan must agree.
        let morsels = table.parallel_scan(rctx, &req, 15).unwrap().unwrap();
        let mut par_ids = Vec::new();
        for m in 0..morsels.len() {
            let mut cur = morsels.open(m).unwrap();
            while let Some(block) = cur.next_block(&schema).unwrap() {
                for r in 0..block.rows() {
                    par_ids.push(block.column(0).unwrap().value(r).unwrap().as_u64().unwrap());
                }
            }
        }
        assert_eq!(par_ids, block_ids);

        // Row locator preservation with runtime filter.
        let loc_req = ScanRequest {
            include_row_locator: true,
            runtime_filters: &bindings,
            ..ScanRequest::default()
        };
        let mut loc_cur = table.scan(rctx, &loc_req).unwrap();
        let first = loc_cur.next_row().unwrap().unwrap();
        assert_eq!(first[0], Value::UInt64(0));
        let loc = RowLocator::from_u128(first[4].as_u128().unwrap());
        assert_eq!(loc.row, 0);

        // Empty filter short-circuits cleanly.
        let empty_rf = Arc::new(RuntimeFilter::new(2, DataType::UInt64));
        let empty_b =
            RuntimeFilterBuilder::new(DataType::UInt64, DEFAULT_RUNTIME_FILTER_MAX_BYTES, &memory);
        assert!(empty_b.finish_into(&empty_rf));
        let empty_bindings = [RuntimeFilterBinding {
            column: 0,
            filter: empty_rf,
        }];
        let empty_req = ScanRequest {
            runtime_filters: &empty_bindings,
            ..ScanRequest::default()
        };
        assert_eq!(table.scan(rctx, &empty_req).unwrap().count().unwrap(), 0);
        assert!(table.parallel_scan(rctx, &empty_req, 15).unwrap().is_none());
    }

    #[test]
    fn memory_scan_metrics_track_sequential_parallel_and_search() {
        use coordinator_storage::{ScanMetrics, TextScan, VectorScan};

        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = MemoryStoreEngine::new();
        let def = sample_def();
        let state = EngineState::new(Arc::clone(&files));

        // Insert 2 blocks of 40 rows each (80 rows total).
        for batch in 0..2u64 {
            let table = engine.open_table(&state, &def, &[]).unwrap();
            let rctx = ReadCtx::new(&files);
            for i in (batch * 40)..((batch + 1) * 40) {
                let tag = if i % 4 == 0 { "hot" } else { "cold" };
                table
                    .append(
                        rctx,
                        vec![
                            Value::UInt64(i),
                            Value::string(tag.as_bytes()),
                            Value::Int64(i as i64),
                            Value::string(format!("val-{i}").as_bytes()),
                        ],
                    )
                    .unwrap();
            }
            let mut wctx = WriteCtx::new(&files);
            table.prepare_statement(&mut wctx).unwrap();
            table.finish_statement(&mut wctx).unwrap();
        }

        let table = engine.open_table(&state, &def, &[]).unwrap();
        let rctx = ReadCtx::new(&files);
        let schema = Arc::new(BlockSchema::new(
            def.columns
                .iter()
                .map(|c| c.data_type.clone())
                .collect::<Vec<_>>(),
        ));

        // 1. Sequential block scan with runtime filter: 2 blocks, 80 rows scanned, 60 pruned.
        let memory = MemoryTracker::unlimited();
        let rf = Arc::new(RuntimeFilter::new(1, DataType::String));
        let mut builder =
            RuntimeFilterBuilder::new(DataType::String, DEFAULT_RUNTIME_FILTER_MAX_BYTES, &memory);
        builder.insert_bytes(b"hot");
        assert!(builder.finish_into(&rf));
        let bindings = [RuntimeFilterBinding {
            column: 1,
            filter: Arc::clone(&rf),
        }];

        let seq_metrics = Arc::new(ScanMetrics::new());
        let seq_req = ScanRequest {
            columns: Some(&[0, 3]),
            runtime_filters: &bindings,
            metrics: Some(&seq_metrics),
            ..ScanRequest::default()
        };
        let mut cur = table.scan(rctx, &seq_req).unwrap();
        let mut seq_rows = 0usize;
        while let Some(block) = cur.next_block(&schema).unwrap() {
            seq_rows += block.rows();
        }
        assert_eq!(seq_rows, 20);
        let snap = seq_metrics.snapshot();
        assert_eq!(snap.parts_total, 2);
        assert_eq!(snap.parts_read, 2);
        assert_eq!(snap.rows_scanned, 80);
        assert_eq!(snap.rows_pruned_runtime_filter, 60);
        assert!(snap.bytes_uncompressed > 0);

        // 2. Parallel scan with morsel split smaller than block size: no double counting of parts_read.
        let par_metrics = Arc::new(ScanMetrics::new());
        let par_req = ScanRequest {
            columns: Some(&[0, 3]),
            runtime_filters: &bindings,
            metrics: Some(&par_metrics),
            ..ScanRequest::default()
        };
        let morsels = table.parallel_scan(rctx, &par_req, 15).unwrap().unwrap();
        assert!(morsels.len() > 2);
        let mut par_rows = 0usize;
        for m in 0..morsels.len() {
            let mut cur = morsels.open(m).unwrap();
            while let Some(block) = cur.next_block(&schema).unwrap() {
                par_rows += block.rows();
            }
        }
        assert_eq!(par_rows, 20);
        let psnap = par_metrics.snapshot();
        assert_eq!(psnap.parts_total, 2);
        assert_eq!(psnap.parts_read, 2);
        assert_eq!(psnap.rows_scanned, 80);
        assert_eq!(psnap.rows_pruned_runtime_filter, 60);
        assert!(psnap.bytes_uncompressed > 0);

        // 3. Empty runtime filter on sequential scan reports parts_pruned_runtime_filter.
        let empty_rf = Arc::new(RuntimeFilter::new(2, DataType::UInt64));
        let empty_b =
            RuntimeFilterBuilder::new(DataType::UInt64, DEFAULT_RUNTIME_FILTER_MAX_BYTES, &memory);
        assert!(empty_b.finish_into(&empty_rf));
        let empty_bindings = [RuntimeFilterBinding {
            column: 0,
            filter: empty_rf,
        }];
        let empty_metrics = Arc::new(ScanMetrics::new());
        let empty_req = ScanRequest {
            runtime_filters: &empty_bindings,
            metrics: Some(&empty_metrics),
            ..ScanRequest::default()
        };
        assert_eq!(table.scan(rctx, &empty_req).unwrap().count().unwrap(), 0);
        let esnap = empty_metrics.snapshot();
        assert_eq!(esnap.parts_total, 2);
        assert_eq!(esnap.parts_read, 0);
        assert_eq!(esnap.parts_pruned_runtime_filter, 2);

        // 4. In-memory vector (HNSW & exact) and full-text (BM25) search metrics.
        let sql = "CREATE TABLE mem_search ( \
            id UInt64, \
            body String, \
            emb Array(Float32), \
            INDEX idx_vec emb TYPE vector_similarity('hnsw', 'l2_distance', 2), \
            INDEX idx_txt body TYPE full_text('simple') \
        ) ENGINE = MemoryStore";
        let ast = coordinator_sql::parse(sql).unwrap();
        let coordinator_sql::Statement::CreateTable(create) =
            ast.statements.into_iter().next().unwrap()
        else {
            panic!("expected CreateTable");
        };
        struct TestInference;
        impl coordinator_catalog::ColumnTypeInference for TestInference {
            fn expression_type(
                &self,
                table: &TableDef,
                _untyped: &[usize],
                expr: coordinator_catalog::ColumnExpression<'_>,
            ) -> coordinator_types::Result<Option<DataType>> {
                let inner = match expr {
                    coordinator_catalog::ColumnExpression::Default(e)
                    | coordinator_catalog::ColumnExpression::Generated(e)
                    | coordinator_catalog::ColumnExpression::IndexKey(e) => e,
                };
                if let coordinator_sql::Expr::Column { name, .. } = inner {
                    Ok(table
                        .columns
                        .iter()
                        .find(|c| c.name == *name)
                        .map(|c| c.data_type.clone()))
                } else {
                    Ok(None)
                }
            }
            fn default_value(
                &self,
                _table: &TableDef,
                _expr: &coordinator_sql::Expr,
                _ty: &DataType,
            ) -> coordinator_types::Result<Option<Value>> {
                Ok(None)
            }
            fn check_aggregate_states(&self, _ty: &DataType) -> coordinator_types::Result<()> {
                Ok(())
            }
        }
        let mut search_def =
            coordinator_catalog::table_def_from_ast(&create, Some(&TestInference)).unwrap();
        search_def.storage.table_id = 78;

        for batch in 0..2u64 {
            let t = engine.open_table(&state, &search_def, &[]).unwrap();
            for i in (batch * 10)..((batch + 1) * 10) {
                let text = if i % 2 == 0 {
                    format!("rust database engine doc {i}")
                } else {
                    format!("unrelated article {i}")
                };
                t.append(
                    rctx,
                    vec![
                        Value::UInt64(i),
                        Value::string(text.as_bytes()),
                        Value::Array(
                            vec![Value::Float64(i as f64), Value::Float64((i * 2) as f64)].into(),
                        ),
                    ],
                )
                .unwrap();
            }
            let mut wctx = WriteCtx::new(&files);
            t.prepare_statement(&mut wctx).unwrap();
            t.finish_statement(&mut wctx).unwrap();
        }

        let search_table = engine.open_table(&state, &search_def, &[]).unwrap();
        let vec_idx_id = search_def
            .skipping_indexes()
            .iter()
            .find(|i| i.name == "idx_vec")
            .unwrap()
            .id;
        let txt_idx_id = search_def
            .skipping_indexes()
            .iter()
            .find(|i| i.name == "idx_txt")
            .unwrap()
            .id;

        // HNSW search metrics.
        let query_vec = Value::Array(vec![Value::Float64(1.0), Value::Float64(2.0)].into());
        let query_ty = DataType::Array(Arc::new(DataType::Float32));
        let vec_metrics = Arc::new(ScanMetrics::new());
        let vec_req = ScanRequest {
            vector: Some(VectorScan {
                index: vec_idx_id,
                reference: &query_vec,
                reference_type: &query_ty,
                candidates: 5,
                expansion_search: 16,
                exact: false,
            }),
            metrics: Some(&vec_metrics),
            ..ScanRequest::default()
        };
        let vmorsels = search_table
            .parallel_vector_scan(rctx, &vec_req, 100)
            .unwrap()
            .unwrap();
        let mut total_hits = 0u64;
        for m in 0..vmorsels.len() {
            let mut cur = vmorsels.open_candidates(m, &[], &memory).unwrap();
            while cur.next_candidate().unwrap().is_some() {
                total_hits += 1;
            }
        }
        vmorsels.rows_after_filter(total_hits);
        let vsnap = vec_metrics.snapshot();
        assert_eq!(vsnap.parts_total, 2);
        assert_eq!(vsnap.parts_read, 2);
        assert_eq!(vsnap.search_rounds, 1);
        assert_eq!(vsnap.search_strategy.as_deref(), Some("hnsw"));
        assert!(vsnap.search_candidates >= 5);
        assert_eq!(vsnap.search_rescored, total_hits);
        assert_eq!(vsnap.search_after_filter, total_hits);
        assert!(vsnap.bytes_uncompressed > 0);

        // Exact vector search metrics.
        let exact_metrics = Arc::new(ScanMetrics::new());
        let exact_req = ScanRequest {
            vector: Some(VectorScan {
                index: vec_idx_id,
                reference: &query_vec,
                reference_type: &query_ty,
                candidates: 5,
                expansion_search: 16,
                exact: true,
            }),
            metrics: Some(&exact_metrics),
            ..ScanRequest::default()
        };
        let emorsels = search_table
            .parallel_vector_scan(rctx, &exact_req, 100)
            .unwrap()
            .unwrap();
        for m in 0..emorsels.len() {
            let mut cur = emorsels.open_candidates(m, &[], &memory).unwrap();
            while cur.next_candidate().unwrap().is_some() {}
        }
        let exsnap = exact_metrics.snapshot();
        assert_eq!(exsnap.search_strategy.as_deref(), Some("exact"));
        assert_eq!(exsnap.search_candidates, 20);
        assert_eq!(exsnap.search_rescored, 20);

        // BM25 full-text search metrics.
        let txt_metrics = Arc::new(ScanMetrics::new());
        let txt_req = ScanRequest {
            text: Some(TextScan {
                index: txt_idx_id,
                query: "database",
                candidates: 5,
                global_stats: None,
            }),
            metrics: Some(&txt_metrics),
            ..ScanRequest::default()
        };
        let tmorsels = search_table
            .parallel_vector_scan(rctx, &txt_req, 100)
            .unwrap()
            .unwrap();
        let mut txt_hits = 0u64;
        for m in 0..tmorsels.len() {
            let mut cur = tmorsels.open_candidates(m, &[], &memory).unwrap();
            while cur.next_candidate().unwrap().is_some() {
                txt_hits += 1;
            }
        }
        tmorsels.rows_after_filter(txt_hits);
        let tsnap = txt_metrics.snapshot();
        assert_eq!(tsnap.parts_total, 2);
        assert_eq!(tsnap.parts_read, 2);
        assert_eq!(tsnap.search_rounds, 1);
        assert_eq!(tsnap.search_strategy.as_deref(), Some("bm25"));
        assert_eq!(tsnap.search_candidates, 10);
        assert_eq!(tsnap.search_rescored, txt_hits);
        assert_eq!(tsnap.search_after_filter, txt_hits);
        assert!(tsnap.bytes_uncompressed > 0);

        // Distributed search primitives: bm25_term_stats, global IDF override, and pinned snapshot fetch.
        let stats = search_table
            .bm25_term_stats(rctx, txt_idx_id, "database")
            .unwrap()
            .expect("Memory returns bm25_term_stats");
        assert_eq!(stats.total_docs, 20);
        assert!(stats.total_field_tokens > 0);
        assert_eq!(stats.term_doc_freqs.get("database"), Some(&10));

        let mut local_best = 0.0f64;
        let mut locators = Vec::new();
        for m in 0..tmorsels.len() {
            let mut cur = tmorsels.open_candidates(m, &[], &memory).unwrap();
            while let Some(c) = cur.next_candidate().unwrap() {
                local_best = local_best.max(c.distance);
                if locators.len() < 4 {
                    locators.push(
                        tmorsels
                            .row_locator(c.address)
                            .expect("Memory TextMorsels maps address to RowLocator"),
                    );
                }
            }
        }
        assert_eq!(locators.len(), 4);
        locators.push(locators[0]);

        let global_stats = coordinator_storage::Bm25TermStats {
            total_docs: 10_000,
            total_field_tokens: 50_000,
            term_doc_freqs: std::collections::BTreeMap::from([("database".to_owned(), 10)]),
        };
        let gmorsels = search_table
            .parallel_vector_scan(
                rctx,
                &ScanRequest {
                    text: Some(TextScan {
                        index: txt_idx_id,
                        query: "database",
                        candidates: 5,
                        global_stats: Some(&global_stats),
                    }),
                    ..ScanRequest::default()
                },
                100,
            )
            .unwrap()
            .unwrap();
        let mut global_best = 0.0f64;
        for m in 0..gmorsels.len() {
            let mut cur = gmorsels.open_candidates(m, &[], &memory).unwrap();
            while let Some(c) = cur.next_candidate().unwrap() {
                global_best = global_best.max(c.distance);
            }
        }
        assert!(global_best > local_best);

        let pinned = search_table
            .pin_search_snapshot(rctx)
            .unwrap()
            .expect("Memory pins search snapshot");
        let before_block = pinned
            .fetch_by_locators(&locators, &[1, 0], &memory, &|| Ok(()))
            .unwrap();
        assert_eq!(before_block.rows(), locators.len());

        // Concurrently rewrite/compact all blocks via OPTIMIZE FINAL.
        let opt_table = engine.open_table(&state, &search_def, &[]).unwrap();
        opt_table.optimize(rctx, None, true).unwrap();

        let after_block = pinned
            .fetch_by_locators(&locators, &[1, 0], &memory, &|| Ok(()))
            .unwrap();
        assert_eq!(after_block.rows(), before_block.rows());
        for r in 0..before_block.rows() {
            assert_eq!(after_block.row(r).unwrap(), before_block.row(r).unwrap());
        }
        assert_eq!(after_block.row(4).unwrap(), after_block.row(0).unwrap());
    }

    #[test]
    fn bm25_term_stats_multi_block_deletes_global_idf_exact_match_and_locator_errors() {
        use coordinator_storage::{StorageTable, TextScan};
        use std::collections::HashMap;

        let engine = MemoryStoreEngine::new();
        let memory = MemoryTracker::unlimited();

        struct TestInference;
        impl coordinator_catalog::ColumnTypeInference for TestInference {
            fn expression_type(
                &self,
                table: &TableDef,
                _untyped: &[usize],
                expr: coordinator_catalog::ColumnExpression<'_>,
            ) -> coordinator_types::Result<Option<DataType>> {
                let inner = match expr {
                    coordinator_catalog::ColumnExpression::Default(e)
                    | coordinator_catalog::ColumnExpression::Generated(e)
                    | coordinator_catalog::ColumnExpression::IndexKey(e) => e,
                };
                if let coordinator_sql::Expr::Column { name, .. } = inner {
                    Ok(table
                        .columns
                        .iter()
                        .find(|c| c.name == *name)
                        .map(|c| c.data_type.clone()))
                } else {
                    Ok(None)
                }
            }
            fn default_value(
                &self,
                _table: &TableDef,
                _expr: &coordinator_sql::Expr,
                _ty: &DataType,
            ) -> coordinator_types::Result<Option<Value>> {
                Ok(None)
            }
            fn check_aggregate_states(&self, _ty: &DataType) -> coordinator_types::Result<()> {
                Ok(())
            }
        }

        let make_def = |table_id: u128| {
            let sql = "CREATE TABLE mem_docs ( \
                id UInt64, \
                body String, \
                INDEX idx_txt body TYPE full_text('simple') \
            ) ENGINE = MemoryStore";
            let ast = coordinator_sql::parse(sql).unwrap();
            let coordinator_sql::Statement::CreateTable(create) =
                ast.statements.into_iter().next().unwrap()
            else {
                panic!("expected CreateTable");
            };
            let mut def =
                coordinator_catalog::table_def_from_ast(&create, Some(&TestInference)).unwrap();
            def.storage.table_id = table_id;
            def
        };

        let insert_block = |files: &Arc<dyn FileStore>,
                            state: &EngineState,
                            def: &TableDef,
                            rows: &[(u64, &str)]| {
            let rctx = ReadCtx::new(files);
            let t = engine.open_table(state, def, &[]).unwrap();
            for &(id, body) in rows {
                t.append(rctx, vec![Value::UInt64(id), Value::string(body)])
                    .unwrap();
            }
            let mut wctx = WriteCtx::new(files);
            t.prepare_statement(&mut wctx).unwrap();
            t.finish_statement(&mut wctx).unwrap();
        };

        let shard_a_b0: &[(u64, &str)] = &[
            (100, "alpha beta deleted document"),
            (101, "beta rare signal target"),
            (102, "alpha common filler one"),
            (103, "alpha common filler two"),
        ];
        let shard_a_b1: &[(u64, &str)] = &[
            (104, "alpha common filler three"),
            (105, "beta second rare target"),
            (106, "alpha beta combined match"),
        ];
        let shard_b_b0: &[(u64, &str)] = &[
            (201, "alpha solitary shard match"),
            (202, "neutral filler text a"),
            (203, "neutral filler text b"),
        ];
        let shard_b_b1: &[(u64, &str)] = &[
            (204, "neutral filler text c"),
            (205, "neutral filler text d"),
        ];

        let files_a: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let state_a = EngineState::new(Arc::clone(&files_a));
        let def_a = make_def(401);
        insert_block(&files_a, &state_a, &def_a, shard_a_b0);
        insert_block(&files_a, &state_a, &def_a, shard_a_b1);

        let files_b: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let state_b = EngineState::new(Arc::clone(&files_b));
        let def_b = make_def(402);
        insert_block(&files_b, &state_b, &def_b, shard_b_b0);
        insert_block(&files_b, &state_b, &def_b, shard_b_b1);

        let files_all: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let state_all = EngineState::new(Arc::clone(&files_all));
        let def_all = make_def(403);
        insert_block(&files_all, &state_all, &def_all, shard_a_b0);
        insert_block(&files_all, &state_all, &def_all, shard_a_b1);
        insert_block(&files_all, &state_all, &def_all, shard_b_b0);
        insert_block(&files_all, &state_all, &def_all, shard_b_b1);

        // Delete row 100 (first row of first block, id = 100) via locator scan + stage_row_deletes.
        let delete_first = |files: &Arc<dyn FileStore>, state: &EngineState, def: &TableDef| {
            let rctx = ReadCtx::new(files);
            let t = engine.open_table(state, def, &[]).unwrap();
            let schema = Arc::new(BlockSchema::new(vec![
                DataType::UInt64,
                DataType::String,
                DataType::UInt128,
            ]));
            let mut cur = t
                .scan(
                    rctx,
                    &ScanRequest {
                        include_row_locator: true,
                        ..ScanRequest::default()
                    },
                )
                .unwrap();
            let mut target_loc = None;
            while let Some(block) = cur.next_block(&schema).unwrap() {
                for r in 0..block.rows() {
                    if block.column(0).unwrap().value(r).unwrap() == Value::UInt64(100) {
                        let Value::UInt128(words) = block.column(2).unwrap().value(r).unwrap()
                        else {
                            panic!("expected UInt128 row locator");
                        };
                        let raw = u128::from(words[0]) | (u128::from(words[1]) << 64);
                        target_loc = Some(coordinator_storage::RowLocator::from_u128(raw));
                    }
                }
            }
            drop(cur);
            t.stage_row_deletes(rctx, &[target_loc.expect("locator for row 100")])
                .unwrap();
            let mut wctx = WriteCtx::new(files);
            t.prepare_statement(&mut wctx).unwrap();
            t.finish_statement(&mut wctx).unwrap();
        };
        delete_first(&files_a, &state_a, &def_a);
        delete_first(&files_all, &state_all, &def_all);

        let txt_a = def_a.skipping_indexes()[0].id;
        let txt_b = def_b.skipping_indexes()[0].id;
        let txt_all = def_all.skipping_indexes()[0].id;

        let table_a = engine.open_table(&state_a, &def_a, &[]).unwrap();
        let table_b = engine.open_table(&state_b, &def_b, &[]).unwrap();
        let table_all = engine.open_table(&state_all, &def_all, &[]).unwrap();

        let stats_a = table_a
            .bm25_term_stats(ReadCtx::new(&files_a), txt_a, "alpha beta")
            .unwrap()
            .unwrap();
        let stats_b = table_b
            .bm25_term_stats(ReadCtx::new(&files_b), txt_b, "alpha beta")
            .unwrap()
            .unwrap();
        let stats_all = table_all
            .bm25_term_stats(ReadCtx::new(&files_all), txt_all, "alpha beta")
            .unwrap()
            .unwrap();

        let mut combined = stats_a.clone();
        combined.merge_from(&stats_b);
        combined.clamp_invariants();
        assert_eq!(combined, stats_all);
        // Before compaction, tombstone mask filters row 100 from hits while corpus stats match single-node MemoryStoreTextMorsels.
        assert_eq!(combined.total_docs, 12);
        assert_eq!(combined.term_doc_freqs.get("alpha"), Some(&6));
        assert_eq!(combined.term_doc_freqs.get("beta"), Some(&4));

        let collect_scores = |table: &dyn StorageTable,
                              files: &Arc<dyn FileStore>,
                              idx_id: u128,
                              global: Option<&coordinator_storage::Bm25TermStats>|
         -> HashMap<u64, f64> {
            let rctx = ReadCtx::new(files);
            let morsels = table
                .parallel_vector_scan(
                    rctx,
                    &ScanRequest {
                        text: Some(TextScan {
                            index: idx_id,
                            query: "alpha beta",
                            candidates: 50,
                            global_stats: global,
                        }),
                        ..ScanRequest::default()
                    },
                    100,
                )
                .unwrap()
                .unwrap();
            let mut addrs = Vec::new();
            let mut score_by_addr = HashMap::new();
            for m in 0..morsels.len() {
                let mut cur = morsels.open_candidates(m, &[], &memory).unwrap();
                while let Some(c) = cur.next_candidate().unwrap() {
                    addrs.push(c.address);
                    score_by_addr.insert(c.address, c.distance);
                }
            }
            let mut out = HashMap::new();
            let mut mat = morsels.materialize(&addrs, &[0], &memory).unwrap();
            while let Some((addr, row)) = mat.next_addressed_row().unwrap() {
                let id = row[0].as_u64().unwrap();
                out.insert(id, score_by_addr[&addr]);
            }
            out
        };

        let ref_scores = collect_scores(table_all.as_ref(), &files_all, txt_all, None);
        assert!(!ref_scores.contains_key(&100));

        let mut split_scores = collect_scores(table_a.as_ref(), &files_a, txt_a, Some(&combined));
        split_scores.extend(collect_scores(
            table_b.as_ref(),
            &files_b,
            txt_b,
            Some(&combined),
        ));
        assert_eq!(split_scores.len(), ref_scores.len());
        for (&id, &expected) in &ref_scores {
            let actual = split_scores[&id];
            assert!(
                (actual - expected).abs() < 1e-12,
                "Memory global IDF mismatch for doc {id}: got {actual}, expected {expected}"
            );
        }

        // After OPTIMIZE FINAL compacts away tombstones, bm25_term_stats reflects live docs only.
        table_a
            .optimize(ReadCtx::new(&files_a), None, true)
            .unwrap();
        let table_a_after = engine.open_table(&state_a, &def_a, &[]).unwrap();
        let stats_a_after = table_a_after
            .bm25_term_stats(ReadCtx::new(&files_a), txt_a, "alpha beta")
            .unwrap()
            .unwrap();
        assert_eq!(stats_a_after.total_docs, 6);
        assert_eq!(stats_a_after.term_doc_freqs.get("alpha"), Some(&4));
        assert_eq!(stats_a_after.term_doc_freqs.get("beta"), Some(&3));

        // Grab a valid live locator from table_a_after for bad-column and cancellation checks.
        let live_morsels = table_a_after
            .parallel_vector_scan(
                ReadCtx::new(&files_a),
                &ScanRequest {
                    text: Some(TextScan {
                        index: txt_a,
                        query: "beta",
                        candidates: 5,
                        global_stats: None,
                    }),
                    ..ScanRequest::default()
                },
                100,
            )
            .unwrap()
            .unwrap();
        let mut live_loc = None;
        for m in 0..live_morsels.len() {
            let mut cur = live_morsels.open_candidates(m, &[], &memory).unwrap();
            if let Some(c) = cur.next_candidate().unwrap() {
                live_loc = live_morsels.row_locator(c.address);
                break;
            }
        }
        let live_loc = live_loc.expect("live locator on table_a_after");

        // Invalid block ID, invalid column index, and cancellation error handling.
        let pinned = table_a_after
            .pin_search_snapshot(ReadCtx::new(&files_a))
            .unwrap()
            .unwrap();
        let bad_block = pinned
            .fetch_by_locators(
                &[coordinator_storage::RowLocator::new(999_999, 0)],
                &[0],
                &memory,
                &|| Ok(()),
            )
            .unwrap_err();
        assert_eq!(
            bad_block.error_code(),
            coordinator_types::ErrorCode::InternalError
        );
        let bad_col = pinned
            .fetch_by_locators(&[live_loc], &[99], &memory, &|| Ok(()))
            .unwrap_err();
        assert_eq!(
            bad_col.error_code(),
            coordinator_types::ErrorCode::InternalError
        );
        let cancelled = pinned
            .fetch_by_locators(&[live_loc], &[0], &memory, &|| {
                Err(coordinator_types::Error::new(
                    coordinator_types::ErrorCode::QueryWasCancelled,
                    "cancelled",
                ))
            })
            .unwrap_err();
        assert_eq!(
            cancelled.error_code(),
            coordinator_types::ErrorCode::QueryWasCancelled
        );
    }

    #[test]
    fn low_cardinality_fixed_width_non_string_columns_decode_typed_bounds() {
        let files: Arc<dyn FileStore> = Arc::new(MemFiles::new());
        let engine = MemoryStoreEngine::new();
        let def = TableDef {
            name: "mem_lc_fixed".to_owned(),
            columns: vec![
                ColumnDef::new("u", DataType::LowCardinality(Arc::new(DataType::Uuid))),
                ColumnDef::new("f", DataType::LowCardinality(Arc::new(DataType::Float16))),
            ],
            checks: Vec::new(),
            constraints: ConstraintDefs::default(),
            storage: StorageBinding {
                engine: crate::ENGINE_NAME.to_owned(),
                table_id: 78,
                ..StorageBinding::default()
            },
        };
        let state = EngineState::new(Arc::clone(&files));
        let table = engine.open_table(&state, &def, &[]).unwrap();
        let rctx = ReadCtx::new(&files);
        let u_lo = Value::from_u128(0x0000_0000_0000_0001_0000_0000_0000_0001);
        let u_hi = Value::from_u128(0x0000_0000_0000_0002_0000_0000_0000_0002);
        table
            .append(rctx, vec![u_hi.clone(), Value::Float64(-0.0)])
            .unwrap();
        table
            .append(rctx, vec![u_lo.clone(), Value::Float64(0.0)])
            .unwrap();
        table
            .append(rctx, vec![u_lo.clone(), Value::Float64(2.5)])
            .unwrap();
        let mut wctx = WriteCtx::new(&files);
        table.prepare_statement(&mut wctx).unwrap();
        table.finish_statement(&mut wctx).unwrap();

        let table = engine.open_table(&state, &def, &[]).unwrap();
        let stats = table
            .statistics(ReadCtx::new(&files), &StatsRequest::with_columns())
            .unwrap();
        assert_eq!(stats.columns[0].min_value, Some(u_lo));
        assert_eq!(stats.columns[0].max_value, Some(u_hi));
        assert_eq!(stats.columns[0].distinct_count, Some(2));
        assert_eq!(
            stats.columns[1].min_value.as_ref().and_then(Value::as_f64),
            Some(0.0)
        );
        assert_eq!(stats.columns[1].max_value, Some(Value::Float64(2.5)));
        assert_eq!(stats.columns[1].distinct_count, Some(2));
    }
}
