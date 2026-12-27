/*!
 * Merge-mode planning ([`ResolvedMergeMode`]) and the shared streaming row-folding state
 * machine ([`MergeFolder`]) used by both physical compaction ([`crate::merge`]) and
 * read-time `FINAL` scans ([`crate::scan::FinalMergeCursor`]).
 *
 * # Folding Contract
 *
 * Input rows MUST arrive in ascending sorting-key order (`NullOrder::Greatest`), with
 * equal sorting keys arriving strictly oldest-to-newest (older part before newer part,
 * earlier row before later row within a part).
 *
 * - **`Replace`**:
 *   - Without `merge_version_column`: the latest incoming row overwrites the current row.
 *   - With `merge_version_column`: incoming vs current versions compare under
 *     `NullOrder::Least, Collation::Binary` (`NULL` loses to any non-`NULL`); ties are
 *     broken in favor of the incoming (newer) row (`Ordering::Greater | Ordering::Equal`).
 *   - With `merge_delete_column`: once a key group finishes, if its winning row has a
 *     non-zero / `true` delete marker (`is_deleted_marker`), the row is marked as a
 *     tombstone. Tombstones are dropped ONLY when `drop_tombstones == true` (read-time
 *     `FINAL` or full-partition merges covering every active part in the partition).
 * - **`Sum`**:
 *   - Consecutive equal-key rows fold each configured sum column with `NULL + x = x`,
 *     `x + NULL = x`, `NULL + NULL = NULL`, wrapping integer addition at the column's
 *     declared bit width, IEEE-754 float addition at the declared float precision, and
 *     checked `I256` Decimal addition returning `ErrorCode::DecimalOverflow` on width
 *     overflow.
 *   - Non-key, non-sum columns take the latest incoming row's value.
 *   - Zero-sum rows are always retained.
 *
 * Memory usage is O(1) rows: [`MergeFolder`] holds at most one buffered row in
 * [`MergeFolderState::Accumulating`], accounted for against the database's
 * [`MemoryTracker`] via a [`Reservation`].
 */

use coordinator_catalog::TableDef;
use coordinator_columns::ColumnBuffer;
use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_types::{
    Collation, DataType, DecimalWidth, Error, ErrorCode, NullOrder, Result, Value, bf16_from_f32,
    bf16_to_f32, compare_values, fits_width, round_to_f16, value_bytes,
};

use crate::bad_definition;
use crate::key::{Key, compare_key_values};
use crate::settings::{
    MergeMode, Settings, is_valid_delete_type, is_valid_version_type, unwrap_scalar_wrappers,
};

/** Physical arithmetic family of one summed column in `merge_mode = 'sum'`. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SumKind {
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    UInt128,
    UInt256,
    Int8,
    Int16,
    Int32,
    Int64,
    Int128,
    Int256,
    Float16,
    BFloat16,
    Float32,
    Float64,
    Decimal { precision: u8, width: DecimalWidth },
}

impl SumKind {
    /** Map a column's `DataType` (unwrapping `Nullable` and `LowCardinality`) to its [`SumKind`]. */
    pub fn from_type(ty: &DataType) -> Option<SumKind> {
        let inner = unwrap_scalar_wrappers(ty);
        Some(match inner {
            DataType::UInt8 => SumKind::UInt8,
            DataType::UInt16 => SumKind::UInt16,
            DataType::UInt32 => SumKind::UInt32,
            DataType::UInt64 => SumKind::UInt64,
            DataType::UInt128 => SumKind::UInt128,
            DataType::UInt256 => SumKind::UInt256,
            DataType::Int8 => SumKind::Int8,
            DataType::Int16 => SumKind::Int16,
            DataType::Int32 => SumKind::Int32,
            DataType::Int64 => SumKind::Int64,
            DataType::Int128 => SumKind::Int128,
            DataType::Int256 => SumKind::Int256,
            DataType::Float16 => SumKind::Float16,
            DataType::BFloat16 => SumKind::BFloat16,
            DataType::Float32 => SumKind::Float32,
            DataType::Float64 => SumKind::Float64,
            DataType::Decimal { precision, .. } => SumKind::Decimal {
                precision: *precision,
                width: inner.decimal_width()?,
            },
            _ => return None,
        })
    }
}

/** Resolved `merge_version_column` metadata in logical `TableDef` coordinates. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionColumn {
    pub position: usize,
    pub data_type: DataType,
}

/** Resolved `merge_delete_column` metadata in logical `TableDef` coordinates. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteColumn {
    pub position: usize,
}

/** Resolved summed column metadata in logical `TableDef` coordinates. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SumColumn {
    pub position: usize,
    pub data_type: DataType,
    pub kind: SumKind,
}

/** Resolved table-level merge-mode plan stored on [`crate::parts::TableShape`]. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedMergeMode {
    Standard,
    Replace {
        version: Option<VersionColumn>,
        delete: Option<DeleteColumn>,
    },
    Sum {
        sum_columns: Vec<SumColumn>,
    },
}

impl ResolvedMergeMode {
    /** Whether this table actively folds rows with equal sorting keys. */
    pub const fn is_active(&self) -> bool {
        !matches!(self, ResolvedMergeMode::Standard)
    }

    /**
     * Resolve `settings`'s merge configuration against `def` and `key`.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the persisted definition no longer matches valid merge settings
     * (indicating catalog corruption).
     */
    pub fn of(def: &TableDef, key: &Key, settings: &Settings) -> Result<ResolvedMergeMode> {
        match settings.merge_mode {
            MergeMode::Standard => Ok(ResolvedMergeMode::Standard),
            MergeMode::Replace => {
                if key.columns.is_empty() {
                    return Err(bad_definition(
                        def,
                        "merge_mode 'replace' requires a non-empty sorting key",
                    ));
                }
                let version = if let Some(name) = &settings.merge_version_column {
                    let pos = resolve_stored_column(def, name)?;
                    let data_type = def.columns[pos].data_type.clone();
                    if !is_valid_version_type(&data_type) {
                        return Err(bad_definition(
                            def,
                            format!(
                                "merge_version_column {} has unsupported type {data_type}",
                                def.columns[pos].name
                            ),
                        ));
                    }
                    Some(VersionColumn {
                        position: pos,
                        data_type,
                    })
                } else {
                    None
                };
                let delete = if let Some(name) = &settings.merge_delete_column {
                    let pos = resolve_stored_column(def, name)?;
                    if !is_valid_delete_type(&def.columns[pos].data_type) {
                        return Err(bad_definition(
                            def,
                            format!(
                                "merge_delete_column {} has unsupported type {}",
                                def.columns[pos].name, def.columns[pos].data_type
                            ),
                        ));
                    }
                    Some(DeleteColumn { position: pos })
                } else {
                    None
                };
                Ok(ResolvedMergeMode::Replace { version, delete })
            }
            MergeMode::Sum => {
                if key.columns.is_empty() {
                    return Err(bad_definition(
                        def,
                        "merge_mode 'sum' requires a non-empty sorting key",
                    ));
                }
                let sum_columns = if let Some(names) = &settings.merge_sum_columns {
                    let mut cols = Vec::with_capacity(names.len());
                    for name in names {
                        let pos = resolve_stored_column(def, name)?;
                        let data_type = def.columns[pos].data_type.clone();
                        let kind = SumKind::from_type(&data_type).ok_or_else(|| {
                            bad_definition(
                                def,
                                format!(
                                    "merge_sum_columns column {} has non-summable type {data_type}",
                                    def.columns[pos].name
                                ),
                            )
                        })?;
                        cols.push(SumColumn {
                            position: pos,
                            data_type,
                            kind,
                        });
                    }
                    cols
                } else {
                    let partition_cols = def
                        .storage
                        .partition_key
                        .as_ref()
                        .map(|pk| pk.columns.as_slice())
                        .unwrap_or(&[]);
                    let mut cols = Vec::new();
                    for (pos, column) in def.columns.iter().enumerate() {
                        if !def.stores_column(pos)
                            || key.columns.contains(&pos)
                            || partition_cols.contains(&pos)
                        {
                            continue;
                        }
                        if let Some(kind) = SumKind::from_type(&column.data_type) {
                            cols.push(SumColumn {
                                position: pos,
                                data_type: column.data_type.clone(),
                                kind,
                            });
                        }
                    }
                    cols
                };
                Ok(ResolvedMergeMode::Sum { sum_columns })
            }
        }
    }
}

fn resolve_stored_column(def: &TableDef, name: &str) -> Result<usize> {
    let Some(pos) = def
        .columns
        .iter()
        .position(|c| c.name.eq_ignore_ascii_case(name))
    else {
        return Err(bad_definition(
            def,
            format!("merge setting references missing column {name}"),
        ));
    };
    if !def.stores_column(pos) {
        return Err(bad_definition(
            def,
            format!(
                "merge setting references non-stored column {}",
                def.columns[pos].name
            ),
        ));
    }
    Ok(pos)
}

/** One finalized row emitted by [`MergeFolder`], aligned with its `layout_positions`. */
#[derive(Debug, Clone, PartialEq)]
pub struct FoldedRow {
    /** Column values in `layout_positions` order. */
    pub values: Vec<Value>,
    /** Whether this winning row is a soft-delete tombstone (`merge_delete_column != 0`). */
    pub is_tombstone: bool,
}

/** Explicit state machine of [`MergeFolder`]. */
pub enum MergeFolderState {
    /** No rows consumed yet. */
    Empty,
    /** Folding one active sorting-key group into a single buffered row. */
    Accumulating { row: Vec<Value>, row_bytes: u64 },
    /** Finalized via [`MergeFolder::finish`]; no further rows may be pushed. */
    Finished,
}

/** Pre-mapped slot plan for [`MergeFolder`] over a caller-provided column layout. */
enum FolderMode {
    Standard,
    Replace {
        version_slot: Option<(usize, DataType)>,
        delete_slot: Option<usize>,
    },
    Sum {
        sum_slots: Vec<(usize, SumKind)>,
        non_key_non_sum_slots: Vec<usize>,
    },
}

/**
 * Shared O(1)-memory streaming key-group folder for `ColumnStore` merges and `FINAL` scans.
 *
 * Operates over a caller-defined slice of logical column positions (`layout_positions`)
 * so full-width compaction (`w.stored`) and minimal projected `FINAL` scans share the
 * exact same folding implementation.
 */
pub struct MergeFolder {
    mode: FolderMode,
    key_slots: Vec<(usize, DataType)>,
    drop_tombstones: bool,
    state: MergeFolderState,
    held: Reservation,
}

impl MergeFolder {
    /**
     * Create a new folder for `mode` and `key` over columns `layout_positions`.
     *
     * Every column in `key.columns` (and for `Replace`, any `version` or `delete` column)
     * must appear in `layout_positions`. For `Sum`, only `sum_columns` present in
     * `layout_positions` are summed, allowing projected `FINAL` reads to skip unrequested
     * sum columns.
     */
    pub fn new(
        mode: &ResolvedMergeMode,
        key: &Key,
        layout_positions: &[usize],
        drop_tombstones: bool,
        memory: &MemoryTracker,
    ) -> MergeFolder {
        let find_slot = |pos: usize| layout_positions.iter().position(|&p| p == pos);
        let key_slots: Vec<(usize, DataType)> = key
            .columns
            .iter()
            .zip(&key.types)
            .filter_map(|(&pos, ty)| find_slot(pos).map(|slot| (slot, ty.clone())))
            .collect();
        let folder_mode = match mode {
            ResolvedMergeMode::Standard => FolderMode::Standard,
            ResolvedMergeMode::Replace { version, delete } => FolderMode::Replace {
                version_slot: version
                    .as_ref()
                    .and_then(|v| find_slot(v.position).map(|slot| (slot, v.data_type.clone()))),
                delete_slot: delete.as_ref().and_then(|d| find_slot(d.position)),
            },
            ResolvedMergeMode::Sum { sum_columns } => {
                let sum_slots: Vec<(usize, SumKind)> = sum_columns
                    .iter()
                    .filter_map(|col| find_slot(col.position).map(|slot| (slot, col.kind)))
                    .collect();
                let non_key_non_sum_slots: Vec<usize> = (0..layout_positions.len())
                    .filter(|slot| {
                        !key_slots.iter().any(|(k, _)| k == slot)
                            && !sum_slots.iter().any(|(s, _)| s == slot)
                    })
                    .collect();
                FolderMode::Sum {
                    sum_slots,
                    non_key_non_sum_slots,
                }
            }
        };
        MergeFolder {
            mode: folder_mode,
            key_slots,
            drop_tombstones,
            state: MergeFolderState::Empty,
            held: Reservation::new(memory),
        }
    }

    /**
     * Consume row `row_idx` from `buffers` (aligned with `layout_positions`).
     *
     * # Returns
     *
     * `Ok(Some(folded))` when `row_idx` begins a new sorting-key group and the previous
     * group's winning row survives tombstone filtering; `Ok(None)` otherwise.
     *
     * # Errors
     *
     * * `DECIMAL_OVERFLOW` - summing a `Decimal` column exceeds its width's native range.
     * * `SERVER_MEMORY_LIMIT_EXCEEDED` - reserving memory for the buffered row exceeds the
     *   server budget.
     * * `INTERNAL_ERROR` - called after [`finish`](Self::finish) or with mismatched buffer types.
     */
    pub fn push_from_buffers(
        &mut self,
        buffers: &[ColumnBuffer],
        row_idx: usize,
    ) -> Result<Option<FoldedRow>> {
        match &mut self.state {
            MergeFolderState::Finished => Err(Error::internal(
                "MergeFolder::push_from_buffers called after finish",
            )),
            MergeFolderState::Empty => {
                let row = extract_row(buffers, row_idx)?;
                let bytes = row_memory_bytes(&row);
                self.held.grow(bytes)?;
                self.state = MergeFolderState::Accumulating {
                    row,
                    row_bytes: bytes,
                };
                Ok(None)
            }
            MergeFolderState::Accumulating { row, row_bytes } => {
                let mut same_key = true;
                for (slot, ty) in &self.key_slots {
                    let incoming_key = buffers[*slot].value(row_idx)?;
                    if compare_key_values(ty, &incoming_key, &row[*slot]).is_ne() {
                        same_key = false;
                        break;
                    }
                }
                if same_key {
                    match &self.mode {
                        FolderMode::Standard => {
                            let new_row = extract_row(buffers, row_idx)?;
                            let new_bytes = row_memory_bytes(&new_row);
                            update_reservation(&mut self.held, *row_bytes, new_bytes)?;
                            let old_row = std::mem::replace(row, new_row);
                            *row_bytes = new_bytes;
                            return Ok(Some(FoldedRow {
                                values: old_row,
                                is_tombstone: false,
                            }));
                        }
                        FolderMode::Replace { version_slot, .. } => {
                            if let Some((vs, vty)) = version_slot {
                                let inc_ver = buffers[*vs].value(row_idx)?;
                                // NULL sorts below non-NULL; ties go to the incoming (newer) row.
                                if compare_values(
                                    vty,
                                    &inc_ver,
                                    &row[*vs],
                                    NullOrder::Least,
                                    Collation::Binary,
                                )
                                .is_lt()
                                {
                                    return Ok(None);
                                }
                            }
                            let new_row = extract_row(buffers, row_idx)?;
                            let new_bytes = row_memory_bytes(&new_row);
                            update_reservation(&mut self.held, *row_bytes, new_bytes)?;
                            *row = new_row;
                            *row_bytes = new_bytes;
                            return Ok(None);
                        }
                        FolderMode::Sum {
                            sum_slots,
                            non_key_non_sum_slots,
                        } => {
                            for &(slot, kind) in sum_slots {
                                let inc = buffers[slot].value(row_idx)?;
                                row[slot] = add_sum_value(kind, &row[slot], &inc)?;
                            }
                            for &slot in non_key_non_sum_slots {
                                row[slot] = buffers[slot].value(row_idx)?;
                            }
                            let new_bytes = row_memory_bytes(row);
                            update_reservation(&mut self.held, *row_bytes, new_bytes)?;
                            *row_bytes = new_bytes;
                            return Ok(None);
                        }
                    }
                }

                // New sorting-key group: finalize the buffered group and replace it.
                let new_row = extract_row(buffers, row_idx)?;
                let new_bytes = row_memory_bytes(&new_row);
                update_reservation(&mut self.held, *row_bytes, new_bytes)?;
                let old_row = std::mem::replace(row, new_row);
                *row_bytes = new_bytes;
                let is_tombstone = row_is_tombstone(&self.mode, &old_row);
                if is_tombstone && self.drop_tombstones {
                    Ok(None)
                } else {
                    Ok(Some(FoldedRow {
                        values: old_row,
                        is_tombstone,
                    }))
                }
            }
        }
    }

    /**
     * Flush the final buffered key group, transitioning to [`MergeFolderState::Finished`]
     * and releasing all reserved row memory.
     */
    pub fn finish(&mut self) -> Option<FoldedRow> {
        let prev = std::mem::replace(&mut self.state, MergeFolderState::Finished);
        match prev {
            MergeFolderState::Accumulating { row, row_bytes } => {
                self.held.shrink(row_bytes);
                let is_tombstone = row_is_tombstone(&self.mode, &row);
                if is_tombstone && self.drop_tombstones {
                    None
                } else {
                    Some(FoldedRow {
                        values: row,
                        is_tombstone,
                    })
                }
            }
            MergeFolderState::Empty | MergeFolderState::Finished => None,
        }
    }
}

fn row_is_tombstone(mode: &FolderMode, row: &[Value]) -> bool {
    match mode {
        FolderMode::Replace {
            delete_slot: Some(ds),
            ..
        } => is_deleted_marker(&row[*ds]),
        _ => false,
    }
}

fn extract_row(buffers: &[ColumnBuffer], row_idx: usize) -> Result<Vec<Value>> {
    let mut row = Vec::with_capacity(buffers.len());
    for buffer in buffers {
        row.push(buffer.value(row_idx)?);
    }
    Ok(row)
}

fn row_memory_bytes(row: &[Value]) -> u64 {
    row.iter().map(|v| value_bytes(v) as u64).sum()
}

fn update_reservation(held: &mut Reservation, old_bytes: u64, new_bytes: u64) -> Result<()> {
    if new_bytes > old_bytes {
        held.grow(new_bytes - old_bytes)?;
    } else if old_bytes > new_bytes {
        held.shrink(old_bytes - new_bytes);
    }
    Ok(())
}

/**
 * Whether a `merge_delete_column` value marks the row as deleted (non-zero integer or `true`).
 * `NULL` and zero evaluate to `false` (live row).
 */
pub fn is_deleted_marker(val: &Value) -> bool {
    match val {
        Value::Null => false,
        Value::UInt64(v) => *v != 0,
        Value::Int64(v) => *v != 0,
        Value::UInt128(limbs) | Value::Int128(limbs) => *limbs != [0, 0],
        Value::UInt256(v) => !v.is_zero(),
        Value::Int256(v) => !v.is_zero(),
        _ => false,
    }
}

/**
 * Add two values of a summed column according to `merge_mode = 'sum'` semantics:
 * - `NULL + NULL = NULL`, `NULL + x = x`, `x + NULL = x`
 * - Integers wrap at the column's declared bit width
 * - Floats use IEEE-754 addition rounded to the column's declared float precision
 * - Decimals use checked `I256` addition, returning `ErrorCode::DecimalOverflow` if the
 *   sum exceeds the column's width range
 */
pub fn add_sum_value(kind: SumKind, a: &Value, b: &Value) -> Result<Value> {
    match (a, b) {
        (Value::Null, Value::Null) => Ok(Value::Null),
        (Value::Null, x) | (x, Value::Null) => Ok(x.clone()),
        _ => match kind {
            SumKind::UInt8 => {
                let x = a.as_u64().ok_or_else(|| sum_type_mismatch(kind))?;
                let y = b.as_u64().ok_or_else(|| sum_type_mismatch(kind))?;
                Ok(Value::UInt64((x as u8).wrapping_add(y as u8) as u64))
            }
            SumKind::UInt16 => {
                let x = a.as_u64().ok_or_else(|| sum_type_mismatch(kind))?;
                let y = b.as_u64().ok_or_else(|| sum_type_mismatch(kind))?;
                Ok(Value::UInt64((x as u16).wrapping_add(y as u16) as u64))
            }
            SumKind::UInt32 => {
                let x = a.as_u64().ok_or_else(|| sum_type_mismatch(kind))?;
                let y = b.as_u64().ok_or_else(|| sum_type_mismatch(kind))?;
                Ok(Value::UInt64((x as u32).wrapping_add(y as u32) as u64))
            }
            SumKind::UInt64 => {
                let x = a.as_u64().ok_or_else(|| sum_type_mismatch(kind))?;
                let y = b.as_u64().ok_or_else(|| sum_type_mismatch(kind))?;
                Ok(Value::UInt64(x.wrapping_add(y)))
            }
            SumKind::UInt128 => {
                let x = a.as_u128().ok_or_else(|| sum_type_mismatch(kind))?;
                let y = b.as_u128().ok_or_else(|| sum_type_mismatch(kind))?;
                Ok(Value::from_u128(x.wrapping_add(y)))
            }
            SumKind::UInt256 => {
                let x = a.as_u256().ok_or_else(|| sum_type_mismatch(kind))?;
                let y = b.as_u256().ok_or_else(|| sum_type_mismatch(kind))?;
                Ok(Value::UInt256(Box::new(x.wrapping_add(y))))
            }
            SumKind::Int8 => {
                let x = a.as_i64().ok_or_else(|| sum_type_mismatch(kind))?;
                let y = b.as_i64().ok_or_else(|| sum_type_mismatch(kind))?;
                Ok(Value::Int64((x as i8).wrapping_add(y as i8) as i64))
            }
            SumKind::Int16 => {
                let x = a.as_i64().ok_or_else(|| sum_type_mismatch(kind))?;
                let y = b.as_i64().ok_or_else(|| sum_type_mismatch(kind))?;
                Ok(Value::Int64((x as i16).wrapping_add(y as i16) as i64))
            }
            SumKind::Int32 => {
                let x = a.as_i64().ok_or_else(|| sum_type_mismatch(kind))?;
                let y = b.as_i64().ok_or_else(|| sum_type_mismatch(kind))?;
                Ok(Value::Int64((x as i32).wrapping_add(y as i32) as i64))
            }
            SumKind::Int64 => {
                let x = a.as_i64().ok_or_else(|| sum_type_mismatch(kind))?;
                let y = b.as_i64().ok_or_else(|| sum_type_mismatch(kind))?;
                Ok(Value::Int64(x.wrapping_add(y)))
            }
            SumKind::Int128 => {
                let x = a.as_i128().ok_or_else(|| sum_type_mismatch(kind))?;
                let y = b.as_i128().ok_or_else(|| sum_type_mismatch(kind))?;
                Ok(Value::from_i128(x.wrapping_add(y)))
            }
            SumKind::Int256 => {
                let x = a.as_i256().ok_or_else(|| sum_type_mismatch(kind))?;
                let y = b.as_i256().ok_or_else(|| sum_type_mismatch(kind))?;
                Ok(Value::Int256(Box::new(x.wrapping_add(y))))
            }
            SumKind::Float16 => {
                let x = a.as_f64().ok_or_else(|| sum_type_mismatch(kind))?;
                let y = b.as_f64().ok_or_else(|| sum_type_mismatch(kind))?;
                Ok(Value::Float64(round_to_f16((x as f32 + y as f32) as f64)))
            }
            SumKind::BFloat16 => {
                let x = a.as_f64().ok_or_else(|| sum_type_mismatch(kind))?;
                let y = b.as_f64().ok_or_else(|| sum_type_mismatch(kind))?;
                Ok(Value::Float64(
                    bf16_to_f32(bf16_from_f32((x as f32) + (y as f32))) as f64,
                ))
            }
            SumKind::Float32 => {
                let x = a.as_f64().ok_or_else(|| sum_type_mismatch(kind))?;
                let y = b.as_f64().ok_or_else(|| sum_type_mismatch(kind))?;
                Ok(Value::Float64(((x as f32) + (y as f32)) as f64))
            }
            SumKind::Float64 => {
                let x = a.as_f64().ok_or_else(|| sum_type_mismatch(kind))?;
                let y = b.as_f64().ok_or_else(|| sum_type_mismatch(kind))?;
                Ok(Value::Float64(x + y))
            }
            SumKind::Decimal { width, .. } => {
                let x = a.as_i256().ok_or_else(|| sum_type_mismatch(kind))?;
                let y = b.as_i256().ok_or_else(|| sum_type_mismatch(kind))?;
                let sum = x.checked_add(y).ok_or_else(|| {
                    Error::new(
                        ErrorCode::DecimalOverflow,
                        "Decimal overflow during merge summation",
                    )
                })?;
                if !fits_width(sum, width) {
                    return Err(Error::new(
                        ErrorCode::DecimalOverflow,
                        "Decimal overflow during merge summation",
                    ));
                }
                Ok(Value::from_decimal(sum, width))
            }
        },
    }
}

fn sum_type_mismatch(kind: SumKind) -> Error {
    Error::internal(format!(
        "value representation mismatch for merge sum kind {kind:?}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::{I256, U256};

    fn make_buffers(types: &[DataType], rows: &[Vec<Value>]) -> Vec<ColumnBuffer> {
        let mut bufs: Vec<ColumnBuffer> = types.iter().map(ColumnBuffer::new).collect();
        for row in rows {
            for (buf, val) in bufs.iter_mut().zip(row) {
                buf.push(val.clone()).unwrap();
            }
        }
        bufs
    }

    #[test]
    fn replace_mode_version_and_tombstone_retention() {
        let key = Key {
            columns: vec![0],
            names: vec!["k".into()],
            types: vec![DataType::Int64],
            primary_len: 1,
        };
        let mode = ResolvedMergeMode::Replace {
            version: Some(VersionColumn {
                position: 1,
                data_type: DataType::Nullable(std::sync::Arc::new(DataType::UInt64)),
            }),
            delete: Some(DeleteColumn { position: 2 }),
        };
        let types = [
            DataType::Int64,
            DataType::Nullable(std::sync::Arc::new(DataType::UInt64)),
            DataType::UInt8,
            DataType::String,
        ];
        let rows = vec![
            vec![
                Value::Int64(1),
                Value::Null,
                Value::UInt64(0),
                Value::string("null-ver"),
            ],
            vec![
                Value::Int64(1),
                Value::UInt64(10),
                Value::UInt64(0),
                Value::string("v10-old"),
            ],
            vec![
                Value::Int64(1),
                Value::UInt64(5),
                Value::UInt64(0),
                Value::string("v5-stale"),
            ],
            vec![
                Value::Int64(1),
                Value::UInt64(10),
                Value::UInt64(0),
                Value::string("v10-tie-win"),
            ],
            vec![
                Value::Int64(2),
                Value::UInt64(1),
                Value::UInt64(0),
                Value::string("alive"),
            ],
            vec![
                Value::Int64(2),
                Value::UInt64(2),
                Value::UInt64(1),
                Value::string("deleted"),
            ],
            vec![
                Value::Int64(2),
                Value::UInt64(1),
                Value::UInt64(0),
                Value::string("older-ver"),
            ],
        ];
        let bufs = make_buffers(&types, &rows);
        let tracker = MemoryTracker::unlimited();

        // Partial merge keeps tombstones.
        let mut partial = MergeFolder::new(&mode, &key, &[0, 1, 2, 3], false, &tracker);
        let mut out_partial = Vec::new();
        for i in 0..rows.len() {
            if let Some(f) = partial.push_from_buffers(&bufs, i).unwrap() {
                out_partial.push(f);
            }
        }
        if let Some(f) = partial.finish() {
            out_partial.push(f);
        }
        assert_eq!(out_partial.len(), 2);
        assert_eq!(out_partial[0].values[3], Value::string("v10-tie-win"));
        assert!(!out_partial[0].is_tombstone);
        assert_eq!(out_partial[1].values[3], Value::string("deleted"));
        assert!(out_partial[1].is_tombstone);

        // Full merge / FINAL drops tombstones.
        let mut full = MergeFolder::new(&mode, &key, &[0, 1, 2, 3], true, &tracker);
        let mut out_full = Vec::new();
        for i in 0..rows.len() {
            if let Some(f) = full.push_from_buffers(&bufs, i).unwrap() {
                out_full.push(f);
            }
        }
        if let Some(f) = full.finish() {
            out_full.push(f);
        }
        assert_eq!(out_full.len(), 1);
        assert_eq!(out_full[0].values[0], Value::Int64(1));
        assert_eq!(out_full[0].values[3], Value::string("v10-tie-win"));
    }

    #[test]
    fn sum_mode_nulls_wrapping_and_decimal_overflow() {
        assert_eq!(
            add_sum_value(SumKind::Int64, &Value::Null, &Value::Null).unwrap(),
            Value::Null
        );
        assert_eq!(
            add_sum_value(SumKind::Int64, &Value::Null, &Value::Int64(7)).unwrap(),
            Value::Int64(7)
        );
        assert_eq!(
            add_sum_value(SumKind::Int64, &Value::Int64(7), &Value::Null).unwrap(),
            Value::Int64(7)
        );
        assert_eq!(
            add_sum_value(SumKind::UInt8, &Value::UInt64(250), &Value::UInt64(10)).unwrap(),
            Value::UInt64(4)
        );
        assert_eq!(
            add_sum_value(SumKind::Int8, &Value::Int64(120), &Value::Int64(10)).unwrap(),
            Value::Int64(-126)
        );
        assert_eq!(
            add_sum_value(
                SumKind::UInt256,
                &Value::UInt256(Box::new(U256::MAX)),
                &Value::UInt256(Box::new(U256::from_u64(1))),
            )
            .unwrap(),
            Value::UInt256(Box::new(U256::ZERO))
        );
        let dec_kind = SumKind::Decimal {
            precision: 9,
            width: DecimalWidth::W32,
        };
        let err = add_sum_value(
            dec_kind,
            &Value::from_decimal(I256::from_i64(i32::MAX as i64), DecimalWidth::W32),
            &Value::from_decimal(I256::from_i64(1), DecimalWidth::W32),
        )
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::DecimalOverflow);
    }

    #[test]
    fn replace_mode_without_version_and_memory_lifecycle() {
        let key = Key {
            columns: vec![0],
            names: vec!["k".into()],
            types: vec![DataType::Int64],
            primary_len: 1,
        };
        let mode = ResolvedMergeMode::Replace {
            version: None,
            delete: None,
        };
        let types = [DataType::Int64, DataType::String];
        let rows = vec![
            vec![Value::Int64(1), Value::string("first")],
            vec![Value::Int64(1), Value::string("second")],
            vec![Value::Int64(2), Value::string("only")],
        ];
        let bufs = make_buffers(&types, &rows);
        let tracker = MemoryTracker::unlimited();

        let mut folder = MergeFolder::new(&mode, &key, &[0, 1], true, &tracker);
        let mut out = Vec::new();
        for i in 0..rows.len() {
            if let Some(f) = folder.push_from_buffers(&bufs, i).unwrap() {
                out.push(f);
            }
        }
        assert!(tracker.used() > 0, "buffered row should be tracked");
        if let Some(f) = folder.finish() {
            out.push(f);
        }
        assert_eq!(tracker.used(), 0, "reservation must return to 0 on finish");
        assert_eq!(out.len(), 2);
        assert_eq!(
            out[0].values,
            vec![Value::Int64(1), Value::string("second")]
        );
        assert_eq!(out[1].values, vec![Value::Int64(2), Value::string("only")]);

        // Pushing after finish() is rejected by the explicit state machine.
        let err = folder.push_from_buffers(&bufs, 0).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InternalError);
    }

    #[test]
    fn replace_mode_delete_resurrection_and_null_marker() {
        let key = Key {
            columns: vec![0],
            names: vec!["k".into()],
            types: vec![DataType::Int64],
            primary_len: 1,
        };
        let mode = ResolvedMergeMode::Replace {
            version: None,
            delete: Some(DeleteColumn { position: 1 }),
        };
        let types = [
            DataType::Int64,
            DataType::Nullable(std::sync::Arc::new(DataType::UInt8)),
            DataType::String,
        ];
        let rows = vec![
            // Key 1: deleted then resurrected by a newer live row.
            vec![Value::Int64(1), Value::UInt64(1), Value::string("del")],
            vec![Value::Int64(1), Value::UInt64(0), Value::string("revived")],
            // Key 2: live then deleted.
            vec![Value::Int64(2), Value::UInt64(0), Value::string("alive")],
            vec![Value::Int64(2), Value::UInt64(1), Value::string("gone")],
            // Key 3: NULL delete marker counts as live.
            vec![Value::Int64(3), Value::Null, Value::string("null-live")],
        ];
        let bufs = make_buffers(&types, &rows);
        let tracker = MemoryTracker::unlimited();

        let mut folder = MergeFolder::new(&mode, &key, &[0, 1, 2], true, &tracker);
        let mut out = Vec::new();
        for i in 0..rows.len() {
            if let Some(f) = folder.push_from_buffers(&bufs, i).unwrap() {
                out.push(f);
            }
        }
        if let Some(f) = folder.finish() {
            out.push(f);
        }
        assert_eq!(tracker.used(), 0);
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].values[0], Value::Int64(1));
        assert_eq!(out[0].values[2], Value::string("revived"));
        assert!(!out[0].is_tombstone);
        assert_eq!(out[1].values[0], Value::Int64(3));
        assert_eq!(out[1].values[2], Value::string("null-live"));
        assert!(!out[1].is_tombstone);
    }

    #[test]
    fn sum_mode_folder_all_numeric_families_zero_sum_and_latest_payload() {
        let key = Key {
            columns: vec![0],
            names: vec!["k".into()],
            types: vec![DataType::Int64],
            primary_len: 1,
        };
        let dec38_ty = DataType::Decimal {
            precision: 38,
            scale: 6,
        };
        let types = [
            DataType::Int64,                                          // 0: key
            DataType::Nullable(std::sync::Arc::new(DataType::Int64)), // 1: nullable int
            DataType::Int16,                                          // 2: i16
            DataType::Int32,                                          // 3: i32
            DataType::Int128,                                         // 4: i128
            DataType::Int256,                                         // 5: i256
            DataType::UInt16,                                         // 6: u16
            DataType::UInt32,                                         // 7: u32
            DataType::UInt64,                                         // 8: u64
            DataType::UInt128,                                        // 9: u128
            DataType::Float16,                                        // 10: f16
            DataType::BFloat16,                                       // 11: bf16
            DataType::Float32,                                        // 12: f32
            DataType::Float64,                                        // 13: f64
            dec38_ty.clone(),                                         // 14: dec38
            DataType::String,                                         // 15: non-sum payload
        ];
        let sum_columns: Vec<SumColumn> = (1..=14)
            .map(|pos| SumColumn {
                position: pos,
                data_type: types[pos].clone(),
                kind: SumKind::from_type(&types[pos]).unwrap(),
            })
            .collect();
        let mode = ResolvedMergeMode::Sum { sum_columns };
        let rows = vec![
            // Key 1: positive + negative sums to 0 (must still be kept); NULL + 5 = 5.
            vec![
                Value::Int64(1),
                Value::Null,
                Value::Int64(10),
                Value::Int64(100),
                Value::from_i128(1000),
                Value::Int256(Box::new(I256::from_i64(2000))),
                Value::UInt64(3),
                Value::UInt64(4),
                Value::UInt64(5),
                Value::from_u128(6),
                Value::Float64(1.5),
                Value::Float64(2.0),
                Value::Float64(0.25),
                Value::Float64(1.25),
                Value::from_decimal(I256::from_i64(1_500_000), DecimalWidth::W128),
                Value::string("old-label"),
            ],
            vec![
                Value::Int64(1),
                Value::Int64(5),
                Value::Int64(-10),
                Value::Int64(-100),
                Value::from_i128(-1000),
                Value::Int256(Box::new(I256::from_i64(-2000))),
                Value::UInt64(7),
                Value::UInt64(6),
                Value::UInt64(5),
                Value::from_u128(4),
                Value::Float64(2.5),
                Value::Float64(3.0),
                Value::Float64(0.75),
                Value::Float64(2.75),
                Value::from_decimal(I256::from_i64(2_500_000), DecimalWidth::W128),
                Value::string("new-label"),
            ],
            // Key 2: NULL + NULL = NULL.
            vec![
                Value::Int64(2),
                Value::Null,
                Value::Int64(1),
                Value::Int64(1),
                Value::from_i128(1),
                Value::Int256(Box::new(I256::from_i64(1))),
                Value::UInt64(1),
                Value::UInt64(1),
                Value::UInt64(1),
                Value::from_u128(1),
                Value::Float64(0.0),
                Value::Float64(0.0),
                Value::Float64(0.0),
                Value::Float64(0.0),
                Value::from_decimal(I256::from_i64(0), DecimalWidth::W128),
                Value::string("k2-a"),
            ],
            vec![
                Value::Int64(2),
                Value::Null,
                Value::Int64(2),
                Value::Int64(2),
                Value::from_i128(2),
                Value::Int256(Box::new(I256::from_i64(2))),
                Value::UInt64(2),
                Value::UInt64(2),
                Value::UInt64(2),
                Value::from_u128(2),
                Value::Float64(0.0),
                Value::Float64(0.0),
                Value::Float64(0.0),
                Value::Float64(0.0),
                Value::from_decimal(I256::from_i64(0), DecimalWidth::W128),
                Value::string("k2-b"),
            ],
        ];
        let bufs = make_buffers(&types, &rows);
        let tracker = MemoryTracker::unlimited();
        let layout: Vec<usize> = (0..types.len()).collect();

        let mut folder = MergeFolder::new(&mode, &key, &layout, true, &tracker);
        let mut out = Vec::new();
        for i in 0..rows.len() {
            if let Some(f) = folder.push_from_buffers(&bufs, i).unwrap() {
                out.push(f);
            }
        }
        if let Some(f) = folder.finish() {
            out.push(f);
        }
        assert_eq!(tracker.used(), 0);
        assert_eq!(out.len(), 2);

        let r1 = &out[0].values;
        assert_eq!(r1[0], Value::Int64(1));
        assert_eq!(r1[1], Value::Int64(5));
        assert_eq!(r1[2], Value::Int64(0));
        assert_eq!(r1[3], Value::Int64(0));
        assert_eq!(r1[4], Value::from_i128(0));
        assert_eq!(r1[5], Value::Int256(Box::new(I256::from_i64(0))));
        assert_eq!(r1[6], Value::UInt64(10));
        assert_eq!(r1[7], Value::UInt64(10));
        assert_eq!(r1[8], Value::UInt64(10));
        assert_eq!(r1[9], Value::from_u128(10));
        assert_eq!(r1[10], Value::Float64(4.0));
        assert_eq!(r1[11], Value::Float64(5.0));
        assert_eq!(r1[12], Value::Float64(1.0));
        assert_eq!(r1[13], Value::Float64(4.0));
        assert_eq!(
            r1[14],
            Value::from_decimal(I256::from_i64(4_000_000), DecimalWidth::W128)
        );
        assert_eq!(r1[15], Value::string("new-label"));

        let r2 = &out[1].values;
        assert_eq!(r2[0], Value::Int64(2));
        assert_eq!(r2[1], Value::Null);
        assert_eq!(r2[15], Value::string("k2-b"));
    }
}
