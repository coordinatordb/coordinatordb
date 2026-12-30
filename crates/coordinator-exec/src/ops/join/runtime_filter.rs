/*!
 * Join-side producer helper for building and publishing runtime Bloom + Min/Max filters.
 *
 * Enforces the safety contract between hash-join build operators and probe-side scans:
 * - Never publishes a filter built from the wrong side when an executor dynamically swaps
 *   build and probe inputs (`swapped == true` always bypasses all planned producers).
 * - Respects `enable_runtime_bloom_filters`, `runtime_filter_max_bytes`, and `MemoryTracker`.
 * - Bypasses floating-point filters when build keys contain `NaN` in executors that match
 *   `NaN` by bitwise equality, guaranteeing zero false negatives.
 * - Uses RAII `Drop` to bypass any unpublished filters if a build aborts with an error or
 *   cancellation before reaching [`JoinRuntimeFilters::publish`].
 */

use std::sync::Arc;

use coordinator_columns::{CodesView, Column, ColumnView, RowSelection};
use coordinator_plan::RuntimeFilterProducer;
use coordinator_storage::{RuntimeFilter, RuntimeFilterBuilder};
use coordinator_types::{Collation, DataType, Value, bf16_to_f32, f16_to_f64};

use crate::profile::ProfileNode;
use crate::runtime::{Runtime, RuntimeFilterRegistry};

struct ProducerEntry {
    id: u32,
    build_key_index: usize,
    key_type: DataType,
    is_float: bool,
    is_signed: bool,
    builder: Option<RuntimeFilterBuilder>,
}

/**
 * RAII accumulator for all [`RuntimeFilterProducer`]s attached to one hash join operator.
 *
 * Feed build-side keys while constructing the hash table, then call [`Self::publish`]
 * strictly before opening or scanning the probe side. Dropping without publishing
 * automatically bypasses every managed filter ID.
 */
pub(super) struct JoinRuntimeFilters {
    registry: Arc<RuntimeFilterRegistry>,
    entries: Vec<ProducerEntry>,
    profile_node: Option<Arc<ProfileNode>>,
    published: bool,
}

impl JoinRuntimeFilters {
    /** Immediately mark every planned producer as `Bypassed` in `rt.runtime_filters()`. */
    pub(super) fn bypass_all(rt: &Runtime, producers: &[RuntimeFilterProducer]) {
        if producers.is_empty() {
            return;
        }
        let registry = rt.runtime_filters();
        let profile_node = rt.profiler().and_then(|p| p.current_node());
        for producer in producers {
            registry.bypass(producer.id.0, producer.key_type.clone());
            if let Some(node) = &profile_node {
                node.set_runtime_filter_note(
                    producer.id.0,
                    format!("RuntimeFilter #{}: bypassed", producer.id.0),
                );
            }
        }
    }

    /**
     * Start building runtime filters for `producers` on a hash join build side.
     *
     * When `swapped` is `true` (the executor reversed build and probe sides relative to the
     * planner), or when runtime filters are disabled (`!enable_runtime_bloom_filters` or
     * `runtime_filter_max_bytes == 0`), immediately bypasses all `producers` and returns an
     * inert accumulator so zero false negatives can ever occur.
     */
    pub(super) fn start(
        producers: &[RuntimeFilterProducer],
        rt: &Runtime,
        swapped: bool,
        expected_keys: Option<usize>,
    ) -> Self {
        let registry = Arc::clone(rt.runtime_filters());
        if producers.is_empty() {
            return Self {
                registry,
                entries: Vec::new(),
                profile_node: None,
                published: true,
            };
        }
        let settings = rt.query_settings();
        if swapped
            || !settings.enable_runtime_bloom_filters
            || settings.runtime_filter_max_bytes == 0
        {
            Self::bypass_all(rt, producers);
            return Self {
                registry,
                entries: Vec::new(),
                profile_node: None,
                published: true,
            };
        }
        let profile_node = rt.profiler().and_then(|p| p.current_node());
        let max_bytes = usize::try_from(settings.runtime_filter_max_bytes).unwrap_or(usize::MAX);
        let memory = rt.memory();
        let mut entries = Vec::with_capacity(producers.len());
        for producer in producers {
            let is_float = is_float_key_type(&producer.key_type);
            let is_signed = is_signed_key_type(&producer.key_type);
            let builder = if producer.key_collation != Collation::Binary {
                None
            } else if let Some(est) = expected_keys {
                Some(RuntimeFilterBuilder::with_expected_keys(
                    producer.key_type.clone(),
                    est,
                    max_bytes,
                    memory,
                ))
            } else {
                Some(RuntimeFilterBuilder::new(
                    producer.key_type.clone(),
                    max_bytes,
                    memory,
                ))
            };
            entries.push(ProducerEntry {
                id: producer.id.0,
                build_key_index: producer.build_key_index,
                key_type: producer.key_type.clone(),
                is_float,
                is_signed,
                builder,
            });
        }
        Self {
            registry,
            entries,
            profile_node,
            published: false,
        }
    }

    /** Whether at least one producer is actively accumulating keys. */
    #[inline]
    pub(super) fn is_active(&self) -> bool {
        !self.entries.is_empty()
    }

    /**
     * Feed evaluated build key columns (indexed by `build_key_index`) from one build block.
     *
     * Pass `bypass_on_nan = true` when the join operator compares floating-point keys by
     * bitwise identity (so `NaN` can match `NaN` in that join).
     */
    pub(super) fn insert_columns(&mut self, key_columns: &[Column], bypass_on_nan: bool) {
        for entry in &mut self.entries {
            let Some(builder) = entry.builder.as_mut() else {
                continue;
            };
            let Some(col) = key_columns.get(entry.build_key_index) else {
                entry.builder = None;
                continue;
            };
            if bypass_on_nan && entry.is_float && column_has_nan(col) {
                entry.builder = None;
                continue;
            }
            builder.insert_column(col);
        }
    }

    /** Feed one build key column for all producers targeting `key_index`. */
    pub(super) fn insert_single_column(
        &mut self,
        key_index: usize,
        col: &Column,
        bypass_on_nan: bool,
    ) {
        for entry in &mut self.entries {
            if entry.build_key_index != key_index {
                continue;
            }
            let Some(builder) = entry.builder.as_mut() else {
                continue;
            };
            if bypass_on_nan && entry.is_float && column_has_nan(col) {
                entry.builder = None;
                continue;
            }
            builder.insert_column(col);
        }
    }

    /** Feed one build row's evaluated join key values (for row-mode [`HashJoinCursor`]). */
    pub(super) fn insert_values(&mut self, values: &[Value], bypass_on_nan: bool) {
        for entry in &mut self.entries {
            let Some(builder) = entry.builder.as_mut() else {
                continue;
            };
            let Some(val) = values.get(entry.build_key_index) else {
                entry.builder = None;
                continue;
            };
            if bypass_on_nan && entry.is_float && matches!(val, Value::Float64(f) if f.is_nan()) {
                entry.builder = None;
                continue;
            }
            builder.insert_value(val);
        }
    }

    /**
     * Feed one raw 64-bit integer join key (as produced by `integer_value`, sign-extended
     * into `u64` for signed integer types) for all producers targeting `key_index`.
     */
    #[inline]
    pub(super) fn insert_int_bits(&mut self, key_index: usize, raw_bits: u64) {
        for entry in &mut self.entries {
            if entry.build_key_index != key_index {
                continue;
            }
            let Some(builder) = entry.builder.as_mut() else {
                continue;
            };
            if entry.is_signed {
                builder.insert_i64(raw_bits as i64);
            } else {
                builder.insert_u64(raw_bits);
            }
        }
    }

    /**
     * Finalize every builder and publish (`Ready` or `Bypassed`) into the statement's
     * [`RuntimeFilterRegistry`]. Must be called strictly before opening the probe side.
     */
    pub(super) fn publish(mut self) {
        self.published = true;
        for entry in self.entries.drain(..) {
            match entry.builder {
                Some(builder) => {
                    let filter = builder.build(entry.id);
                    if let Some(node) = &self.profile_node {
                        node.set_runtime_filter_note(
                            entry.id,
                            format_runtime_filter_summary(&filter),
                        );
                    }
                    self.registry.publish(Arc::new(filter));
                }
                None => {
                    if let Some(node) = &self.profile_node {
                        node.set_runtime_filter_note(
                            entry.id,
                            format!("RuntimeFilter #{}: bypassed", entry.id),
                        );
                    }
                    self.registry.bypass(entry.id, entry.key_type);
                }
            }
        }
    }
}

impl Drop for JoinRuntimeFilters {
    fn drop(&mut self) {
        if self.published {
            return;
        }
        for entry in self.entries.drain(..) {
            if let Some(node) = &self.profile_node {
                node.set_runtime_filter_note(
                    entry.id,
                    format!("RuntimeFilter #{}: bypassed", entry.id),
                );
            }
            self.registry.bypass(entry.id, entry.key_type);
        }
    }
}

fn format_runtime_filter_summary(filter: &RuntimeFilter) -> String {
    let id = filter.id();
    let Some(data) = filter.data() else {
        return format!("RuntimeFilter #{id}: bypassed");
    };
    let keys = data.distinct_count();
    if let Some(bloom) = data.bloom() {
        format!(
            "RuntimeFilter #{id}: {keys} keys ({} Bloom)",
            format_compact_bytes(bloom.byte_size() as u64)
        )
    } else if data.small_set().is_some() {
        format!("RuntimeFilter #{id}: {keys} keys (exact set)")
    } else {
        format!("RuntimeFilter #{id}: {keys} keys (min/max)")
    }
}

fn format_compact_bytes(bytes: u64) -> String {
    const KIB: u64 = 1024;
    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * 1024 * 1024;
    if bytes >= GIB {
        if bytes.is_multiple_of(GIB) {
            format!("{} GiB", bytes / GIB)
        } else {
            format!("{:.2} GiB", bytes as f64 / GIB as f64)
        }
    } else if bytes >= MIB {
        if bytes.is_multiple_of(MIB) {
            format!("{} MiB", bytes / MIB)
        } else {
            format!("{:.2} MiB", bytes as f64 / MIB as f64)
        }
    } else if bytes >= KIB {
        if bytes.is_multiple_of(KIB) {
            format!("{} KiB", bytes / KIB)
        } else {
            format!("{:.2} KiB", bytes as f64 / KIB as f64)
        }
    } else {
        format!("{bytes} B")
    }
}

fn unwrap_key_type(mut ty: &DataType) -> &DataType {
    loop {
        match ty {
            DataType::LowCardinality(inner) | DataType::Nullable(inner) => ty = inner,
            DataType::SimpleAggregateFunction(sig) => {
                let Some(first) = sig.args.first() else {
                    return ty;
                };
                ty = first;
            }
            _ => return ty,
        }
    }
}

fn is_float_key_type(ty: &DataType) -> bool {
    matches!(
        unwrap_key_type(ty),
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64
    )
}

fn is_signed_key_type(ty: &DataType) -> bool {
    matches!(
        unwrap_key_type(ty),
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::DateTime64(..)
            | DataType::Time
            | DataType::Time64(_)
            | DataType::Interval(_)
            | DataType::Enum8(_)
            | DataType::Enum16(_)
    ) || matches!(unwrap_key_type(ty), DataType::Decimal { precision, .. } if *precision <= 18)
}

/** Return `true` if any visible non-null row in `col` holds a floating-point `NaN`. */
fn column_has_nan(col: &Column) -> bool {
    if col.is_empty() {
        return false;
    }
    match col {
        Column::Constant { value, .. } => matches!(value, Value::Float64(f) if f.is_nan()),
        Column::Buffer { values, selection } => {
            let view = values.view();
            let nulls = view.nulls;
            let n = col.len();
            let any_visible = |pred: &dyn Fn(usize) -> bool| -> bool {
                match selection {
                    RowSelection::All => {
                        if let Some(nulls) = nulls {
                            (0..n).any(|r| nulls[r] == 0 && pred(r))
                        } else {
                            (0..n).any(pred)
                        }
                    }
                    RowSelection::Range { start, end } => {
                        let s = *start as usize;
                        let e = *end as usize;
                        if let Some(nulls) = nulls {
                            (s..e).any(|r| nulls[r] == 0 && pred(r))
                        } else {
                            (s..e).any(pred)
                        }
                    }
                    RowSelection::Indices(indices) => {
                        if let Some(nulls) = nulls {
                            indices
                                .iter()
                                .any(|&r| nulls[r as usize] == 0 && pred(r as usize))
                        } else {
                            indices.iter().any(|&r| pred(r as usize))
                        }
                    }
                }
            };
            match &view.values {
                ColumnView::Float64(vals) => any_visible(&|r| vals[r].is_nan()),
                ColumnView::Float32(vals) => any_visible(&|r| vals[r].is_nan()),
                ColumnView::Fixed { ty, width, bytes } if *width == 2 => match ty {
                    DataType::Float16 => any_visible(&|r| {
                        let bits = u16::from_le_bytes([bytes[r * 2], bytes[r * 2 + 1]]);
                        f16_to_f64(bits).is_nan()
                    }),
                    DataType::BFloat16 => any_visible(&|r| {
                        let bits = u16::from_le_bytes([bytes[r * 2], bytes[r * 2 + 1]]);
                        bf16_to_f32(bits).is_nan()
                    }),
                    _ => false,
                },
                ColumnView::Dictionary {
                    keys,
                    codes,
                    nullable,
                } => {
                    let start = usize::from(*nullable);
                    let key_is_nan: Box<dyn Fn(usize) -> bool> = match keys.as_ref() {
                        ColumnView::Float64(vals) => Box::new(|k| k >= start && vals[k].is_nan()),
                        ColumnView::Float32(vals) => Box::new(|k| k >= start && vals[k].is_nan()),
                        ColumnView::Fixed { ty, width, bytes } if *width == 2 => match ty {
                            DataType::Float16 => Box::new(move |k| {
                                k >= start && {
                                    let bits = u16::from_le_bytes([bytes[k * 2], bytes[k * 2 + 1]]);
                                    f16_to_f64(bits).is_nan()
                                }
                            }),
                            DataType::BFloat16 => Box::new(move |k| {
                                k >= start && {
                                    let bits = u16::from_le_bytes([bytes[k * 2], bytes[k * 2 + 1]]);
                                    bf16_to_f32(bits).is_nan()
                                }
                            }),
                            _ => return false,
                        },
                        ColumnView::Values(vals) => Box::new(|k| {
                            k >= start && matches!(vals[k], Value::Float64(f) if f.is_nan())
                        }),
                        _ => return false,
                    };
                    match codes {
                        CodesView::U8(c) => any_visible(&|r| key_is_nan(c[r] as usize)),
                        CodesView::U16(c) => any_visible(&|r| key_is_nan(c[r] as usize)),
                        CodesView::U32(c) => any_visible(&|r| key_is_nan(c[r] as usize)),
                        CodesView::U64(c) => any_visible(&|r| key_is_nan(c[r] as usize)),
                    }
                }
                ColumnView::Values(vals) => {
                    any_visible(&|r| matches!(vals[r], Value::Float64(f) if f.is_nan()))
                }
                _ => false,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_columns::ColumnBuffer;

    #[test]
    fn column_has_nan_detects_low_cardinality_float16_and_bfloat16_nans() {
        for elem in [DataType::Float16, DataType::BFloat16] {
            let lc = DataType::LowCardinality(Arc::new(elem.clone()));
            let mut clean = ColumnBuffer::new(&lc);
            clean.push(Value::Float64(1.5)).unwrap();
            clean.push(Value::Float64(-2.0)).unwrap();
            assert!(!column_has_nan(&Column::new(Arc::new(clean))));

            let mut with_nan = ColumnBuffer::new(&lc);
            with_nan.push(Value::Float64(1.5)).unwrap();
            with_nan.push(Value::Float64(f64::NAN)).unwrap();
            assert!(
                column_has_nan(&Column::new(Arc::new(with_nan))),
                "LowCardinality({elem}) NaN must be detected so bitwise hash joins bypass runtime filters"
            );

            let lc_null = DataType::LowCardinality(Arc::new(DataType::Nullable(Arc::new(elem))));
            let mut only_null = ColumnBuffer::new(&lc_null);
            only_null.push(Value::Null).unwrap();
            only_null.push(Value::Float64(3.0)).unwrap();
            assert!(!column_has_nan(&Column::new(Arc::new(only_null))));

            let mut null_and_nan = ColumnBuffer::new(&lc_null);
            null_and_nan.push(Value::Null).unwrap();
            null_and_nan.push(Value::Float64(f64::NAN)).unwrap();
            assert!(column_has_nan(&Column::new(Arc::new(null_and_nan))));
        }
    }
}
