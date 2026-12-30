/*! Build-side materialization and indexing for `DirectJoinAggregate`. */

use hashbrown::HashMap;
use hashbrown::hash_map::Entry;
use std::collections::BTreeSet;
use std::mem::size_of;
use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView, RowSelection};
use coordinator_expr::EvalExpr;
use coordinator_plan::{JoinStrategy, JoinType, PlanNode};
use coordinator_types::{Collation, DataType, Result, Row, Value};

use crate::context::EvalCtx;
use crate::memory::{Reservation, row_bytes};
use crate::runtime::Runtime;

use super::direct_agg::{
    DirectGroupMode, DirectIndex, DirectJoinAggregate, DirectJoinTable, DirectStringKey,
    canon_f64_bits, column_f64_bits, direct_short_string_key, eval_group_columns,
    parse_canonical_uint,
};
use super::direct_probe::promote_nullable_columns;
use super::index::integer_value;
use super::runtime_filter::JoinRuntimeFilters;
use super::{NO_OUTER, is_direct_parallel_scan, scan_table_rows};

impl<'e> DirectJoinAggregate<'e> {
    pub(super) fn build(&mut self, rt: &mut Runtime) -> Result<Arc<DirectJoinTable>> {
        if self.swapped || self.formatted_uint_key.is_some() {
            JoinRuntimeFilters::bypass_all(rt, &self.join.runtime_filters);
        }
        if let Some(built) = self.try_build_star_join(rt)? {
            self.right = None;
            return Ok(built);
        }
        if let Some(built) = self.try_build_parallel_scan(rt)? {
            self.right = None;
            return Ok(built);
        }
        let mut rf_builders = JoinRuntimeFilters::start(
            &self.join.runtime_filters,
            rt,
            self.swapped || self.formatted_uint_key.is_some(),
            None,
        );
        let rf_right_cols: Vec<Option<usize>> = if rf_builders.is_active()
            && let JoinStrategy::Hash { right_keys, .. } = &self.join.strategy
        {
            right_keys
                .iter()
                .map(|expr| match expr {
                    EvalExpr::Column(c) => Some(*c),
                    _ => None,
                })
                .collect()
        } else {
            Vec::new()
        };
        let mut right = self.right.take().expect("right input present");
        let table = self.table.as_mut().expect("join table present");
        table.deadline = rt.deadline();
        let mut held = Reservation::batched(rt.memory());
        let payload_schema = right.schema();
        let mut payload = Vec::new();
        let mut payload_bytes = 0;
        let mut rows_read = 0usize;
        let mut indexed_rows = 0usize;
        let mut first_key = 0u64;
        let mut tail = Vec::new();
        let is_text_int_key = self.right_text_key.is_some();
        let is_float_int_key = self.right_float_key.is_some();
        let is_string_key = !is_text_int_key
            && !is_float_int_key
            && matches!(table.key_type, DataType::String | DataType::FixedString(_));
        let mut string_keys: Vec<DirectStringKey> = Vec::new();
        let mut string_key_bytes: u64 = 0;
        let mut ti_short_labels: HashMap<u128, u32> = HashMap::new();
        let mut ti_long_labels: HashMap<Box<[u8]>, u32> = HashMap::new();
        let mut ti_next_label: u32 = 0;
        let mut ti_keys: Vec<(u32, u64)> = Vec::new();
        let mut ti_max_int: u64 = 0;
        let mut fi_keys: Vec<(u64, u64)> = Vec::new();
        let mut fi_min_int: u64 = u64::MAX;
        let mut fi_max_int: u64 = 0;
        let right_group_refs: Vec<usize> = if table.preserve_probe && !self.right_groups.is_empty()
        {
            let mut refs = BTreeSet::new();
            for (expr, _) in &self.right_groups {
                for r in coordinator_expr::column_refs(expr) {
                    refs.insert(r);
                }
            }
            refs.into_iter().collect()
        } else {
            Vec::new()
        };
        let mut observed_build_schema = payload_schema.clone();
        while let Some(block) = right.next_block(rt)? {
            rt.check_deadline()?;
            if observed_build_schema.is_none() {
                observed_build_schema = Some(Arc::clone(block.schema()));
            }
            if rf_builders.is_active() {
                for (key_idx, col_opt) in rf_right_cols.iter().enumerate() {
                    if let Some(col_idx) = col_opt {
                        rf_builders.insert_single_column(key_idx, block.column(*col_idx)?, false);
                    }
                }
            }
            let keys = block.column(self.right_key)?;
            let group_ids = if self.right_groups.is_empty() {
                Vec::new()
            } else {
                let mut eval_ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: NO_OUTER,
                };
                let promoted = if table.preserve_probe && !right_group_refs.is_empty() {
                    promote_nullable_columns(&block, &right_group_refs)?
                } else {
                    None
                };
                let group_input = promoted.as_ref().unwrap_or(&block);
                let groups = eval_group_columns(&self.right_groups, group_input, &mut eval_ctx)?;
                let batch = self
                    .dictionary_index
                    .as_mut()
                    .expect("right group dictionary index present")
                    .intern_block(&groups, table.dictionary.len(), &mut held)?;
                for row in batch.created {
                    let values = groups
                        .iter()
                        .map(|c| c.value(row))
                        .collect::<Result<Row>>()?;
                    held.grow(row_bytes(&values))?;
                    table.dictionary.push(values);
                }
                batch.ids
            };
            let text_col_opt = self.right_text_key.map(|c| block.column(c)).transpose()?;
            let float_col_opt = self.right_float_key.map(|c| block.column(c)).transpose()?;
            let valid = if keys.data_type().holds_null()
                || text_col_opt.is_some_and(|c| c.data_type().holds_null())
                || float_col_opt.is_some_and(|c| c.data_type().holds_null())
            {
                (0..block.rows())
                    .filter(|&r| {
                        !keys.is_null(r)
                            && text_col_opt.is_none_or(|c| !c.is_null(r))
                            && float_col_opt.is_none_or(|c| !c.is_null(r))
                    })
                    .count()
            } else {
                block.rows()
            };
            // Non-null keys retain their input row number in the payload.
            let map_positions = !self.right_args.is_empty()
                && (self.formatted_uint_key.is_some()
                    || self.right_float_key.is_some()
                    || keys.data_type().holds_null()
                    || text_col_opt.is_some_and(|c| c.data_type().holds_null()));
            if !self.right_args.is_empty() && !map_positions && block.rows() != 0 {
                u32::try_from(rows_read + block.rows() - 1).map_err(|_| {
                    coordinator_types::Error::internal("join build row exceeds block address space")
                })?;
            }
            let row_bytes = (usize::from(!group_ids.is_empty()) + usize::from(map_positions))
                * size_of::<u32>();
            held.grow((valid * row_bytes) as u64)?;
            if let Some(float_col) = float_col_opt {
                let int_native = keys.buffer().and_then(|(buffer, selection)| {
                    let view = buffer.view();
                    match view.values {
                        ColumnView::UInt64(values) if view.nulls.is_none() => {
                            Some((values, selection))
                        }
                        _ => None,
                    }
                });
                let float_native = float_col.buffer().and_then(|(buffer, selection)| {
                    let view = buffer.view();
                    match view.values {
                        ColumnView::Float64(values) if view.nulls.is_none() => {
                            Some((values, selection))
                        }
                        _ => None,
                    }
                });
                fi_keys.reserve(valid);
                held.grow((valid * size_of::<(u64, u64)>()) as u64)?;
                for row in 0..block.rows() {
                    if row % 256 == 0 {
                        rt.check_deadline()?;
                    }
                    let int_val = match int_native {
                        Some((values, selection)) => Some(values[selection.source_row(row)]),
                        None => integer_value(keys, row)?,
                    };
                    let float_bits = match float_native {
                        Some((values, selection)) => {
                            canon_f64_bits(values[selection.source_row(row)])
                        }
                        None => column_f64_bits(float_col, row)?,
                    };
                    let (Some(int_key), Some(fbits)) = (int_val, float_bits) else {
                        if table.preserve_build && !group_ids.is_empty() {
                            table.always_unmatched_groups.push(group_ids[row]);
                        }
                        continue;
                    };
                    fi_min_int = fi_min_int.min(int_key);
                    fi_max_int = fi_max_int.max(int_key);
                    fi_keys.push((int_key, fbits));
                    table.range = Some((fi_min_int, fi_max_int));
                    if !group_ids.is_empty() {
                        table.row_groups.push(group_ids[row]);
                    }
                    if map_positions {
                        let position = u32::try_from(rows_read + row).map_err(|_| {
                            coordinator_types::Error::internal(
                                "join build row exceeds block address space",
                            )
                        })?;
                        table.right_positions.push(position);
                    }
                    indexed_rows += 1;
                }
            } else if let Some(text_col) = text_col_opt {
                let read_text = text_col.string_reader();
                let text_nullable = text_col.data_type().holds_null();
                let int_native = keys.buffer().and_then(|(buffer, selection)| {
                    let view = buffer.view();
                    match view.values {
                        ColumnView::UInt64(values) if view.nulls.is_none() => {
                            Some((values, selection))
                        }
                        _ => None,
                    }
                });
                ti_keys.reserve(valid);
                held.grow((valid * size_of::<(u32, u64)>()) as u64)?;
                for row in 0..block.rows() {
                    if row % 256 == 0 {
                        rt.check_deadline()?;
                    }
                    let int_val = match int_native {
                        Some((values, selection)) => Some(values[selection.source_row(row)]),
                        None => integer_value(keys, row)?,
                    };
                    let text_val = if text_nullable && text_col.is_null(row) {
                        None
                    } else {
                        read_text(row)
                    };
                    let (Some(int_key), Some(bytes)) = (int_val, text_val) else {
                        if table.preserve_build && !group_ids.is_empty() {
                            table.always_unmatched_groups.push(group_ids[row]);
                        }
                        continue;
                    };
                    let label_id = if let Some(k) = direct_short_string_key(bytes) {
                        if let Some(&id) = ti_short_labels.get(&k) {
                            id
                        } else {
                            let id = ti_next_label;
                            ti_next_label += 1;
                            held.grow((size_of::<(u128, u32)>() + 1) as u64)?;
                            ti_short_labels.insert(k, id);
                            id
                        }
                    } else if let Some(&id) = ti_long_labels.get(bytes) {
                        id
                    } else {
                        let id = ti_next_label;
                        ti_next_label += 1;
                        held.grow((bytes.len() + size_of::<(Box<[u8]>, u32)>() + 1) as u64)?;
                        ti_long_labels.insert(Box::from(bytes), id);
                        id
                    };
                    ti_max_int = ti_max_int.max(int_key);
                    ti_keys.push((label_id, int_key));
                    table.range = Some((0, 0));
                    if !group_ids.is_empty() {
                        table.row_groups.push(group_ids[row]);
                    }
                    if map_positions {
                        let position = u32::try_from(rows_read + row).map_err(|_| {
                            coordinator_types::Error::internal(
                                "join build row exceeds block address space",
                            )
                        })?;
                        table.right_positions.push(position);
                    }
                    indexed_rows += 1;
                }
            } else if is_string_key {
                let read = keys.string_reader();
                let nullable = keys.data_type().holds_null();
                string_keys.reserve(valid);
                for row in 0..block.rows() {
                    if row % 256 == 0 {
                        rt.check_deadline()?;
                    }
                    let slice = if nullable && keys.is_null(row) {
                        None
                    } else {
                        read(row)
                    };
                    let Some(bytes) = slice else {
                        if table.preserve_build && !group_ids.is_empty() {
                            table.always_unmatched_groups.push(group_ids[row]);
                        }
                        continue;
                    };
                    let key_entry = match direct_short_string_key(bytes) {
                        Some(k) => {
                            let b = size_of::<DirectStringKey>() as u64;
                            held.grow(b)?;
                            string_key_bytes += b;
                            DirectStringKey::Short(k)
                        }
                        None => {
                            let b = (size_of::<DirectStringKey>() + bytes.len()) as u64;
                            held.grow(b)?;
                            string_key_bytes += b;
                            DirectStringKey::Long(Box::from(bytes))
                        }
                    };
                    string_keys.push(key_entry);
                    table.range = Some((0, 0));
                    if !group_ids.is_empty() {
                        table.row_groups.push(group_ids[row]);
                    }
                    if map_positions {
                        let position = u32::try_from(rows_read + row).map_err(|_| {
                            coordinator_types::Error::internal(
                                "join build row exceeds block address space",
                            )
                        })?;
                        table.right_positions.push(position);
                    }
                    indexed_rows += 1;
                }
            } else {
                let formatted_read = self
                    .formatted_uint_key
                    .as_ref()
                    .map(|fmt| (fmt, keys.string_reader(), keys.data_type().holds_null()));
                let native = formatted_read
                    .is_none()
                    .then(|| {
                        keys.buffer().and_then(|(buffer, selection)| {
                            let view = buffer.view();
                            match view.values {
                                ColumnView::UInt64(values) if view.nulls.is_none() => {
                                    Some((values, selection))
                                }
                                _ => None,
                            }
                        })
                    })
                    .flatten();
                let mut tail_charged = false;
                let mut remaining = valid;
                for row in 0..block.rows() {
                    if row % 256 == 0 {
                        rt.check_deadline()?;
                    }
                    let key = if let Some((fmt, ref read, nullable)) = formatted_read {
                        let slice = if nullable && keys.is_null(row) {
                            None
                        } else {
                            read(row)
                        };
                        match slice.and_then(|b| {
                            parse_canonical_uint(b, &fmt.prefix, &fmt.suffix, fmt.max_val)
                        }) {
                            Some(key) => key,
                            None => {
                                remaining = remaining.saturating_sub(1);
                                if table.preserve_build && !group_ids.is_empty() {
                                    table.always_unmatched_groups.push(group_ids[row]);
                                }
                                continue;
                            }
                        }
                    } else {
                        match native {
                            Some((values, selection)) => values[selection.source_row(row)],
                            None => match integer_value(keys, row)? {
                                Some(key) => key,
                                None => {
                                    if table.preserve_build && !group_ids.is_empty() {
                                        table.always_unmatched_groups.push(group_ids[row]);
                                    }
                                    continue;
                                }
                            },
                        }
                    };
                    let position = indexed_rows;
                    if position == 0 {
                        first_key = key;
                    }
                    if !tail.is_empty() || first_key.checked_add(position as u64) != Some(key) {
                        if !tail_charged {
                            held.grow((remaining * size_of::<u64>()) as u64)?;
                            tail_charged = true;
                        }
                        tail.push(key);
                    }
                    remaining -= 1;
                    table.range = Some(match table.range {
                        Some((min, max)) => (min.min(key), max.max(key)),
                        None => (key, key),
                    });
                    if !group_ids.is_empty() {
                        table.row_groups.push(group_ids[row]);
                    }
                    if map_positions {
                        let position = u32::try_from(rows_read + row).map_err(|_| {
                            coordinator_types::Error::internal(
                                "join build row exceeds block address space",
                            )
                        })?;
                        table.right_positions.push(position);
                    }
                    indexed_rows += 1;
                }
            }
            if !self.right_args.is_empty() {
                rows_read += block.rows();
                let columns = block
                    .columns()
                    .iter()
                    .enumerate()
                    .map(|(i, column)| {
                        if self.right_args.contains(&i) {
                            column.clone()
                        } else {
                            None
                        }
                    })
                    .collect();
                let block = block.project(Arc::clone(block.schema()), columns)?;
                let bytes = block.allocated_bytes();
                held.grow(bytes)?;
                payload_bytes += bytes;
                payload.push(block);
            }
        }
        if let Some(schema) = payload_schema
            && !payload.is_empty()
        {
            let block = crate::ops::block::concatenate_blocks(payload, schema)?;
            held.shrink(payload_bytes);
            held.grow(block.allocated_bytes())?;
            table.right_payload = Some(block);
        }
        if is_float_int_key {
            let rows = indexed_rows;
            let fi_bytes = (fi_keys.len() * size_of::<(u64, u64)>()) as u64;
            let mut dense_base = 0u64;
            let mut dense_unique: Vec<(u64, usize)> = Vec::new();
            let mut heads: HashMap<(u64, u64), usize> = HashMap::new();
            let try_dense = rows > 0 && fi_max_int >= fi_min_int && {
                let span = fi_max_int - fi_min_int;
                span < 262_144 && span <= (rows as u64).saturating_mul(8) + 1024
            };
            let mut all_unique = false;
            if try_dense {
                let len = (fi_max_int - fi_min_int) as usize + 1;
                dense_base = fi_min_int;
                let bytes = (len * size_of::<(u64, usize)>()) as u64;
                held.grow(bytes)?;
                dense_unique = vec![(0u64, usize::MAX); len];
                all_unique = true;
                for (position, &(int_key, fbits)) in fi_keys.iter().enumerate() {
                    let slot = &mut dense_unique[(int_key - dense_base) as usize];
                    if slot.1 != usize::MAX {
                        all_unique = false;
                        break;
                    }
                    *slot = (fbits, position);
                }
                if !all_unique {
                    dense_unique = Vec::new();
                    held.shrink(bytes);
                }
            }
            if !all_unique {
                heads.reserve(rows);
                for (position, key) in fi_keys.into_iter().enumerate().rev() {
                    if position % 8192 == 0 {
                        rt.check_deadline()?;
                    }
                    match heads.entry(key) {
                        Entry::Vacant(entry) => {
                            held.grow((size_of::<((u64, u64), usize)>() + 1) as u64)?;
                            entry.insert(position);
                        }
                        Entry::Occupied(mut entry) => {
                            table.link_duplicate(
                                position,
                                entry.insert(position),
                                rows,
                                &mut held,
                            )?;
                        }
                    }
                }
            }
            held.shrink(fi_bytes);
            table.index = DirectIndex::FloatInt {
                dense_base,
                dense_unique,
                heads,
            };
        } else if is_text_int_key {
            let rows = indexed_rows;
            let use_packed = ti_next_label <= u16::MAX as u32 && ti_max_int < (1u64 << 48);
            let mut heads_packed = HashMap::new();
            let mut heads_wide = HashMap::new();
            let ti_bytes = (ti_keys.len() * size_of::<(u32, u64)>()) as u64;
            if use_packed {
                heads_packed.reserve(rows);
                for (position, (label_id, int_key)) in ti_keys.into_iter().enumerate().rev() {
                    if position % 8192 == 0 {
                        rt.check_deadline()?;
                    }
                    let packed = (u64::from(label_id) << 48) | int_key;
                    match heads_packed.entry(packed) {
                        Entry::Vacant(entry) => {
                            held.grow((size_of::<(u64, usize)>() + 1) as u64)?;
                            entry.insert(position);
                        }
                        Entry::Occupied(mut entry) => {
                            table.link_duplicate(
                                position,
                                entry.insert(position),
                                rows,
                                &mut held,
                            )?;
                        }
                    }
                }
            } else {
                heads_wide.reserve(rows);
                for (position, key) in ti_keys.into_iter().enumerate().rev() {
                    if position % 8192 == 0 {
                        rt.check_deadline()?;
                    }
                    match heads_wide.entry(key) {
                        Entry::Vacant(entry) => {
                            held.grow((size_of::<((u32, u64), usize)>() + 1) as u64)?;
                            entry.insert(position);
                        }
                        Entry::Occupied(mut entry) => {
                            table.link_duplicate(
                                position,
                                entry.insert(position),
                                rows,
                                &mut held,
                            )?;
                        }
                    }
                }
            }
            held.shrink(ti_bytes);
            table.index = DirectIndex::TextInt {
                short_labels: ti_short_labels,
                long_labels: ti_long_labels,
                heads_packed,
                heads_wide,
            };
        } else if is_string_key {
            let rows = indexed_rows;
            let mut short = HashMap::new();
            let mut long = HashMap::new();
            for (position, key) in string_keys.into_iter().enumerate().rev() {
                if position % 8192 == 0 {
                    rt.check_deadline()?;
                }
                match key {
                    DirectStringKey::Short(k) => match short.entry(k) {
                        Entry::Vacant(entry) => {
                            held.grow((size_of::<(u128, usize)>() + 1) as u64)?;
                            entry.insert(position);
                        }
                        Entry::Occupied(mut entry) => {
                            table.link_duplicate(
                                position,
                                entry.insert(position),
                                rows,
                                &mut held,
                            )?;
                        }
                    },
                    DirectStringKey::Long(k) => {
                        let klen = k.len();
                        match long.entry(k) {
                            Entry::Vacant(entry) => {
                                held.grow((size_of::<(Box<[u8]>, usize)>() + klen + 1) as u64)?;
                                entry.insert(position);
                            }
                            Entry::Occupied(mut entry) => {
                                table.link_duplicate(
                                    position,
                                    entry.insert(position),
                                    rows,
                                    &mut held,
                                )?;
                            }
                        }
                    }
                }
            }
            held.shrink(string_key_bytes);
            table.index = DirectIndex::StringTable { short, long };
        } else if !tail.is_empty() {
            let (min, max) = table.range.expect("nonempty join keys");
            let rows = indexed_rows;
            let prefix = rows - tail.len();
            let key_at = |row: usize| {
                if row < prefix {
                    first_key + row as u64
                } else {
                    tail[row - prefix]
                }
            };
            let span = max.checked_sub(min).and_then(|n| n.checked_add(1));
            // A regularly spaced unique key can address the build payload directly.
            // Checking the last key bounds every intermediate product and rules out wraparound.
            let stride = tail[0]
                .checked_sub(first_key)
                .filter(|s| s.is_power_of_two());
            if prefix == 1
                && let Some(step) = stride
                && (rows as u64 - 1)
                    .checked_mul(step)
                    .and_then(|n| first_key.checked_add(n))
                    == Some(max)
                && tail
                    .iter()
                    .enumerate()
                    .all(|(i, &key)| key == first_key + (i as u64 + 1) * step)
            {
                table.index = DirectIndex::Strided {
                    first: first_key,
                    last: max,
                    mask: step - 1,
                    shift: step.trailing_zeros(),
                };
            } else if let Some(span) = span
                && rows < u32::MAX as usize
                && span <= (rows as u64).saturating_mul(4).min(1 << 24)
                && held.grow(span * size_of::<u32>() as u64).is_ok()
            {
                let mut heads = vec![u32::MAX; span as usize];
                for position in (0..rows).rev() {
                    if position % 8192 == 0 {
                        rt.check_deadline()?;
                    }
                    let slot = (key_at(position) - min) as usize;
                    let next = std::mem::replace(&mut heads[slot], position as u32);
                    if next != u32::MAX {
                        table.link_duplicate(position, next as usize, rows, &mut held)?;
                    }
                }
                table.index = DirectIndex::Dense { base: min, heads };
            } else {
                let mut heads = HashMap::new();
                for position in (0..rows).rev() {
                    if position % 8192 == 0 {
                        rt.check_deadline()?;
                    }
                    match heads.entry(key_at(position)) {
                        Entry::Vacant(entry) => {
                            held.grow(size_of::<(u64, usize)>() as u64)?;
                            entry.insert(position);
                        }
                        Entry::Occupied(mut entry) => {
                            table.link_duplicate(
                                position,
                                entry.insert(position),
                                rows,
                                &mut held,
                            )?;
                        }
                    }
                }
                table.index = DirectIndex::Sparse(heads);
            }
            held.shrink((tail.len() * size_of::<u64>()) as u64);
            drop(tail);
        }
        if table.preserve_probe && !self.right_groups.is_empty() {
            let build_schema = match observed_build_schema {
                Some(schema) => schema,
                None => {
                    crate::ops::block::plan_schema(self.build_node, self.env)?.ok_or_else(|| {
                        coordinator_types::Error::internal(
                            "missing build schema for outer direct join aggregate",
                        )
                    })?
                }
            };
            let null_types: Vec<DataType> = build_schema
                .types()
                .iter()
                .map(DataType::make_nullable)
                .collect();
            let mut null_cols: Vec<Option<Column>> = vec![None; null_types.len()];
            for &reg in &right_group_refs {
                if let Some(ty) = null_types.get(reg) {
                    let mut buf = ColumnBuffer::new(ty);
                    buf.push(ty.default_value())?;
                    null_cols[reg] = Some(Column::new(Arc::new(buf)));
                }
            }
            let null_block = Block::new(Arc::new(BlockSchema::new(null_types)), null_cols, 1)?;
            let mut eval_ctx = EvalCtx {
                rt,
                env: self.env,
                outer: NO_OUTER,
            };
            let groups = eval_group_columns(&self.right_groups, &null_block, &mut eval_ctx)?;
            let batch = self
                .dictionary_index
                .as_mut()
                .expect("right group dictionary index present")
                .intern_block(&groups, table.dictionary.len(), &mut held)?;
            for row in batch.created {
                let values = groups
                    .iter()
                    .map(|c| c.value(row))
                    .collect::<Result<Row>>()?;
                held.grow(row_bytes(&values))?;
                table.dictionary.push(values);
            }
            table.unmatched_right_gid = Some(batch.ids[0]);
        }
        held.settle();
        self.held = Some(held);
        rf_builders.publish();
        Ok(Arc::new(self.table.take().expect("join table present")))
    }

    /**
     * Parallel 2-stage build when `build_node` is an inner equi-join `scan_L INNER JOIN small_R`
     * whose outer join key comes from `scan_L` and outer `GROUP BY` keys come solely from `small_R`
     * (e.g. star-join `(events INNER JOIN users) INNER JOIN wide_events GROUP BY users.region`).
     *
     * Stage 1 interns `small_R` into a compact `dim_key -> group_id` table (bailing out cleanly
     * if `small_R` has duplicate keys or exceeds 1M rows). Stage 2 streams `scan_L` in parallel
     * via `run_scan_workers`, producing `(outer_key, group_id)` pairs. Stage 3 populates a
     * cache-resident 1-byte `DirectIndex::DenseU8` (or falls back to `DirectIndex::Sparse` on
     * duplicate keys / wide spans / >254 groups).
     */
    fn try_build_star_join(&mut self, rt: &mut Runtime) -> Result<Option<Arc<DirectJoinTable>>> {
        enum SmallDim {
            Dense(Vec<u32>),
            Sparse(HashMap<u64, u32>),
        }
        impl SmallDim {
            #[inline]
            fn get(&self, key: u64) -> Option<u32> {
                match self {
                    Self::Dense(slots) => {
                        slots.get(key as usize).copied().filter(|&g| g != u32::MAX)
                    }
                    Self::Sparse(map) => map.get(&key).copied(),
                }
            }
        }
        let table_ref = self.table.as_ref().expect("join table present");
        if self.ordered
            || self.preserve_build
            || self.preserve_probe
            || self.right_text_key.is_some()
            || self.right_float_key.is_some()
            || self.formatted_uint_key.is_some()
            || !matches!(
                table_ref.group_mode,
                DirectGroupMode::RightOnly | DirectGroupMode::Ungrouped
            )
            || !matches!(
                table_ref.key_type,
                DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Date
                    | DataType::Bool
            )
        {
            return Ok(None);
        }
        let inner_node = match self.build_node {
            PlanNode::Parallel { input } => input.as_ref(),
            other => other,
        };
        let PlanNode::Join(inner) = inner_node else {
            return Ok(None);
        };
        if !matches!(inner.join_type, JoinType::Inner) || inner.on.is_some() {
            return Ok(None);
        }
        let right_schema = if self.right_args.is_empty() {
            None
        } else {
            if self.right_args.iter().any(|&col| col >= inner.left_width) {
                return Ok(None);
            }
            let Some(schema) = self.right.as_ref().and_then(|c| c.schema()) else {
                return Ok(None);
            };
            Some(schema)
        };
        let payload_cols: Vec<(usize, DataType)> = match &right_schema {
            Some(schema) => self
                .right_args
                .iter()
                .map(|&col| (col, schema.types()[col].clone()))
                .collect(),
            None => Vec::new(),
        };
        let JoinStrategy::Hash {
            left_keys,
            right_keys,
            key_types,
            ..
        } = &inner.strategy
        else {
            return Ok(None);
        };
        let ([EvalExpr::Column(l_join_col)], [EvalExpr::Column(r_join_col)], [inner_kty]) = (
            left_keys.as_slice(),
            right_keys.as_slice(),
            key_types.as_slice(),
        ) else {
            return Ok(None);
        };
        if !matches!(
            inner_kty,
            DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Date
                | DataType::Bool
        ) || !is_direct_parallel_scan(&inner.left)
            || self.right_key >= inner.left_width
        {
            return Ok(None);
        }
        let mut shifted_groups = Vec::with_capacity(self.right_groups.len());
        for (expr, ty) in &self.right_groups {
            let refs = coordinator_expr::column_refs(expr);
            if refs.iter().any(|&r| r < inner.left_width) {
                return Ok(None);
            }
            let mut shifted = expr.clone();
            if !refs.is_empty() {
                coordinator_expr::shift_columns(
                    &mut shifted,
                    &refs,
                    inner.left_width.wrapping_neg(),
                );
            }
            shifted_groups.push((shifted, ty.clone()));
        }
        if scan_table_rows(&inner.right, self.env)?.is_some_and(|rows| rows > 1_048_576) {
            return Ok(None);
        }
        let dim_node = match inner.right.as_ref() {
            PlanNode::Parallel { input } => input.as_ref(),
            other => other,
        };
        let Some(mut dim_cursor) = crate::ops::block::build(dim_node, self.env, &[])? else {
            return Ok(None);
        };
        // Stage 1: Drain small dimension side and verify unique integer join keys.
        let mut held = Reservation::batched(rt.memory());
        let mut dim_entries: Vec<(u64, u32)> = Vec::new();
        let mut dim_dict: Vec<Row> = if shifted_groups.is_empty() {
            vec![Row::new()]
        } else {
            Vec::new()
        };
        let mut dim_dict_index = if shifted_groups.is_empty() {
            None
        } else {
            let types: Vec<DataType> = shifted_groups.iter().map(|(_, t)| t.clone()).collect();
            let collations = vec![Collation::Binary; types.len()];
            crate::hash_table::GroupTable::new(&types, &collations)
        };
        let mut dim_max = 0u64;
        let mut dim_rows = 0usize;
        while let Some(block) = dim_cursor.next_block(rt)? {
            rt.check_deadline()?;
            if block.is_empty() {
                continue;
            }
            dim_rows += block.rows();
            if dim_rows > 1_048_576 {
                return Ok(None);
            }
            let key_col = block.column(*r_join_col)?;
            let group_ids = if shifted_groups.is_empty() {
                Vec::new()
            } else {
                let mut eval_ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: NO_OUTER,
                };
                let groups = eval_group_columns(&shifted_groups, &block, &mut eval_ctx)?;
                let batch = dim_dict_index
                    .as_mut()
                    .expect("dim dict index")
                    .intern_block(&groups, dim_dict.len(), &mut held)?;
                for row in batch.created {
                    let values = groups
                        .iter()
                        .map(|c| c.value(row))
                        .collect::<Result<Row>>()?;
                    held.grow(row_bytes(&values))?;
                    dim_dict.push(values);
                }
                batch.ids
            };
            let nullable = key_col.data_type().holds_null();
            dim_entries.reserve(block.rows());
            held.grow((block.rows() * size_of::<(u64, u32)>()) as u64)?;
            for row in 0..block.rows() {
                if nullable && key_col.is_null(row) {
                    continue;
                }
                let Some(k) = integer_value(key_col, row)? else {
                    continue;
                };
                dim_max = dim_max.max(k);
                let gid = if group_ids.is_empty() {
                    0
                } else {
                    group_ids[row]
                };
                dim_entries.push((k, gid));
            }
        }
        let dim = if dim_entries.is_empty() {
            SmallDim::Dense(Vec::new())
        } else if dim_max <= 2_097_152 {
            let len = dim_max as usize + 1;
            let mut slots = vec![u32::MAX; len];
            for &(k, gid) in &dim_entries {
                let slot = &mut slots[k as usize];
                if *slot != u32::MAX {
                    return Ok(None);
                }
                *slot = gid;
            }
            SmallDim::Dense(slots)
        } else {
            let mut map = HashMap::with_capacity(dim_entries.len());
            for &(k, gid) in &dim_entries {
                if map.insert(k, gid).is_some() {
                    return Ok(None);
                }
            }
            SmallDim::Sparse(map)
        };
        // Publish any runtime filters attached to the inner star join strictly before
        // Stage 2 scans `inner.left` in parallel.
        if !inner.runtime_filters.is_empty() {
            let mut inner_rf = JoinRuntimeFilters::start(
                &inner.runtime_filters,
                rt,
                false,
                Some(dim_entries.len()),
            );
            if inner_rf.is_active() {
                for &(k, _) in &dim_entries {
                    inner_rf.insert_int_bits(0, k);
                }
            }
            inner_rf.publish();
        }
        held.shrink((dim_entries.len() * size_of::<(u64, u32)>()) as u64);
        drop(dim_entries);

        // Stage 2: Probe `inner.left` in parallel via `run_scan_workers` into `(outer_key, gid)`
        // (plus optional `inner.left` measure columns when `payload_cols` is non-empty).
        let dim = Arc::new(dim);
        let outer_key_col = self.right_key;
        let inner_key_col = *l_join_col;
        let payload_cols = Arc::new(payload_cols);
        let has_payload = !payload_cols.is_empty();
        let memory = rt.memory().clone();
        struct StarWorker {
            keys32: Vec<u32>,
            gids8: Vec<u8>,
            overflow: Vec<(u64, u32)>,
            payload: Vec<ColumnBuffer>,
            matched_rows: Vec<u32>,
            min_key: u64,
            max_key: u64,
            held: Reservation,
        }
        impl StarWorker {
            #[inline]
            fn len(&self) -> usize {
                self.keys32.len() + self.overflow.len()
            }

            #[inline]
            fn push(&mut self, ok: u64, gid: u32, keep_order: bool) {
                self.min_key = self.min_key.min(ok);
                self.max_key = self.max_key.max(ok);
                if (!keep_order || self.overflow.is_empty())
                    && ok <= u64::from(u32::MAX)
                    && gid < u32::from(u8::MAX)
                {
                    self.keys32.push(ok as u32);
                    self.gids8.push(gid as u8);
                } else {
                    // When preserving 1:1 row order with `payload`, promote any earlier compact
                    // entries once so `overflow` holds every row in exact append order.
                    if keep_order && !self.keys32.is_empty() {
                        self.overflow.reserve(self.keys32.len() + 1);
                        for (k, g) in self.keys32.drain(..).zip(self.gids8.drain(..)) {
                            self.overflow.push((u64::from(k), u32::from(g)));
                        }
                    }
                    self.overflow.push((ok, gid));
                }
            }
        }
        let step_star_block = {
            let payload_cols = Arc::clone(&payload_cols);
            move |state: &mut StarWorker, block: &Block, dim: &SmallDim| -> Result<()> {
                let rows = block.rows();
                if rows == 0 {
                    return Ok(());
                }
                let outer_col = block.column(outer_key_col)?;
                let inner_col = block.column(inner_key_col)?;
                let before_compact = state.keys32.len();
                let before_overflow = state.overflow.len();
                state.matched_rows.clear();
                let mut fast_handled = false;
                if let (Some((ob, os)), Some((ib, is))) = (outer_col.buffer(), inner_col.buffer()) {
                    let ov = ob.view();
                    let iv = ib.view();
                    if ov.nulls.is_none()
                        && iv.nulls.is_none()
                        && let (ColumnView::UInt64(ovals), ColumnView::UInt64(ivals)) =
                            (ov.values, iv.values)
                    {
                        fast_handled = true;
                        match (os, is) {
                            (RowSelection::All, RowSelection::All) => {
                                for (row, (&ok, &ik)) in ovals.iter().zip(ivals).enumerate() {
                                    if let Some(gid) = dim.get(ik) {
                                        state.push(ok, gid, has_payload);
                                        if has_payload {
                                            state.matched_rows.push(row as u32);
                                        }
                                    }
                                }
                            }
                            _ => {
                                for row in 0..rows {
                                    let ik = ivals[is.source_row(row)];
                                    if let Some(gid) = dim.get(ik) {
                                        let ok = ovals[os.source_row(row)];
                                        state.push(ok, gid, has_payload);
                                        if has_payload {
                                            state.matched_rows.push(row as u32);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                if !fast_handled {
                    let o_null = outer_col.data_type().holds_null();
                    let i_null = inner_col.data_type().holds_null();
                    for row in 0..rows {
                        if (i_null && inner_col.is_null(row)) || (o_null && outer_col.is_null(row))
                        {
                            continue;
                        }
                        let Some(ik) = integer_value(inner_col, row)? else {
                            continue;
                        };
                        if let Some(gid) = dim.get(ik)
                            && let Some(ok) = integer_value(outer_col, row)?
                        {
                            state.push(ok, gid, has_payload);
                            if has_payload {
                                state.matched_rows.push(row as u32);
                            }
                        }
                    }
                }
                let added_bytes = (state.keys32.len().saturating_sub(before_compact)) * 5
                    + (state.overflow.len().saturating_sub(before_overflow))
                        * size_of::<(u64, u32)>();
                if added_bytes != 0 {
                    state.held.grow(added_bytes as u64)?;
                }
                if has_payload && !state.matched_rows.is_empty() {
                    let sel = if state.matched_rows.len() == rows {
                        RowSelection::All
                    } else {
                        RowSelection::indices(std::mem::take(&mut state.matched_rows))
                    };
                    for (buf, (col_idx, _)) in state.payload.iter_mut().zip(payload_cols.iter()) {
                        let before = buf.allocated_bytes();
                        let selected = block.column(*col_idx)?.selected(sel.clone());
                        buf.extend_column(&selected)?;
                        let delta = buf.allocated_bytes().saturating_sub(before);
                        if delta != 0 {
                            state.held.grow(delta)?;
                        }
                    }
                }
                Ok(())
            }
        };
        let make_worker = {
            let memory = memory.clone();
            let payload_cols = Arc::clone(&payload_cols);
            move || {
                let payload = payload_cols
                    .iter()
                    .map(|(_, ty)| ColumnBuffer::new(ty))
                    .collect();
                Ok(StarWorker {
                    keys32: Vec::new(),
                    gids8: Vec::new(),
                    overflow: Vec::new(),
                    payload,
                    matched_rows: Vec::new(),
                    min_key: u64::MAX,
                    max_key: 0,
                    held: Reservation::batched(&memory),
                })
            }
        };
        let mut workers = if let Some(results) = crate::ops::parallel::run_scan_workers(
            inner.left.as_ref(),
            self.env,
            rt,
            make_worker.clone(),
            {
                let dim = Arc::clone(&dim);
                let step_star_block = step_star_block.clone();
                move |state: &mut StarWorker,
                      block: Block,
                      _base_first: u128,
                      _ctx: &mut crate::ops::parallel::WorkerCtx<'_>| {
                    step_star_block(state, &block, &dim)
                }
            },
        )? {
            results
        } else {
            let mut state = make_worker()?;
            let serial_left = match inner.left.as_ref() {
                PlanNode::Parallel { input } => input.as_ref(),
                other => other,
            };
            if let Some(mut cursor) = crate::ops::block::build(serial_left, self.env, &[])? {
                while let Some(block) = cursor.next_block(rt)? {
                    rt.check_deadline()?;
                    step_star_block(&mut state, &block, &dim)?;
                }
            }
            vec![state]
        };
        drop(dim);

        // Stage 3: Build compact `DirectIndex` (`DenseU8` when payload-free, `Dense` when dense
        // with payload, or `Sparse` fallback) plus merged `right_payload` when measures are needed.
        let total_pairs: usize = workers.iter().map(StarWorker::len).sum();
        let mut min_key = u64::MAX;
        let mut max_key = 0u64;
        for w in &workers {
            if w.len() != 0 {
                min_key = min_key.min(w.min_key);
                max_key = max_key.max(w.max_key);
            }
        }
        let table = self.table.as_mut().expect("join table present");
        table.deadline = rt.deadline();
        table.dictionary = dim_dict;
        if !self.join.runtime_filters.is_empty() {
            let mut outer_rf = JoinRuntimeFilters::start(
                &self.join.runtime_filters,
                rt,
                self.swapped,
                Some(total_pairs),
            );
            if outer_rf.is_active() {
                for w in &workers {
                    for &k in &w.keys32 {
                        outer_rf.insert_int_bits(0, u64::from(k));
                    }
                    for &(k, _) in &w.overflow {
                        outer_rf.insert_int_bits(0, k);
                    }
                }
            }
            outer_rf.publish();
        }
        if total_pairs == 0 {
            table.index = DirectIndex::DenseU8 {
                base: 0,
                groups: Vec::new(),
            };
            held.settle();
            self.held = Some(held);
            return Ok(Some(Arc::new(
                self.table.take().expect("join table present"),
            )));
        }
        table.range = Some((min_key, max_key));
        let span = max_key.checked_sub(min_key).and_then(|n| n.checked_add(1));
        let mut built_dense = false;
        if !has_payload
            && matches!(
                table.group_mode,
                DirectGroupMode::RightOnly
                    | DirectGroupMode::Ungrouped
                    | DirectGroupMode::LeftOnly { .. }
            )
            && table.dictionary.len() < u8::MAX as usize
            && let Some(span) = span
            && span <= 16_777_216
            && span <= (total_pairs as u64).saturating_mul(24).max(65_536)
            && held.grow(span).is_ok()
        {
            let mut slots = vec![u8::MAX; span as usize];
            let mut duplicate = false;
            'fill: for w in &workers {
                for (&k, &gid) in w.keys32.iter().zip(&w.gids8) {
                    let slot = &mut slots[(u64::from(k) - min_key) as usize];
                    if *slot != u8::MAX {
                        duplicate = true;
                        break 'fill;
                    }
                    *slot = gid;
                }
                for &(k, gid) in &w.overflow {
                    let slot = &mut slots[(k - min_key) as usize];
                    if *slot != u8::MAX {
                        duplicate = true;
                        break 'fill;
                    }
                    *slot = gid as u8;
                }
            }
            if !duplicate {
                table.index = DirectIndex::DenseU8 {
                    base: min_key,
                    groups: slots,
                };
                built_dense = true;
            } else {
                held.shrink(span);
            }
        } else if has_payload
            && total_pairs < u32::MAX as usize
            && let Some(span) = span
            && span <= 16_777_216
            && span <= (total_pairs as u64).saturating_mul(24).max(65_536)
            && held
                .grow(
                    span.saturating_mul(size_of::<u32>() as u64)
                        .saturating_add((total_pairs * size_of::<u32>()) as u64),
                )
                .is_ok()
        {
            let mut heads = vec![u32::MAX; span as usize];
            table.row_groups.reserve(total_pairs);
            let mut pos = 0usize;
            for w in &workers {
                for (&k, &gid) in w.keys32.iter().zip(&w.gids8) {
                    if pos.is_multiple_of(8192) {
                        rt.check_deadline()?;
                    }
                    table.row_groups.push(u32::from(gid));
                    let slot = &mut heads[(u64::from(k) - min_key) as usize];
                    if *slot != u32::MAX {
                        let prev = *slot as usize;
                        *slot = pos as u32;
                        table.link_duplicate(pos, prev, total_pairs, &mut held)?;
                    } else {
                        *slot = pos as u32;
                    }
                    pos += 1;
                }
                for &(k, gid) in &w.overflow {
                    if pos.is_multiple_of(8192) {
                        rt.check_deadline()?;
                    }
                    table.row_groups.push(gid);
                    let slot = &mut heads[(k - min_key) as usize];
                    if *slot != u32::MAX {
                        let prev = *slot as usize;
                        *slot = pos as u32;
                        table.link_duplicate(pos, prev, total_pairs, &mut held)?;
                    } else {
                        *slot = pos as u32;
                    }
                    pos += 1;
                }
            }
            table.index = DirectIndex::Dense {
                base: min_key,
                heads,
            };
            built_dense = true;
        }
        if !built_dense {
            held.grow((total_pairs * size_of::<u32>()) as u64)?;
            table.row_groups.reserve(total_pairs);
            let mut heads = HashMap::with_capacity(total_pairs);
            let mut pos = 0usize;
            for w in &workers {
                for (&k, &gid) in w.keys32.iter().zip(&w.gids8) {
                    if pos.is_multiple_of(8192) {
                        rt.check_deadline()?;
                    }
                    table.row_groups.push(u32::from(gid));
                    match heads.entry(u64::from(k)) {
                        Entry::Vacant(entry) => {
                            held.grow(size_of::<(u64, usize)>() as u64)?;
                            entry.insert(pos);
                        }
                        Entry::Occupied(mut entry) => {
                            table.link_duplicate(pos, entry.insert(pos), total_pairs, &mut held)?;
                        }
                    }
                    pos += 1;
                }
                for &(k, gid) in &w.overflow {
                    if pos.is_multiple_of(8192) {
                        rt.check_deadline()?;
                    }
                    table.row_groups.push(gid);
                    match heads.entry(k) {
                        Entry::Vacant(entry) => {
                            held.grow(size_of::<(u64, usize)>() as u64)?;
                            entry.insert(pos);
                        }
                        Entry::Occupied(mut entry) => {
                            table.link_duplicate(pos, entry.insert(pos), total_pairs, &mut held)?;
                        }
                    }
                    pos += 1;
                }
            }
            table.index = DirectIndex::Sparse(heads);
        }
        if let Some(schema) = right_schema {
            // Release worker key/group vectors before allocating the merged payload buffers so
            // transient Stage-2 key memory does not overlap with the merged payload reservation.
            for w in &mut workers {
                let freed =
                    (w.keys32.len() * 5 + w.overflow.len() * size_of::<(u64, u32)>()) as u64;
                w.keys32 = Vec::new();
                w.gids8 = Vec::new();
                w.overflow = Vec::new();
                w.held.shrink(freed);
                w.held.settle();
            }
            let mut merged: Vec<ColumnBuffer> = payload_cols
                .iter()
                .map(|(_, ty)| {
                    let mut buf = ColumnBuffer::new(ty);
                    buf.reserve(total_pairs);
                    buf
                })
                .collect();
            for w in workers.drain(..) {
                for (dst, src) in merged.iter_mut().zip(w.payload) {
                    if src.is_empty() {
                        continue;
                    }
                    let before = dst.allocated_bytes();
                    dst.extend_column(&Column::new(Arc::new(src)))?;
                    let delta = dst.allocated_bytes().saturating_sub(before);
                    if delta != 0 {
                        held.grow(delta)?;
                    }
                }
                drop(w.held);
            }
            let mut columns: Vec<Option<Column>> = vec![None; schema.len()];
            for ((col_idx, _), buf) in payload_cols.iter().zip(merged) {
                columns[*col_idx] = Some(Column::new(Arc::new(buf)));
            }
            table.right_payload = Some(Block::new(schema, columns, total_pairs)?);
        } else {
            drop(workers);
        }
        held.settle();
        self.held = Some(held);
        Ok(Some(Arc::new(
            self.table.take().expect("join table present"),
        )))
    }

    /**
     * Parallel build for large single-scan build inputs (`scan_table_rows >= 65_536`) with
     * an integer join key (`events INNER JOIN wide_events ON e.id = w.id`, etc.).
     *
     * Replaces the single-threaded build loop when scanning millions of build rows:
     * 1. Streams `build_node` in parallel via `run_scan_workers`, compacting only surviving
     *    keys (4 B/row in `keys32` when `<= u32::MAX`) and only the needed `right_args`
     *    payload columns (plus optional single-column binary-string `right_groups`).
     * 2. Constructs `DirectIndex::Dense` (or `Sparse` fallback), drops worker key buffers
     *    before allocating the merged `right_payload` so peak memory stays minimal, and
     *    populates `table.right_payload`.
     */
    fn try_build_parallel_scan(
        &mut self,
        rt: &mut Runtime,
    ) -> Result<Option<Arc<DirectJoinTable>>> {
        let table_ref = self.table.as_ref().expect("join table present");
        if self.ordered
            || self.preserve_build
            || self.preserve_probe
            || self.right_text_key.is_some()
            || self.right_float_key.is_some()
            || self.formatted_uint_key.is_some()
            || !matches!(
                table_ref.key_type,
                DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Date
                    | DataType::Bool
            )
            || !is_direct_parallel_scan(self.build_node)
        {
            return Ok(None);
        }
        // Only engage parallel build for large tables; small dimension tables (e.g. 10K `users`)
        // are faster on the zero-overhead serial path.
        if !scan_table_rows(self.build_node, self.env)?.is_some_and(|rows| rows >= 65_536) {
            return Ok(None);
        }
        let workers_cfg = rt.query_settings().workers();
        if workers_cfg <= 1 || !crate::worker::WorkerPool::available() {
            return Ok(None);
        }
        // Support both `right_groups.is_empty()` (`LeftOnly` / `Ungrouped`) and a single
        // non-null binary `String` group key (`RightOnly` / `SplitMixed`, e.g. swapped
        // `wide_events INNER JOIN events GROUP BY e.event_type`).
        let right_str_group_col = match self.right_groups.as_slice() {
            [] => None,
            [(EvalExpr::Column(col), ty)]
                if !ty.holds_null()
                    && matches!(
                        ty.remove_low_cardinality(),
                        DataType::String | DataType::FixedString(_)
                    ) =>
            {
                Some((*col, ty.clone()))
            }
            _ => return Ok(None),
        };
        let Some(build_schema) = crate::ops::block::plan_schema(self.build_node, self.env)? else {
            return Ok(None);
        };
        let payload_cols: Vec<(usize, DataType)> = self
            .right_args
            .iter()
            .map(|&col| (col, build_schema.types()[col].clone()))
            .collect();
        let has_payload = !payload_cols.is_empty();
        let has_group = right_str_group_col.is_some();
        let key_col_idx = self.right_key;
        let group_col_idx = right_str_group_col.as_ref().map(|(c, _)| *c);
        let payload_cols_arc = Arc::new(payload_cols);
        let memory = rt.memory().clone();

        struct ScanBuildWorker {
            keys32: Vec<u32>,
            overflow: Vec<u64>,
            gids: Vec<u32>,
            short_labels: HashMap<u128, u32>,
            long_labels: HashMap<Box<[u8]>, u32>,
            labels: Vec<Box<[u8]>>,
            payload: Vec<ColumnBuffer>,
            valid_rows: Vec<u32>,
            min_key: u64,
            max_key: u64,
            held: Reservation,
        }
        impl ScanBuildWorker {
            #[inline]
            fn len(&self) -> usize {
                self.keys32.len() + self.overflow.len()
            }

            #[inline]
            fn push_key(&mut self, k: u64) {
                self.min_key = self.min_key.min(k);
                self.max_key = self.max_key.max(k);
                if self.overflow.is_empty() && k <= u64::from(u32::MAX) {
                    self.keys32.push(k as u32);
                } else {
                    if !self.keys32.is_empty() {
                        self.overflow.reserve(self.keys32.len() + 1);
                        self.overflow.extend(self.keys32.drain(..).map(u64::from));
                        self.keys32.shrink_to_fit();
                    }
                    self.overflow.push(k);
                }
            }

            #[inline]
            fn intern_label(&mut self, bytes: &[u8]) -> u32 {
                if let Some(sk) = direct_short_string_key(bytes) {
                    if let Some(&id) = self.short_labels.get(&sk) {
                        return id;
                    }
                    let id = self.labels.len() as u32;
                    self.labels.push(Box::from(bytes));
                    self.short_labels.insert(sk, id);
                    return id;
                }
                if let Some(&id) = self.long_labels.get(bytes) {
                    return id;
                }
                let id = self.labels.len() as u32;
                let boxed: Box<[u8]> = Box::from(bytes);
                self.labels.push(boxed.clone());
                self.long_labels.insert(boxed, id);
                id
            }
        }

        let make_worker = {
            let memory = memory.clone();
            let payload_cols = Arc::clone(&payload_cols_arc);
            move || {
                let payload = payload_cols
                    .iter()
                    .map(|(_, ty)| ColumnBuffer::new(ty))
                    .collect();
                Ok(ScanBuildWorker {
                    keys32: Vec::new(),
                    overflow: Vec::new(),
                    gids: Vec::new(),
                    short_labels: HashMap::new(),
                    long_labels: HashMap::new(),
                    labels: Vec::new(),
                    payload,
                    valid_rows: Vec::new(),
                    min_key: u64::MAX,
                    max_key: 0,
                    held: Reservation::batched(&memory),
                })
            }
        };

        let step_block = {
            let payload_cols = Arc::clone(&payload_cols_arc);
            move |state: &mut ScanBuildWorker,
                  block: Block,
                  _base_first: u128,
                  _ctx: &mut crate::ops::parallel::WorkerCtx<'_>|
                  -> Result<()> {
                let rows = block.rows();
                if rows == 0 {
                    return Ok(());
                }
                let key_col = block.column(key_col_idx)?;
                let before_k32 = state.keys32.len();
                let before_ovf = state.overflow.len();
                let before_gids = state.gids.len();
                let mut all_valid = true;
                state.valid_rows.clear();

                if let Some((kb, ksel)) = key_col.buffer()
                    && let view = kb.view()
                    && view.nulls.is_none()
                    && let ColumnView::UInt64(kvals) = view.values
                {
                    if let Some(dense) = ksel.contiguous(kvals) {
                        for &k in dense {
                            state.push_key(k);
                        }
                    } else {
                        for row in 0..rows {
                            state.push_key(kvals[ksel.source_row(row)]);
                        }
                    }
                } else {
                    let nullable = key_col.data_type().holds_null();
                    if !nullable {
                        for row in 0..rows {
                            let k = integer_value(key_col, row)?.ok_or_else(|| {
                                coordinator_types::Error::internal(
                                    "expected integer join build key",
                                )
                            })?;
                            state.push_key(k);
                        }
                    } else {
                        for row in 0..rows {
                            if !key_col.is_null(row)
                                && let Some(k) = integer_value(key_col, row)?
                            {
                                state.push_key(k);
                                state.valid_rows.push(row as u32);
                            } else {
                                all_valid = false;
                            }
                        }
                    }
                }

                if let Some(gcol_idx) = group_col_idx {
                    let gcol = block.column(gcol_idx)?;
                    if all_valid {
                        if let Some(codes) =
                            gcol.map_string_cycles(|_, bytes| Ok(state.intern_label(bytes)))?
                        {
                            state.gids.extend_from_slice(&codes);
                        } else {
                            let reader = gcol.string_reader();
                            state.gids.reserve(rows);
                            for row in 0..rows {
                                let bytes = reader(row).unwrap_or(&[]);
                                let id = state.intern_label(bytes);
                                state.gids.push(id);
                            }
                        }
                    } else if !state.valid_rows.is_empty() {
                        let reader = gcol.string_reader();
                        let valid_len = state.valid_rows.len();
                        state.gids.reserve(valid_len);
                        for i in 0..valid_len {
                            let row = state.valid_rows[i] as usize;
                            let bytes = reader(row).unwrap_or(&[]);
                            let id = state.intern_label(bytes);
                            state.gids.push(id);
                        }
                    }
                }

                let added_bytes = state.keys32.len().saturating_sub(before_k32) * size_of::<u32>()
                    + state.overflow.len().saturating_sub(before_ovf) * size_of::<u64>()
                    + state.gids.len().saturating_sub(before_gids) * size_of::<u32>();
                if added_bytes != 0 {
                    state.held.grow(added_bytes as u64)?;
                }

                if has_payload {
                    if all_valid {
                        for (buf, (col_idx, _)) in state.payload.iter_mut().zip(payload_cols.iter())
                        {
                            let before = buf.allocated_bytes();
                            buf.extend_column(block.column(*col_idx)?)?;
                            let delta = buf.allocated_bytes().saturating_sub(before);
                            if delta != 0 {
                                state.held.grow(delta)?;
                            }
                        }
                    } else if !state.valid_rows.is_empty() {
                        let sel = RowSelection::indices(std::mem::take(&mut state.valid_rows));
                        for (buf, (col_idx, _)) in state.payload.iter_mut().zip(payload_cols.iter())
                        {
                            let before = buf.allocated_bytes();
                            let selected = block.column(*col_idx)?.selected(sel.clone());
                            buf.extend_column(&selected)?;
                            let delta = buf.allocated_bytes().saturating_sub(before);
                            if delta != 0 {
                                state.held.grow(delta)?;
                            }
                        }
                    }
                }
                Ok(())
            }
        };

        let Some(mut workers) = crate::ops::parallel::run_scan_workers(
            self.build_node,
            self.env,
            rt,
            make_worker,
            step_block,
        )?
        else {
            return Ok(None);
        };

        let total_rows: usize = workers.iter().map(ScanBuildWorker::len).sum();
        let mut min_key = u64::MAX;
        let mut max_key = 0u64;
        for w in &workers {
            if w.len() != 0 {
                min_key = min_key.min(w.min_key);
                max_key = max_key.max(w.max_key);
            }
        }
        let mut held = Reservation::batched(rt.memory());
        let table = self.table.as_mut().expect("join table present");
        table.deadline = rt.deadline();

        if !self.join.runtime_filters.is_empty() {
            let mut rf_builders = JoinRuntimeFilters::start(
                &self.join.runtime_filters,
                rt,
                self.swapped,
                Some(total_rows),
            );
            if rf_builders.is_active() {
                for w in &workers {
                    for &k in &w.keys32 {
                        rf_builders.insert_int_bits(0, u64::from(k));
                    }
                    for &k in &w.overflow {
                        rf_builders.insert_int_bits(0, k);
                    }
                }
            }
            rf_builders.publish();
        }

        if total_rows == 0 {
            table.index = DirectIndex::Dense {
                base: 0,
                heads: Vec::new(),
            };
            held.settle();
            self.held = Some(held);
            return Ok(Some(Arc::new(
                self.table.take().expect("join table present"),
            )));
        }

        // Unify worker string group dictionaries if `right_groups` is present.
        let mut remaps: Vec<Vec<u32>> = Vec::new();
        if has_group {
            let mut global_map: HashMap<Box<[u8]>, u32> = HashMap::new();
            remaps.reserve(workers.len());
            for w in &workers {
                let mut remap = Vec::with_capacity(w.labels.len());
                for label in &w.labels {
                    if let Some(&gid) = global_map.get(label.as_ref()) {
                        remap.push(gid);
                    } else {
                        let gid = table.dictionary.len() as u32;
                        let val = Value::String(label.clone());
                        held.grow(row_bytes(std::slice::from_ref(&val)))?;
                        table.dictionary.push(vec![val]);
                        global_map.insert(label.clone(), gid);
                        remap.push(gid);
                    }
                }
                remaps.push(remap);
            }
        }

        table.range = Some((min_key, max_key));
        let span = max_key.checked_sub(min_key).and_then(|n| n.checked_add(1));
        let mut built_dense = false;
        if !has_payload
            && matches!(
                table.group_mode,
                DirectGroupMode::RightOnly
                    | DirectGroupMode::Ungrouped
                    | DirectGroupMode::LeftOnly { .. }
            )
            && table.dictionary.len() < u8::MAX as usize
            && let Some(span) = span
            && span <= 16_777_216
            && span <= (total_rows as u64).saturating_mul(32).max(65_536)
            && held.grow(span).is_ok()
        {
            let mut slots = vec![u8::MAX; span as usize];
            let mut duplicate = false;
            if has_group {
                'fill_grouped: for (w, remap) in workers.iter().zip(&remaps) {
                    for (&k, &lgid) in w.keys32.iter().zip(&w.gids) {
                        let slot = &mut slots[(u64::from(k) - min_key) as usize];
                        if *slot != u8::MAX {
                            duplicate = true;
                            break 'fill_grouped;
                        }
                        *slot = remap[lgid as usize] as u8;
                    }
                    for (&k, &lgid) in w.overflow.iter().zip(&w.gids) {
                        let slot = &mut slots[(k - min_key) as usize];
                        if *slot != u8::MAX {
                            duplicate = true;
                            break 'fill_grouped;
                        }
                        *slot = remap[lgid as usize] as u8;
                    }
                }
            } else {
                'fill_ungrouped: for w in &workers {
                    for &k in &w.keys32 {
                        let slot = &mut slots[(u64::from(k) - min_key) as usize];
                        if *slot != u8::MAX {
                            duplicate = true;
                            break 'fill_ungrouped;
                        }
                        *slot = 0;
                    }
                    for &k in &w.overflow {
                        let slot = &mut slots[(k - min_key) as usize];
                        if *slot != u8::MAX {
                            duplicate = true;
                            break 'fill_ungrouped;
                        }
                        *slot = 0;
                    }
                }
            }
            if !duplicate {
                table.index = DirectIndex::DenseU8 {
                    base: min_key,
                    groups: slots,
                };
                built_dense = true;
            } else {
                held.shrink(span);
            }
        } else if total_rows < u32::MAX as usize
            && let Some(span) = span
            && span <= 16_777_216
            && span <= (total_rows as u64).saturating_mul(24).max(65_536)
            && held
                .grow(
                    span.saturating_mul(size_of::<u32>() as u64)
                        .saturating_add(if has_group {
                            (total_rows * size_of::<u32>()) as u64
                        } else {
                            0
                        }),
                )
                .is_ok()
        {
            let mut heads = vec![u32::MAX; span as usize];
            if has_group {
                table.row_groups.reserve(total_rows);
            }
            let mut pos = 0usize;
            for (wi, w) in workers.iter_mut().enumerate() {
                if has_group {
                    let remap = &remaps[wi];
                    for &lgid in &w.gids {
                        table.row_groups.push(remap[lgid as usize]);
                    }
                }
                for &k in &w.keys32 {
                    if pos.is_multiple_of(8192) {
                        rt.check_deadline()?;
                    }
                    let slot = &mut heads[(u64::from(k) - min_key) as usize];
                    if *slot != u32::MAX {
                        let prev = *slot as usize;
                        *slot = pos as u32;
                        table.link_duplicate(pos, prev, total_rows, &mut held)?;
                    } else {
                        *slot = pos as u32;
                    }
                    pos += 1;
                }
                for &k in &w.overflow {
                    if pos.is_multiple_of(8192) {
                        rt.check_deadline()?;
                    }
                    let slot = &mut heads[(k - min_key) as usize];
                    if *slot != u32::MAX {
                        let prev = *slot as usize;
                        *slot = pos as u32;
                        table.link_duplicate(pos, prev, total_rows, &mut held)?;
                    } else {
                        *slot = pos as u32;
                    }
                    pos += 1;
                }
                let freed = (w.keys32.len() * size_of::<u32>()
                    + w.overflow.len() * size_of::<u64>()
                    + w.gids.len() * size_of::<u32>()) as u64;
                w.keys32 = Vec::new();
                w.overflow = Vec::new();
                w.gids = Vec::new();
                w.held.shrink(freed);
                w.held.settle();
            }
            table.index = DirectIndex::Dense {
                base: min_key,
                heads,
            };
            built_dense = true;
        }
        if !built_dense {
            if has_group {
                held.grow((total_rows * size_of::<u32>()) as u64)?;
                table.row_groups.reserve(total_rows);
            }
            let mut heads = HashMap::with_capacity(total_rows);
            let mut pos = 0usize;
            for (wi, w) in workers.iter_mut().enumerate() {
                if has_group {
                    let remap = &remaps[wi];
                    for &lgid in &w.gids {
                        table.row_groups.push(remap[lgid as usize]);
                    }
                }
                for &k in &w.keys32 {
                    if pos.is_multiple_of(8192) {
                        rt.check_deadline()?;
                    }
                    match heads.entry(u64::from(k)) {
                        Entry::Vacant(entry) => {
                            held.grow(size_of::<(u64, usize)>() as u64)?;
                            entry.insert(pos);
                        }
                        Entry::Occupied(mut entry) => {
                            table.link_duplicate(pos, entry.insert(pos), total_rows, &mut held)?;
                        }
                    }
                    pos += 1;
                }
                for &k in &w.overflow {
                    if pos.is_multiple_of(8192) {
                        rt.check_deadline()?;
                    }
                    match heads.entry(k) {
                        Entry::Vacant(entry) => {
                            held.grow(size_of::<(u64, usize)>() as u64)?;
                            entry.insert(pos);
                        }
                        Entry::Occupied(mut entry) => {
                            table.link_duplicate(pos, entry.insert(pos), total_rows, &mut held)?;
                        }
                    }
                    pos += 1;
                }
                let freed = (w.keys32.len() * size_of::<u32>()
                    + w.overflow.len() * size_of::<u64>()
                    + w.gids.len() * size_of::<u32>()) as u64;
                w.keys32 = Vec::new();
                w.overflow = Vec::new();
                w.gids = Vec::new();
                w.held.shrink(freed);
                w.held.settle();
            }
            table.index = DirectIndex::Sparse(heads);
        }

        if has_payload {
            let mut merged: Vec<ColumnBuffer> = payload_cols_arc
                .iter()
                .map(|(_, ty)| {
                    let mut buf = ColumnBuffer::new(ty);
                    buf.reserve(total_rows);
                    buf
                })
                .collect();
            for w in workers.drain(..) {
                for (dst, src) in merged.iter_mut().zip(w.payload) {
                    if src.is_empty() {
                        continue;
                    }
                    let before = dst.allocated_bytes();
                    dst.extend_column(&Column::new(Arc::new(src)))?;
                    let delta = dst.allocated_bytes().saturating_sub(before);
                    if delta != 0 {
                        held.grow(delta)?;
                    }
                }
                drop(w.held);
            }
            let mut columns: Vec<Option<Column>> = vec![None; build_schema.len()];
            for ((col_idx, _), buf) in payload_cols_arc.iter().zip(merged) {
                columns[*col_idx] = Some(Column::new(Arc::new(buf)));
            }
            table.right_payload = Some(Block::new(build_schema, columns, total_rows)?);
        } else {
            drop(workers);
        }
        held.settle();
        self.held = Some(held);
        Ok(Some(Arc::new(
            self.table.take().expect("join table present"),
        )))
    }
}
