use std::sync::Arc;

use coordinator_columns::{
    Block, CodesView, Column, ColumnBuffer, ColumnView, OffsetsView, RowSelection,
};
use coordinator_expr::{EvalExpr, eval_block};
use coordinator_plan::{
    FrameBound as PlanBound, FrameExclude, FrameUnits as PlanUnits, Window, WindowFuncKind,
};
use coordinator_types::{Collation, DataType, Result};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::memory::Reservation;
use crate::runtime::Runtime;

use super::engine::{unsigned_window_key, visit_unsigned_window_keys};
use super::{BlockWindowCursor, NO_OUTER, ranking};

/** Bounded unsigned keys can address the group accumulators directly. */
enum PartitionIds<'a> {
    Native(&'a [u64]),
    Mapped(Vec<u32>),
}

impl PartitionIds<'_> {
    fn visit(&self, mut row: impl FnMut(usize, usize)) {
        match self {
            Self::Native(ids) => ids
                .iter()
                .enumerate()
                .for_each(|(i, &id)| row(i, id as usize)),
            Self::Mapped(ids) => ids
                .iter()
                .enumerate()
                .for_each(|(i, &id)| row(i, id as usize)),
        }
    }

    fn gather<T>(&self, groups: &[T], value: impl Fn(&T) -> f64) -> Vec<f64> {
        match self {
            Self::Native(ids) => ids.iter().map(|&id| value(&groups[id as usize])).collect(),
            Self::Mapped(ids) => ids.iter().map(|&id| value(&groups[id as usize])).collect(),
        }
    }
}

/** Whole-partition aggregates share group IDs. Endpoints require only the smallest
 * or largest order key in each group, so the middle of a partition is never sorted. */
pub(super) fn partition_aggregates(
    w: &Window,
    rt: &Runtime,
    held: &mut Reservation,
    input: &Block,
) -> Result<Option<Block>> {
    rt.check_deadline()?;
    let Some(first) = w.functions.first() else {
        return Ok(None);
    };
    let [EvalExpr::Column(group_register)] = first.partition_by.as_slice() else {
        return Ok(None);
    };
    if !matches!(first.partition_types.as_slice(),[ty] if unsigned_window_key(ty)) {
        return Ok(None);
    }
    #[derive(Clone, Copy)]
    enum Reduction {
        Mean,
        Sum,
        First,
        Last,
    }
    let mut functions = Vec::new();
    for wf in &w.functions {
        if !matches!(wf.partition_by.as_slice(),[EvalExpr::Column(r)] if r==group_register)
            || wf.frame.exclude != FrameExclude::NoOthers
            || !matches!(wf.frame.start, PlanBound::UnboundedPreceding)
            || !(matches!(wf.frame.end, PlanBound::UnboundedFollowing)
                || (wf.order_by.is_empty()
                    && wf.frame.units == PlanUnits::Range
                    && matches!(wf.frame.end, PlanBound::CurrentRow)))
        {
            return Ok(None);
        }
        let WindowFuncKind::Aggregate(call) = &wf.kind else {
            return Ok(None);
        };
        let [EvalExpr::Column(argument)] = call.args.as_slice() else {
            return Ok(None);
        };
        if call.distinct
            || call.filter.is_some()
            || call.arg_types != [DataType::Float64]
            || call.bound.return_type != DataType::Float64
        {
            return Ok(None);
        }
        let reduction = if let Some(last) = call.bound.kernel.window_endpoint() {
            if last {
                Reduction::Last
            } else {
                Reduction::First
            }
        } else if wf.order_by.is_empty() && call.bound.kernel.supports_float64_window_mean() {
            Reduction::Mean
        } else if wf.order_by.is_empty() && call.bound.kernel.supports_float64_window_sum() {
            Reduction::Sum
        } else {
            return Ok(None);
        };
        let mut order = Vec::with_capacity(wf.order_by.len());
        for key in &wf.order_by {
            let EvalExpr::Column(r) = key.expr else {
                return Ok(None);
            };
            if !unsigned_window_key(&key.ty) {
                return Ok(None);
            }
            let Some((buffer, RowSelection::All)) = input.column(r)?.buffer() else {
                return Ok(None);
            };
            order.push((buffer.view().values, key.desc));
        }
        let Some((buffer, RowSelection::All)) = input.column(*argument)?.buffer() else {
            return Ok(None);
        };
        let ColumnView::Float64(values) = buffer.view().values else {
            return Ok(None);
        };
        functions.push((reduction, values, order));
    }
    let n = input.rows();
    if n > u32::MAX as usize {
        return Ok(None);
    }
    let keys = input.column(*group_register)?;
    let mut scratch = Reservation::new(rt.memory());
    let limit = n.min(65536);
    let dense_keys =
        keys.buffer().and_then(
            |(buffer, selection)| match (selection, buffer.view().values) {
                (RowSelection::All, ColumnView::UInt64(values)) => Some(values),
                _ => None,
            },
        );
    let (ids, groups) = if let Some((values, maximum)) = dense_keys.and_then(|values| {
        let maximum = values.iter().copied().max()?;
        (maximum < limit as u64).then_some((values, maximum))
    }) {
        (PartitionIds::Native(values), maximum as usize + 1)
    } else {
        scratch.grow((n * size_of::<u32>()) as u64)?;
        let mut ids = Vec::with_capacity(n);
        let mut dense = Vec::<u32>::new();
        let mut sparse = hashbrown::HashMap::new();
        let mut groups = 0u32;
        for r in 0..n {
            if r % 8192 == 0 {
                rt.check_deadline()?;
            }
            let key = keys.as_u64(r).expect("unsigned partition key");
            let group = if key < limit as u64 {
                if key as usize >= dense.len() {
                    let len = (key as usize + 1).next_power_of_two().min(limit);
                    scratch.grow(((len - dense.len()) * size_of::<u32>()) as u64)?;
                    dense.resize(len, u32::MAX);
                }
                &mut dense[key as usize]
            } else {
                sparse.entry(key).or_insert(u32::MAX)
            };
            if *group == u32::MAX {
                scratch.grow(size_of::<(u64, u32)>() as u64)?;
                *group = groups;
                groups += 1;
            }
            ids.push(*group);
        }
        (PartitionIds::Mapped(ids), groups as usize)
    };
    let mut columns = input.columns().to_vec();
    for (method, arg, order) in functions {
        rt.check_deadline()?;
        let mut state = Reservation::new(rt.memory());
        held.grow((n * size_of::<f64>()) as u64)?;
        let output = match method {
            Reduction::Mean => {
                // The row limit guarantees that a Float64 count is exact.
                // Keeping the sum and count together needs one group lookup per row.
                state.grow((groups * size_of::<[f64; 2]>()) as u64)?;
                let mut means = vec![[0.0; 2]; groups];
                ids.visit(|r, id| {
                    let group = &mut means[id];
                    group[0] += arg[r];
                    group[1] += 1.0;
                });
                for [sum, count] in &mut means {
                    if *count != 0.0 {
                        *sum /= *count;
                    }
                }
                ids.gather(&means, |group| group[0])
            }
            Reduction::Sum => {
                state.grow((groups * size_of::<f64>()) as u64)?;
                let mut sums = vec![0.0; groups];
                ids.visit(|r, id| sums[id] += arg[r]);
                ids.gather(&sums, |&sum| sum)
            }
            Reduction::First | Reduction::Last => {
                state.grow((groups * size_of::<u32>()) as u64)?;
                let mut positions = vec![u32::MAX; groups];
                let last = matches!(method, Reduction::Last);
                partition_endpoints(&ids, &order, last, &mut positions, rt)?;
                state.grow((groups * size_of::<f64>()) as u64)?;
                let mut values = vec![0.0; groups];
                for (v, r) in values.iter_mut().zip(positions) {
                    if r != u32::MAX {
                        *v = arg[r as usize];
                    }
                }
                ids.gather(&values, |&v| v)
            }
        };
        columns.push(Some(Column::new(Arc::new(ColumnBuffer::from_f64(output)))));
    }
    Ok(Some(Block::new(
        BlockWindowCursor::output_schema(w, input)?,
        columns,
        n,
    )?))
}

/**
 * Compute order-independent `RANGE BETWEEN CURRENT ROW AND CURRENT ROW` peer-group
 * sums and means directly by `(partition_key, order_key)` without sorting partitions
 * or constructing peer-run arrays.
 */
pub(super) fn peer_range_aggregates(
    w: &Window,
    rt: &Runtime,
    held: &mut Reservation,
    input: &Block,
) -> Result<Option<Block>> {
    rt.check_deadline()?;
    let [wf] = w.functions.as_slice() else {
        return Ok(None);
    };
    if wf.frame.units != PlanUnits::Range
        || wf.frame.exclude != FrameExclude::NoOthers
        || !matches!(wf.frame.start, PlanBound::CurrentRow)
        || !matches!(wf.frame.end, PlanBound::CurrentRow)
    {
        return Ok(None);
    }
    let WindowFuncKind::Aggregate(call) = &wf.kind else {
        return Ok(None);
    };
    if call.distinct
        || call.filter.is_some()
        || call.arg_types != [DataType::Float64]
        || call.bound.return_type != DataType::Float64
    {
        return Ok(None);
    }
    let is_mean = if call.bound.kernel.supports_float64_window_sum() {
        false
    } else if call.bound.kernel.supports_float64_window_mean() {
        true
    } else {
        return Ok(None);
    };
    let [EvalExpr::Column(arg_col)] = call.args.as_slice() else {
        return Ok(None);
    };
    let [EvalExpr::Column(part_col)] = wf.partition_by.as_slice() else {
        return Ok(None);
    };
    let [order_key] = wf.order_by.as_slice() else {
        return Ok(None);
    };
    let EvalExpr::Column(order_col) = order_key.expr else {
        return Ok(None);
    };
    if !unsigned_window_key(&order_key.ty) || wf.partition_collations != [Collation::Binary] {
        return Ok(None);
    }
    let part_ty = &wf.partition_types[0];
    let is_string_part = !part_ty.holds_null()
        && matches!(
            part_ty.remove_low_cardinality(),
            DataType::String | DataType::FixedString(_)
        );
    let is_unsigned_part = unsigned_window_key(part_ty);
    if !is_string_part && !is_unsigned_part {
        return Ok(None);
    }

    let Some((val_buf, RowSelection::All)) = input.column(*arg_col)?.buffer() else {
        return Ok(None);
    };
    let ColumnView::Float64(values) = val_buf.view().values else {
        return Ok(None);
    };
    if val_buf.view().nulls.is_some() {
        return Ok(None);
    }
    let n = input.rows();
    let order_column = input.column(order_col)?;
    let part_column = input.column(*part_col)?;

    let mut scratch = Reservation::batched(rt.memory());
    let mut order_vals = Vec::with_capacity(n);
    scratch.grow((n * size_of::<u64>()) as u64)?;
    let mut min_ord = u64::MAX;
    let mut max_ord = 0u64;
    visit_unsigned_window_keys(order_column, |_, v| {
        min_ord = min_ord.min(v);
        max_ord = max_ord.max(v);
        order_vals.push(v);
        Ok(())
    })?;

    // Map partition keys into dense IDs 0..num_parts.
    scratch.grow((n * size_of::<u32>()) as u64)?;
    let mut part_ids: Vec<u32> = Vec::with_capacity(n);
    let num_parts: usize = if is_string_part {
        let mut labels = hashbrown::HashMap::<Box<[u8]>, u32>::new();
        let mut label_cap = 0usize;
        if let Some(mapped) = part_column.map_string_cycles(|row, bytes| {
            if row & 8191 == 0 {
                rt.check_deadline()?;
            }
            if let Some(&id) = labels.get(bytes) {
                return Ok(id);
            }
            let id = labels.len() as u32;
            scratch.grow(bytes.len() as u64)?;
            labels.insert(Box::from(bytes), id);
            if labels.capacity() > label_cap {
                let delta = labels.capacity() - label_cap;
                label_cap = labels.capacity();
                scratch.grow((delta * (size_of::<(Box<[u8]>, u32)>() + 1)) as u64)?;
            }
            Ok(id)
        })? {
            part_ids = mapped;
        } else {
            let reader = part_column.string_reader();
            for row in 0..n {
                if row & 8191 == 0 {
                    rt.check_deadline()?;
                }
                let bytes = reader(row).expect("non-null string partition");
                let id = if let Some(&id) = labels.get(bytes) {
                    id
                } else {
                    let id = labels.len() as u32;
                    scratch.grow(bytes.len() as u64)?;
                    labels.insert(Box::from(bytes), id);
                    if labels.capacity() > label_cap {
                        let delta = labels.capacity() - label_cap;
                        label_cap = labels.capacity();
                        scratch.grow((delta * (size_of::<(Box<[u8]>, u32)>() + 1)) as u64)?;
                    }
                    id
                };
                part_ids.push(id);
            }
        }
        labels.len()
    } else {
        let mut map = hashbrown::HashMap::<u64, u32>::new();
        let mut map_cap = 0usize;
        visit_unsigned_window_keys(part_column, |row, k| {
            if row & 8191 == 0 {
                rt.check_deadline()?;
            }
            let next = map.len() as u32;
            let id = *map.entry(k).or_insert(next);
            if map.capacity() > map_cap {
                let delta = map.capacity() - map_cap;
                map_cap = map.capacity();
                scratch.grow((delta * (size_of::<(u64, u32)>() + 1)) as u64)?;
            }
            part_ids.push(id);
            Ok(())
        })?;
        map.len()
    };

    let span = if min_ord <= max_ord {
        (max_ord - min_ord).saturating_add(1) as usize
    } else {
        0
    };
    held.grow((n * size_of::<f64>()) as u64)?;
    let mut output = vec![0.0f64; n];

    const FLAT_PEER_CELLS: usize = 2_097_152;
    if span > 0 && num_parts.saturating_mul(span) <= FLAT_PEER_CELLS {
        let cells = num_parts * span;
        if is_mean {
            scratch.grow((cells * size_of::<(f64, u32)>()) as u64)?;
            let mut acc = vec![(0.0f64, 0u32); cells];
            for r in 0..n {
                if r & 8191 == 0 {
                    rt.check_deadline()?;
                }
                let idx = (part_ids[r] as usize) * span + ((order_vals[r] - min_ord) as usize);
                acc[idx].0 += values[r];
                acc[idx].1 += 1;
            }
            for (sum, cnt) in &mut acc {
                if *cnt != 0 {
                    *sum /= f64::from(*cnt);
                }
            }
            for r in 0..n {
                if r & 8191 == 0 {
                    rt.check_deadline()?;
                }
                let idx = (part_ids[r] as usize) * span + ((order_vals[r] - min_ord) as usize);
                output[r] = acc[idx].0;
            }
        } else {
            scratch.grow((cells * size_of::<f64>()) as u64)?;
            let mut sums = vec![0.0f64; cells];
            for r in 0..n {
                if r & 8191 == 0 {
                    rt.check_deadline()?;
                }
                let idx = (part_ids[r] as usize) * span + ((order_vals[r] - min_ord) as usize);
                sums[idx] += values[r];
            }
            for r in 0..n {
                if r & 8191 == 0 {
                    rt.check_deadline()?;
                }
                let idx = (part_ids[r] as usize) * span + ((order_vals[r] - min_ord) as usize);
                output[r] = sums[idx];
            }
        }
    } else if is_mean {
        let mut acc = hashbrown::HashMap::<(u32, u64), (f64, u32)>::new();
        let mut acc_cap = 0usize;
        for r in 0..n {
            if r & 8191 == 0 {
                rt.check_deadline()?;
            }
            let e = acc.entry((part_ids[r], order_vals[r])).or_insert((0.0, 0));
            e.0 += values[r];
            e.1 += 1;
            if acc.capacity() > acc_cap {
                let delta = acc.capacity() - acc_cap;
                acc_cap = acc.capacity();
                scratch.grow((delta * (size_of::<((u32, u64), (f64, u32))>() + 1)) as u64)?;
            }
        }
        for (sum, cnt) in acc.values_mut() {
            if *cnt != 0 {
                *sum /= f64::from(*cnt);
            }
        }
        for r in 0..n {
            if r & 8191 == 0 {
                rt.check_deadline()?;
            }
            output[r] = acc[&(part_ids[r], order_vals[r])].0;
        }
    } else {
        let mut sums = hashbrown::HashMap::<(u32, u64), f64>::new();
        let mut sums_cap = 0usize;
        for r in 0..n {
            if r & 8191 == 0 {
                rt.check_deadline()?;
            }
            *sums.entry((part_ids[r], order_vals[r])).or_insert(0.0) += values[r];
            if sums.capacity() > sums_cap {
                let delta = sums.capacity() - sums_cap;
                sums_cap = sums.capacity();
                scratch.grow((delta * (size_of::<((u32, u64), f64)>() + 1)) as u64)?;
            }
        }
        for r in 0..n {
            if r & 8191 == 0 {
                rt.check_deadline()?;
            }
            output[r] = sums[&(part_ids[r], order_vals[r])];
        }
    }

    let mut columns = input.columns().to_vec();
    columns.push(Some(Column::new(Arc::new(ColumnBuffer::from_f64(output)))));
    Ok(Some(Block::new(
        BlockWindowCursor::output_schema(w, input)?,
        columns,
        n,
    )?))
}

/**
 * Compute `ntile(k)` in two linear scans when the single unsigned `ORDER BY` key is
 * already monotonic in input row order, avoiding partition vectors and sorting.
 */
pub(super) fn presorted_ntile(
    w: &Window,
    env: Env<'_>,
    rt: &mut Runtime,
    held: &mut Reservation,
    input: &Block,
) -> Result<Option<Block>> {
    rt.check_deadline()?;
    let [wf] = w.functions.as_slice() else {
        return Ok(None);
    };
    let WindowFuncKind::Ntile(n_expr) = &wf.kind else {
        return Ok(None);
    };
    let [order_key] = wf.order_by.as_slice() else {
        return Ok(None);
    };
    let EvalExpr::Column(order_col) = order_key.expr else {
        return Ok(None);
    };
    if !unsigned_window_key(&order_key.ty) {
        return Ok(None);
    }
    let part_spec = match (
        wf.partition_by.as_slice(),
        wf.partition_types.as_slice(),
        wf.partition_collations.as_slice(),
    ) {
        ([expr], [ty], [Collation::Binary])
            if !ty.holds_null()
                && matches!(
                    ty.remove_low_cardinality(),
                    DataType::String | DataType::FixedString(_)
                ) =>
        {
            Some((expr, ty, true))
        }
        ([expr], [ty], [Collation::Binary]) if unsigned_window_key(ty) => Some((expr, ty, false)),
        _ => None,
    };
    let Some((part_expr, part_ty, is_string_part)) = part_spec else {
        return Ok(None);
    };

    // Verify input order column is already monotonic in O(n) without allocating.
    let order_column = input.column(order_col)?;
    let desc = order_key.desc;
    let is_monotonic = if let Some((buf, sel)) = order_column.buffer() {
        let view = buf.view();
        if view.nulls.is_some() {
            false
        } else {
            macro_rules! check_sorted {
                ($slice:expr) => {{
                    if let Some(dense) = sel.contiguous($slice) {
                        if desc {
                            dense.windows(2).all(|w| w[0] >= w[1])
                        } else {
                            dense.windows(2).all(|w| w[0] <= w[1])
                        }
                    } else {
                        false
                    }
                }};
            }
            match view.values {
                ColumnView::UInt8(v) => check_sorted!(v),
                ColumnView::UInt16(v) => check_sorted!(v),
                ColumnView::UInt32(v) => check_sorted!(v),
                ColumnView::UInt64(v) => check_sorted!(v),
                _ => false,
            }
        }
    } else {
        false
    };
    if !is_monotonic {
        return Ok(None);
    }

    let ntile_n = ranking::eval_ntile_n(n_expr, env, rt)?;
    let buckets_req = usize::try_from(ntile_n).unwrap_or(usize::MAX);
    let n = input.rows();
    let part_column = {
        let mut ctx = EvalCtx {
            rt,
            env,
            outer: NO_OUTER,
        };
        eval_block(part_expr, part_ty, input, &mut ctx)?
    };

    // Fast path for dictionary-encoded string partition columns: count and emit buckets
    // directly from compact codes without allocating a `Vec<u32>` or hashing strings.
    if is_string_part
        && let Some((buf, sel)) = part_column.buffer()
        && buf.view().nulls.is_none()
        && matches!(sel, RowSelection::All)
        && let ColumnView::Dictionary {
            keys,
            codes,
            nullable: false,
        } = buf.view().values
        && let ColumnView::Strings { ends, .. } = *keys
    {
        let dict_len = match ends {
            OffsetsView::U32(v) => v.len(),
            OffsetsView::U64(v) => v.len(),
        };
        let mut dict_scratch = Reservation::batched(rt.memory());
        dict_scratch.grow(
            (dict_len * (size_of::<usize>() * 2 + size_of::<(usize, usize, usize)>())) as u64,
        )?;
        let mut part_counts = vec![0usize; dict_len];
        macro_rules! run_dict_ntile {
            ($codes:expr) => {{
                for (i, &c) in $codes.iter().enumerate() {
                    if i & 8191 == 0 {
                        rt.check_deadline()?;
                    }
                    part_counts[c as usize] += 1;
                }
                let params: Vec<(usize, usize, usize)> = part_counts
                    .iter()
                    .map(|&len| {
                        let b = buckets_req.min(len).max(1);
                        let width = len / b;
                        let extra = len % b;
                        (width, extra, extra * (width + 1))
                    })
                    .collect();
                let mut seen = vec![0usize; dict_len];
                held.grow((n * size_of::<u64>()) as u64)?;
                let mut output = Vec::with_capacity(n);
                for (i, &c) in $codes.iter().enumerate() {
                    if i & 8191 == 0 {
                        rt.check_deadline()?;
                    }
                    let p = c as usize;
                    let pos = seen[p];
                    seen[p] = pos + 1;
                    let (width, extra, split) = params[p];
                    let bucket = if pos < split {
                        pos / (width + 1) + 1
                    } else {
                        extra + (pos - split) / width + 1
                    };
                    output.push(bucket as u64);
                }
                output
            }};
        }
        let output = match codes {
            CodesView::U8(c) => Some(run_dict_ntile!(c)),
            CodesView::U16(c) => Some(run_dict_ntile!(c)),
            _ => None,
        };
        if let Some(output) = output {
            let mut columns = input.columns().to_vec();
            columns.push(Some(Column::new(Arc::new(ColumnBuffer::from_u64(output)))));
            return Ok(Some(Block::new(
                BlockWindowCursor::output_schema(w, input)?,
                columns,
                n,
            )?));
        }
    }

    let mut scratch = Reservation::batched(rt.memory());
    scratch.grow((n * size_of::<u32>()) as u64)?;
    let mut part_ids: Vec<u32> = Vec::with_capacity(n);
    let mut part_counts: Vec<usize> = Vec::new();
    let mut counts_cap = 0usize;

    if is_string_part {
        let mut labels = hashbrown::HashMap::<Box<[u8]>, u32>::new();
        let mut label_cap = 0usize;
        if let Some(mapped) = part_column.map_string_cycles(|row, bytes| {
            if row & 8191 == 0 {
                rt.check_deadline()?;
            }
            if let Some(&id) = labels.get(bytes) {
                return Ok(id);
            }
            let id = labels.len() as u32;
            scratch.grow(bytes.len() as u64)?;
            labels.insert(Box::from(bytes), id);
            if labels.capacity() > label_cap {
                let delta = labels.capacity() - label_cap;
                label_cap = labels.capacity();
                scratch.grow((delta * (size_of::<(Box<[u8]>, u32)>() + 1)) as u64)?;
            }
            part_counts.push(0);
            if part_counts.capacity() > counts_cap {
                let delta = part_counts.capacity() - counts_cap;
                counts_cap = part_counts.capacity();
                scratch.grow((delta * size_of::<usize>()) as u64)?;
            }
            Ok(id)
        })? {
            for (i, &id) in mapped.iter().enumerate() {
                if i & 8191 == 0 {
                    rt.check_deadline()?;
                }
                part_counts[id as usize] += 1;
            }
            part_ids = mapped;
        } else {
            let reader = part_column.string_reader();
            for row in 0..n {
                if row & 8191 == 0 {
                    rt.check_deadline()?;
                }
                let bytes = reader(row).expect("non-null string partition");
                let id = if let Some(&id) = labels.get(bytes) {
                    id
                } else {
                    let id = labels.len() as u32;
                    scratch.grow(bytes.len() as u64)?;
                    labels.insert(Box::from(bytes), id);
                    if labels.capacity() > label_cap {
                        let delta = labels.capacity() - label_cap;
                        label_cap = labels.capacity();
                        scratch.grow((delta * (size_of::<(Box<[u8]>, u32)>() + 1)) as u64)?;
                    }
                    part_counts.push(0);
                    if part_counts.capacity() > counts_cap {
                        let delta = part_counts.capacity() - counts_cap;
                        counts_cap = part_counts.capacity();
                        scratch.grow((delta * size_of::<usize>()) as u64)?;
                    }
                    id
                };
                part_counts[id as usize] += 1;
                part_ids.push(id);
            }
        }
    } else {
        let mut map = hashbrown::HashMap::<u64, u32>::new();
        let mut map_cap = 0usize;
        visit_unsigned_window_keys(&part_column, |row, k| {
            if row & 8191 == 0 {
                rt.check_deadline()?;
            }
            let id = if let Some(&id) = map.get(&k) {
                id
            } else {
                let id = map.len() as u32;
                map.insert(k, id);
                if map.capacity() > map_cap {
                    let delta = map.capacity() - map_cap;
                    map_cap = map.capacity();
                    scratch.grow((delta * (size_of::<(u64, u32)>() + 1)) as u64)?;
                }
                part_counts.push(0);
                if part_counts.capacity() > counts_cap {
                    let delta = part_counts.capacity() - counts_cap;
                    counts_cap = part_counts.capacity();
                    scratch.grow((delta * size_of::<usize>()) as u64)?;
                }
                id
            };
            part_counts[id as usize] += 1;
            part_ids.push(id);
            Ok(())
        })?;
    }

    // Precompute (width, extra, split) per partition once, then assign buckets in one linear pass.
    scratch.grow(
        (part_counts.len() * (size_of::<(usize, usize, usize)>() + size_of::<usize>())) as u64,
    )?;
    let params: Vec<(usize, usize, usize)> = part_counts
        .iter()
        .map(|&len| {
            let b = buckets_req.min(len).max(1);
            let width = len / b;
            let extra = len % b;
            (width, extra, extra * (width + 1))
        })
        .collect();
    let mut seen = vec![0usize; part_counts.len()];
    held.grow((n * size_of::<u64>()) as u64)?;
    let mut output = Vec::with_capacity(n);
    for (i, &pid) in part_ids.iter().enumerate() {
        if i & 8191 == 0 {
            rt.check_deadline()?;
        }
        let p = pid as usize;
        let pos = seen[p];
        seen[p] = pos + 1;
        let (width, extra, split) = params[p];
        let bucket = if pos < split {
            pos / (width + 1) + 1
        } else {
            extra + (pos - split) / width + 1
        };
        output.push(bucket as u64);
    }

    let mut columns = input.columns().to_vec();
    columns.push(Some(Column::new(Arc::new(ColumnBuffer::from_u64(output)))));
    Ok(Some(Block::new(
        BlockWindowCursor::output_schema(w, input)?,
        columns,
        n,
    )?))
}

/** Compare the leading order column in its native width. Tied rows use the
 * remaining keys and then input order, including when all keys are equal. */
fn partition_endpoints(
    ids: &PartitionIds<'_>,
    order: &[(ColumnView<'_>, bool)],
    last: bool,
    positions: &mut [u32],
    rt: &Runtime,
) -> Result<()> {
    use std::cmp::Ordering;
    let Some(((leading, desc), tail)) = order.split_first() else {
        ids.visit(|r, id| {
            if last || positions[id] == u32::MAX {
                positions[id] = r as u32;
            }
        });
        return Ok(());
    };
    if let ColumnView::UInt32(keys) = leading
        && keys.len() < u32::MAX as usize
        && let Some(reverse_rows) = match tail {
            [] => Some(false),
            [(ColumnView::UInt64(ties), reverse)] if ties.windows(2).all(|w| w[0] < w[1]) => {
                Some(*reverse)
            }
            _ => None,
        }
    {
        // With a strictly increasing tie key its row number has the same order.
        // Combining both fields allows one minimum per partition without a
        // lookup of the winning input row. Both ends reserve the all-ones sentinel.
        let mut scratch = Reservation::new(rt.memory());
        scratch.grow((positions.len() * size_of::<u64>()) as u64)?;
        let mut best = vec![u64::MAX; positions.len()];
        let key_mask = if *desc ^ last { u32::MAX } else { 0 };
        let row_mask = if reverse_rows ^ last { u32::MAX } else { 0 };
        ids.visit(|row, id| {
            let high = u64::from(keys[row] ^ key_mask) << 32;
            let rank = high | u64::from((row as u32 + 1) ^ row_mask);
            best[id] = best[id].min(rank);
        });
        for (position, rank) in positions.iter_mut().zip(best) {
            if rank != u64::MAX {
                *position = ((rank as u32) ^ row_mask) - 1;
            }
        }
        return Ok(());
    }
    fn select(
        ids: &PartitionIds<'_>,
        positions: &mut [u32],
        last: bool,
        desc: bool,
        tail: &[(ColumnView<'_>, bool)],
        compare: impl Fn(usize, usize) -> Ordering,
    ) {
        ids.visit(|row, id| {
            let best = positions[id];
            if best != u32::MAX {
                let other = best as usize;
                let cmp = compare(row, other);
                let cmp = (if desc { cmp.reverse() } else { cmp }).then_with(|| {
                    tail.iter()
                        .find_map(|(column, desc)| {
                            let cmp = column.as_u64(row).cmp(&column.as_u64(other));
                            (!cmp.is_eq()).then_some(if *desc { cmp.reverse() } else { cmp })
                        })
                        .unwrap_or(Ordering::Greater)
                });
                if last != cmp.is_gt() {
                    return;
                }
            }
            positions[id] = row as u32;
        });
    }
    match leading {
        ColumnView::UInt8(v) => select(ids, positions, last, *desc, tail, |a, b| v[a].cmp(&v[b])),
        ColumnView::UInt16(v) => select(ids, positions, last, *desc, tail, |a, b| v[a].cmp(&v[b])),
        ColumnView::UInt32(v) => select(ids, positions, last, *desc, tail, |a, b| v[a].cmp(&v[b])),
        ColumnView::UInt64(v) => select(ids, positions, last, *desc, tail, |a, b| v[a].cmp(&v[b])),
        _ => select(ids, positions, last, *desc, tail, |a, b| {
            leading.as_u64(a).cmp(&leading.as_u64(b))
        }),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use coordinator_catalog::CatalogSnapshot;
    use coordinator_columns::BlockSchema;
    use coordinator_expr::{AggregateCall, SortKey};
    use coordinator_functions::FunctionRegistry;
    use coordinator_plan::{Plan, PlanNode, WindowFrame, WindowFunc};
    use coordinator_system::{ClientInfo, QueryCancellation, QueryId};
    use coordinator_types::{DatabaseId, ErrorCode, Value};

    use super::*;
    use crate::settings::QuerySettings;

    fn dummy_plan() -> Plan {
        Plan {
            root: PlanNode::SingleRow,
            result_columns: Vec::new(),
            result_types: Vec::new(),
            ctes: Vec::new(),
            subqueries: Vec::new(),
            mutates: false,
            generated: Vec::new(),
            triggers: Vec::new(),
        }
    }

    fn string_order_float_block(n: usize) -> Block {
        let schema = Arc::new(BlockSchema::new(vec![
            DataType::String,
            DataType::UInt64,
            DataType::Float64,
        ]));
        let part_col = Column::new(Arc::new(ColumnBuffer::from_string_rows(n, |i, out| {
            out.extend_from_slice(
                format!("partition-key-payload-{i:08}-padding-0123456789").as_bytes(),
            );
        })));
        let ord_col = Column::new(Arc::new(ColumnBuffer::from_u64(
            (0..n as u64).map(|i| i * 1_000_000).collect(),
        )));
        let val_col = Column::new(Arc::new(ColumnBuffer::from_f64(
            (0..n).map(|i| i as f64).collect(),
        )));
        Block::new(
            schema,
            vec![Some(part_col), Some(ord_col), Some(val_col)],
            n,
        )
        .unwrap()
    }

    #[test]
    fn peer_range_aggregates_enforces_memory_limit_and_cancellation() {
        let registry = FunctionRegistry::builtins();
        let func = registry.resolve_aggregate("sum", 1).unwrap();
        let bound = func
            .bind("sum", &[DataType::Float64], Collation::Binary)
            .unwrap();
        let window = Window {
            input: Box::new(PlanNode::SingleRow),
            functions: vec![WindowFunc {
                kind: WindowFuncKind::Aggregate(AggregateCall {
                    func,
                    bound,
                    params: Vec::new(),
                    args: vec![EvalExpr::Column(2)],
                    arg_types: vec![DataType::Float64],
                    arg_collations: vec![Collation::Binary],
                    distinct: false,
                    filter: None,
                    order_by: Vec::new(),
                }),
                return_type: DataType::Float64,
                partition_by: vec![EvalExpr::Column(0)],
                partition_collations: vec![Collation::Binary],
                partition_types: vec![DataType::String],
                order_by: vec![SortKey {
                    expr: EvalExpr::Column(1),
                    ty: DataType::UInt64,
                    desc: false,
                    nulls_first: Some(false),
                    collation: Collation::Binary,
                }],
                frame: WindowFrame {
                    units: PlanUnits::Range,
                    start: PlanBound::CurrentRow,
                    end: PlanBound::CurrentRow,
                    exclude: FrameExclude::NoOthers,
                },
            }],
        };
        let block = string_order_float_block(2048);

        // Cancelled runtime must fail immediately with QueryWasCancelled.
        let cancellation = QueryCancellation::default();
        cancellation.cancel();
        let mut rt = Runtime::new();
        rt.set_query_context(QueryId::random(), ClientInfo::default(), cancellation);
        let mut held = Reservation::new(rt.memory());
        let err = peer_range_aggregates(&window, &rt, &mut held, &block).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::QueryWasCancelled);

        // Tight memory limit must trip during partition/hash-map accumulation (not bypass it).
        let mut rt = Runtime::new();
        rt.set_query_settings(QuerySettings {
            max_query_memory: 32 * 1024,
            ..QuerySettings::default()
        });
        rt.start_statement_memory();
        let mut held = Reservation::new(rt.memory());
        let err = peer_range_aggregates(&window, &rt, &mut held, &block).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::QueryMemoryLimitExceeded);
    }

    #[test]
    fn presorted_ntile_enforces_memory_limit_and_cancellation() {
        let cat = CatalogSnapshot::single(DatabaseId::DEFAULT, vec![]);
        let plan = dummy_plan();
        let session = coordinator_storage::StorageSession::new(
            Arc::new(coordinator_storage::EngineRegistry::new()),
            Arc::new(coordinator_files::MemFiles::new()),
        );
        let env = Env::new(
            &cat,
            coordinator_storage::StorageSet { session: &session }.view(),
            &plan,
        );
        let window = Window {
            input: Box::new(PlanNode::SingleRow),
            functions: vec![WindowFunc {
                kind: WindowFuncKind::Ntile(EvalExpr::Literal(Value::UInt64(4))),
                return_type: DataType::UInt64,
                partition_by: vec![EvalExpr::Column(0)],
                partition_collations: vec![Collation::Binary],
                partition_types: vec![DataType::String],
                order_by: vec![SortKey {
                    expr: EvalExpr::Column(1),
                    ty: DataType::UInt64,
                    desc: false,
                    nulls_first: Some(false),
                    collation: Collation::Binary,
                }],
                frame: WindowFrame {
                    units: PlanUnits::Rows,
                    start: PlanBound::UnboundedPreceding,
                    end: PlanBound::UnboundedFollowing,
                    exclude: FrameExclude::NoOthers,
                },
            }],
        };
        let block = string_order_float_block(2048);

        let cancellation = QueryCancellation::default();
        cancellation.cancel();
        let mut rt = Runtime::new();
        rt.set_query_context(QueryId::random(), ClientInfo::default(), cancellation);
        let mut held = Reservation::new(rt.memory());
        let err = presorted_ntile(&window, env, &mut rt, &mut held, &block).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::QueryWasCancelled);

        let mut rt = Runtime::new();
        rt.set_query_settings(QuerySettings {
            max_query_memory: 32 * 1024,
            ..QuerySettings::default()
        });
        rt.start_statement_memory();
        let mut held = Reservation::new(rt.memory());
        let err = presorted_ntile(&window, env, &mut rt, &mut held, &block).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::QueryMemoryLimitExceeded);
    }
}
