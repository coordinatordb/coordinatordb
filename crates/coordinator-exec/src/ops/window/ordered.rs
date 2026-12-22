use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView, RowSelection};
use coordinator_expr::{EvalExpr, SortKey};
use coordinator_plan::{
    FrameBound as PlanBound, FrameExclude, FrameUnits as PlanUnits, Window, WindowFuncKind,
};
use coordinator_types::{Collation, DataType, Result};

use crate::memory::Reservation;
use crate::runtime::Runtime;

use super::engine::{
    integer_value, short_mean_argument, short_mean_value, visit_unsigned_window_keys,
};

pub(in crate::ops) struct OrderedWindow {
    pub(in crate::ops) partition: usize,
    pub(in crate::ops) descending: bool,
    pub(in crate::ops) retain: usize,
    pub(in crate::ops) argument: usize,
    pub(in crate::ops) bounds: (i64, i64),
    pub(in crate::ops) running_sum: bool,
}

/** Reuse window order when the outer sort requests the same partition and row keys. */
pub(in crate::ops) fn ordered_window(
    w: &Window,
    keys: &[SortKey],
    retain: Option<usize>,
) -> Option<OrderedWindow> {
    let [wf] = w.functions.as_slice() else {
        return None;
    };
    let WindowFuncKind::Aggregate(call) = &wf.kind else {
        return None;
    };
    let [EvalExpr::Column(partition)] = wf.partition_by.as_slice() else {
        return None;
    };
    let (first, rest) = keys.split_first()?;
    if wf.partition_types != [DataType::String]
        || wf.partition_collations != [Collation::Binary]
        || first.ty != DataType::String
        || first.collation != Collation::Binary
        || !matches!(first.expr, EvalExpr::Column(i) if i == *partition)
        || rest.len() != wf.order_by.len()
        || !crate::ops::block::same_order(rest, &wf.order_by)
        || !rest.iter().zip(&wf.order_by).all(|(key, original)| {
            key.ty == original.ty
                && matches!(key.expr, EvalExpr::Column(_))
                && (matches!(
                    key.ty,
                    DataType::UInt8
                        | DataType::UInt16
                        | DataType::UInt32
                        | DataType::UInt64
                        | DataType::Date
                        | DataType::DateTime(_)
                ))
        })
        || wf.frame.units != PlanUnits::Rows
        || wf.frame.exclude != FrameExclude::NoOthers
    {
        return None;
    }
    let offset = |bound: &PlanBound| match bound {
        PlanBound::CurrentRow => Some(0),
        PlanBound::Preceding(expr) | PlanBound::Following(expr) => {
            let EvalExpr::Literal(value) = expr else {
                return None;
            };
            let n = integer_value(value).filter(|n| (0..32).contains(n))?;
            Some(if matches!(bound, PlanBound::Preceding(_)) {
                -n
            } else {
                n
            })
        }
        _ => None,
    };
    let running_sum = !call.distinct
        && call.filter.is_none()
        && call.bound.kernel.supports_float64_window_sum()
        && call.arg_types == [DataType::Float64]
        && call.bound.return_type == DataType::Float64
        && matches!(wf.frame.start, PlanBound::UnboundedPreceding)
        && matches!(wf.frame.end, PlanBound::CurrentRow);
    let (argument, bounds) = if running_sum {
        let [EvalExpr::Column(arg)] = call.args.as_slice() else {
            return None;
        };
        (*arg, (0, 0))
    } else {
        (
            short_mean_argument(call)?,
            (offset(&wf.frame.start)?, offset(&wf.frame.end)?),
        )
    };
    if bounds.1 - bounds.0 >= 32 {
        return None;
    }
    Some(OrderedWindow {
        partition: *partition,
        descending: first.desc,
        retain: retain?,
        argument,
        running_sum,
        bounds,
    })
}

impl OrderedWindow {
    pub(super) fn output(
        &self,
        w: &Window,
        rt: &Runtime,
        held: &mut Reservation,
        block: Block,
        schema: Arc<BlockSchema>,
    ) -> Result<Block> {
        let wf = &w.functions[0];
        let partition = block.column(self.partition)?;
        let mean = block.column(self.argument)?;
        let mut scratch = Reservation::batched(rt.memory());
        scratch.grow(
            (block.rows() * (size_of::<u32>() + wf.order_by.len() * size_of::<u64>())) as u64,
        )?;
        let order_values = wf
            .order_by
            .iter()
            .map(|key| {
                let EvalExpr::Column(i) = key.expr else {
                    unreachable!("direct window order key")
                };
                let column = block.column(i)?;
                let mut values = Vec::with_capacity(block.rows());
                visit_unsigned_window_keys(column, |_, value| {
                    values.push(value);
                    Ok(())
                })?;
                Ok((key.desc, values))
            })
            .collect::<Result<Vec<_>>>()?;
        // A strictly ordered final key breaks ties in physical row order.
        // With a 32-bit leading key, the complete order then fits in one word.
        let packed = match (order_values.as_slice(), wf.order_by.first()) {
            ([(desc, leading), (tail_desc, tail)], Some(key))
                if scratch.limit() == 0
                    && matches!(key.ty, DataType::DateTime(_) | DataType::UInt32)
                    && tail
                        .windows(2)
                        .all(|v| if *tail_desc { v[0] > v[1] } else { v[0] < v[1] }) =>
            {
                Some((*desc, leading))
            }
            _ => None,
        };
        let mut index = hashbrown::HashMap::<&[u8], Vec<u32>>::new();
        let partition_key = partition.string_reader();
        for row in 0..block.rows() {
            if row % 8192 == 0 {
                rt.check_deadline()?;
            }
            let key = partition_key(row).expect("non-null string partition");
            match index.entry(key) {
                hashbrown::hash_map::Entry::Occupied(mut entry) => entry.get_mut().push(row as u32),
                hashbrown::hash_map::Entry::Vacant(entry) => {
                    scratch.grow((size_of::<&[u8]>() + size_of::<Vec<u32>>()) as u64)?;
                    entry.insert(vec![row as u32]);
                }
            }
        }
        let mut parts = index.into_iter().collect::<Vec<_>>();
        parts.sort_unstable_by(|(a, _), (b, _)| if self.descending { b.cmp(a) } else { a.cmp(b) });
        let mut retained = Vec::with_capacity(self.retain.min(block.rows()));
        let mut result = ColumnBuffer::new(&schema.types()[schema.len() - 1]);
        result.reserve(retained.capacity());
        for (_, mut rows) in parts {
            rt.check_deadline()?;
            let count = rows.len().min(self.retain - retained.len());
            if count == 0 {
                break;
            }
            let needed = rows
                .len()
                .min(count.saturating_add(self.bounds.1.max(0) as usize));
            let compare = |a: &u32, b: &u32| {
                for (desc, values) in &order_values {
                    let order = values[*a as usize].cmp(&values[*b as usize]);
                    if !order.is_eq() {
                        return if *desc { order.reverse() } else { order };
                    }
                }
                a.cmp(b)
            };
            if let Some((desc, leading)) = packed {
                let bytes = (rows.len() * size_of::<u64>()) as u64;
                scratch.grow(bytes)?;
                let mut keys: Vec<_> = rows
                    .iter()
                    .map(|&row| {
                        let key = leading[row as usize] as u32;
                        let key = if desc { !key } else { key };
                        (u64::from(key) << 32) | u64::from(row)
                    })
                    .collect();
                if needed < keys.len() {
                    keys.select_nth_unstable(needed);
                    keys.truncate(needed);
                }
                keys.sort_unstable();
                rows.truncate(needed);
                for (row, key) in rows.iter_mut().zip(keys) {
                    *row = key as u32;
                }
                scratch.shrink(bytes);
            } else {
                if needed < rows.len() {
                    rows.select_nth_unstable_by(needed, compare);
                    rows.truncate(needed);
                }
                rows.sort_unstable_by(compare);
            }
            let nullable = result.data_type().holds_null();
            if self.running_sum {
                let mut sum = 0.0;
                for &row in &rows[..count] {
                    sum += mean.as_f64(row as usize).expect("Float64 running sum");
                    result.push_f64(sum)?;
                }
            } else if let Some((buffer, selection)) = mean.buffer()
                && let ColumnView::Float64(values) = buffer.view().values
            {
                let view = buffer.view();
                for position in 0..count {
                    result.push(short_mean_value(
                        position,
                        rows.len(),
                        self.bounds,
                        nullable,
                        |i| {
                            let source = selection.source_row(rows[i] as usize);
                            (!view.is_null(source)).then(|| values[source])
                        },
                    ))?;
                }
            } else {
                for position in 0..count {
                    result.push(short_mean_value(
                        position,
                        rows.len(),
                        self.bounds,
                        nullable,
                        |i| mean.as_f64(rows[i] as usize),
                    ))?;
                }
            }
            retained.extend_from_slice(&rows[..count]);
        }
        held.grow(result.allocated_bytes() + (retained.len() * size_of::<u32>()) as u64)?;
        let input = block.selected(RowSelection::indices(retained))?;
        let mut columns = input.columns().to_vec();
        columns.push(Some(Column::new(Arc::new(result))));
        input.project(schema, columns)
    }
}
