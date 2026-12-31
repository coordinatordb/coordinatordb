/*! Native sum and average kernels, including decimal and temporal accumulators. */

use std::sync::Arc;

use coordinator_columns::{ColumnView, RowSelection};
use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, FnContext,
    GroupAggregate,
};
use coordinator_types::{
    Collation, DataType, DecimalWidth, Error, I256, Result, U256, Value, bf16_to_f32,
    decimal_to_f64, f16_to_f64, round_to_bf16, round_to_f16,
};

use super::bind_skipping_nulls;
use super::state::{read_array, read_u64, read_var_uint, write_var_uint};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::illegal_aggregate_argument;

/** Register the native sum, weighted average, and sum/count aggregates. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_aggregate("sum", Arity::Exact(1), Arc::new(Sum));
    reg.add_aggregate(
        "sumWithOverflow",
        Arity::Exact(1),
        Arc::new(SumWithOverflow),
    );
    reg.add_aggregate("avg", Arity::Exact(1), Arc::new(Avg));
    reg.add_aggregate("avgWeighted", Arity::Exact(2), Arc::new(AvgWeighted));
    reg.add_aggregate("sumCount", Arity::Exact(1), Arc::new(SumCount));
}

/**
 * The type of `sum` over values of `t`: the integers of up to 64 bits
 * sum as `Int64` or `UInt64` by sign (`Bool` as `UInt64`, `Enum` as `Int64`), the wider
 * integers as themselves, floats as `Float64`, and `Decimal(P, S)` as
 * `Decimal(38, S)`, or `Decimal(76, S)` past 38 digits; with the width it adds in.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for a type that is not a number or an `Enum`.
 */
fn sum_type(name: &str, t: &DataType) -> Result<(DataType, Adder)> {
    Ok(match t {
        DataType::Bool
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => (DataType::UInt64, Adder::U64),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Enum8(_)
        | DataType::Enum16(_) => (DataType::Int64, Adder::I64),
        DataType::UInt128 => (t.clone(), Adder::U128),
        DataType::Int128 => (t.clone(), Adder::I128),
        DataType::UInt256 => (t.clone(), Adder::U256),
        DataType::Int256 => (t.clone(), Adder::I256),
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
            (DataType::Float64, Adder::F64)
        }
        DataType::Decimal { precision, scale } if *precision <= 38 => (
            DataType::Decimal {
                precision: 38,
                scale: *scale,
            },
            Adder::I128,
        ),
        DataType::Decimal { scale, .. } => (
            DataType::Decimal {
                precision: 76,
                scale: *scale,
            },
            Adder::I256,
        ),
        t => return Err(illegal_aggregate_argument(name, t)),
    })
}

/** The widened scalar result type shared by array and map sum operations. */
pub(crate) fn sum_result_type(name: &str, ty: &DataType) -> Result<DataType> {
    sum_type(name, ty).map(|(result, _)| result)
}

/** `sum(X)`. */
#[derive(Debug)]
struct Sum;
impl AggregateFunction for Sum {
    fn bind(&self, name: &str, args: &[DataType], _: Collation) -> Result<BoundAggregate> {
        bind_skipping_nulls(args, |types| {
            let (result, adder) = sum_type(name, &types[0])?;
            Ok((result, Arc::new(SumKernel(adder))))
        })
    }

    /** Sums add up whatever the runs (a float sum up to its last bits). */
    fn merges_in_any_order(&self, _: &[DataType], _: Collation) -> bool {
        true
    }
}

/** `sum` bound to its argument's type: the width it adds in. */
#[derive(Debug)]
struct SumKernel(Adder);

impl AggregateKernel for SumKernel {
    fn can_skip_group(&self) -> bool {
        matches!(self.0, Adder::U64 | Adder::I64 | Adder::F64)
    }

    fn is_unsigned_sum(&self) -> bool {
        matches!(self.0, Adder::U64)
    }

    fn supports_float64_window_sum(&self) -> bool {
        matches!(self.0, Adder::F64)
    }

    fn supports_ordered_runs(&self) -> bool {
        matches!(self.0, Adder::U64 | Adder::I64 | Adder::F64)
    }

    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(SumAcc(self.0.zero()))
    }

    fn dense_distinct_groups(&self, types: &[DataType]) -> Option<Box<dyn GroupAggregate>> {
        matches!(self.0, Adder::U64)
            .then(|| super::collection::unsigned_distinct_sum_groups(types))
            .flatten()
    }

    fn dense_group_aggregate(&self) -> Option<Box<dyn GroupAggregate>> {
        if matches!(self.0, Adder::F64) {
            return Some(Box::<FloatGroups<false>>::default());
        }
        Some(Box::new(SumGroups {
            sums: Vec::new(),
            adder: self.0,
        }))
    }
}

/** Float accumulators share their representation across a block of groups. */
#[derive(Default)]
struct FloatGroups<const MEAN: bool> {
    sums: Vec<f64>,
    counts: Vec<u64>,
}

impl<const MEAN: bool> GroupAggregate for FloatGroups<MEAN> {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn float_totals(&mut self) -> Option<(&mut [f64], Option<&mut [u64]>, Option<&mut [bool]>)> {
        Some((
            &mut self.sums,
            MEAN.then_some(self.counts.as_mut_slice()),
            None,
        ))
    }

    fn add_groups(&mut self, count: usize) {
        let groups = self.sums.len() + count;
        self.sums.resize(groups, 0.0);
        if MEAN {
            self.counts.resize(groups, 0);
        }
    }

    fn groups(&self) -> usize {
        self.sums.len()
    }

    fn step_groups_block(
        &mut self,
        ids: &[u32],
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let column = &args[0];
        let mut count_rows = MEAN;
        if MEAN && let Some(groups) = super::repeated_groups(ids) {
            let cycle = &ids[..groups.len()];
            if self.sums.len() <= 64
                && let Some((buffer, selection)) = column.buffer()
                && let view = buffer.view()
                && view.nulls.is_none()
                && let ColumnView::Float64(values) = view.values
                && let Some(values) = selection.contiguous(values)
            {
                let mut seen = 0u64;
                let unique = cycle.iter().all(|&group| {
                    let bit = 1u64 << group;
                    let fresh = seen & bit == 0;
                    seen |= bit;
                    fresh
                });
                if unique {
                    // Each position has its own group. Adding a whole cycle at a
                    // time keeps the original addition order within every group.
                    let mut sums = [0.0; 64];
                    let slots = &mut sums[..cycle.len()];
                    for (sum, &group) in slots.iter_mut().zip(cycle) {
                        *sum = self.sums[group as usize];
                    }
                    for chunk in values.chunks(cycle.len()) {
                        for (sum, &value) in slots.iter_mut().zip(chunk) {
                            *sum += value;
                        }
                    }
                    for ((group, rows), &sum) in groups.zip(slots.iter()) {
                        self.sums[group] = sum;
                        self.counts[group] = self.counts[group].wrapping_add(rows);
                    }
                    return Ok(());
                }
            }
            for (group, rows) in groups {
                self.counts[group] = self.counts[group].wrapping_add(rows);
            }
            count_rows = false;
        }
        let mut add = |group: u32, value: f64| {
            self.sums[group as usize] += value;
            if count_rows {
                self.counts[group as usize] = self.counts[group as usize].wrapping_add(1);
            }
        };
        if let Some((buffer, selection)) = column.buffer() {
            let view = buffer.view();
            if !selected_has_nulls(view.nulls, selection) {
                macro_rules! step {
                    ($values:expr) => {{
                        if let Some(values) = selection.contiguous($values) {
                            for (&group, &value) in ids.iter().zip(values) {
                                add(group, f64::from(value));
                            }
                        } else {
                            for (row, &group) in ids.iter().enumerate() {
                                add(group, f64::from($values[selection.source_row(row)]));
                            }
                        }
                        return Ok(());
                    }};
                }
                match view.values {
                    ColumnView::Float64(values) => step!(values),
                    ColumnView::Float32(values) => step!(values),
                    _ => {}
                }
            }
        }
        for (row, &group) in ids.iter().enumerate() {
            add(group, column.value(row)?.as_f64().unwrap_or_default());
        }
        Ok(())
    }

    fn step_runs(
        &mut self,
        ids: &[u32],
        bounds: &[u32],
        args: &[coordinator_columns::Column],
        ctx: &mut dyn FnContext,
    ) -> Result<()> {
        if let Some((buffer, selection)) = args[0].buffer()
            && let view = buffer.view()
            && view.nulls.is_none()
        {
            macro_rules! fold_runs {
                ($values:expr) => {
                    if let Some(values) = selection.contiguous($values) {
                        for (&group, range) in ids.iter().zip(bounds.windows(2)) {
                            let group = group as usize;
                            let run = &values[range[0] as usize..range[1] as usize];
                            let mut s0 = 0.0f64;
                            let mut s1 = 0.0f64;
                            let mut s2 = 0.0f64;
                            let mut s3 = 0.0f64;
                            let chunks = run.chunks_exact(4);
                            let rem = chunks.remainder();
                            for c in chunks {
                                s0 += f64::from(c[0]);
                                s1 += f64::from(c[1]);
                                s2 += f64::from(c[2]);
                                s3 += f64::from(c[3]);
                            }
                            let mut total = (s0 + s1) + (s2 + s3);
                            for &v in rem {
                                total += f64::from(v);
                            }
                            self.sums[group] += total;
                            if MEAN {
                                self.counts[group] =
                                    self.counts[group].wrapping_add(run.len() as u64);
                            }
                        }
                        return Ok(());
                    }
                    if let RowSelection::Indices(indices) = selection {
                        for (&group, range) in ids.iter().zip(bounds.windows(2)) {
                            let group = group as usize;
                            let run = &indices[range[0] as usize..range[1] as usize];
                            let mut total = 0.0f64;
                            for &src in run {
                                total += f64::from($values[src as usize]);
                            }
                            self.sums[group] += total;
                            if MEAN {
                                self.counts[group] =
                                    self.counts[group].wrapping_add(run.len() as u64);
                            }
                        }
                        return Ok(());
                    }
                };
            }
            match view.values {
                ColumnView::Float64(values) => {
                    fold_runs!(values);
                }
                ColumnView::Float32(values) => {
                    fold_runs!(values);
                }
                _ => {}
            }
        }
        let mut expanded = Vec::with_capacity(bounds.last().copied().unwrap_or(0) as usize);
        for (&id, &end) in ids.iter().zip(&bounds[1..]) {
            expanded.resize(end as usize, id);
        }
        self.step_groups_block(&expanded, args, ctx)
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<Self>()
            .ok_or_else(|| Error::internal("floating-point group state types differ"))?;
        for &(from, to) in pairs {
            self.sums[to as usize] += other.sums[from as usize];
            if MEAN {
                self.counts[to as usize] =
                    self.counts[to as usize].wrapping_add(other.counts[from as usize]);
            }
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        let sum = self.sums[group];
        Ok(Value::Float64(if MEAN {
            sum / self.counts[group] as f64
        } else {
            sum
        }))
    }

    fn numeric_results(
        &self,
        range: std::ops::Range<usize>,
    ) -> Option<coordinator_columns::ColumnBuffer> {
        let values = if MEAN {
            self.sums[range.clone()]
                .iter()
                .zip(&self.counts[range])
                .map(|(&sum, &count)| sum / count as f64)
                .collect()
        } else {
            self.sums[range].to_vec()
        };
        Some(coordinator_columns::ColumnBuffer::from_f64(values))
    }

    fn heap_bytes(&self) -> usize {
        self.sums.capacity() * size_of::<f64>() + self.counts.capacity() * size_of::<u64>()
    }
}

struct SumGroups {
    sums: Vec<Running>,
    adder: Adder,
}

impl GroupAggregate for SumGroups {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn add_groups(&mut self, count: usize) {
        self.sums
            .extend(std::iter::repeat_with(|| self.adder.zero()).take(count));
    }

    fn groups(&self) -> usize {
        self.sums.len()
    }

    fn step_groups_block(
        &mut self,
        group_ids: &[u32],
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        if let Some(value) = args[0].constant_value() {
            if let (Adder::U64, Value::UInt64(amount)) = (self.adder, value)
                && let Some(groups) = super::repeated_groups(group_ids)
            {
                for (group, occurrences) in groups {
                    self.sums[group].add_u64(amount.wrapping_mul(occurrences));
                }
            } else {
                for &group in group_ids {
                    self.sums[group as usize].add(value);
                }
            }
            return Ok(());
        }
        if step_dense_sums(&mut self.sums, group_ids, &args[0]) {
            return Ok(());
        }
        for (row, &group) in group_ids.iter().enumerate() {
            self.sums[group as usize].add_column(&args[0], row)?;
        }
        Ok(())
    }

    fn step_runs(
        &mut self,
        ids: &[u32],
        bounds: &[u32],
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        if let Some((buffer, selection)) = args[0].buffer() {
            let view = buffer.view();
            let offset = match selection {
                RowSelection::All => Some(0),
                RowSelection::Range { start, .. } => Some(*start as usize),
                RowSelection::Indices(_) => None,
            };
            if let Some(offset) = offset
                && view.nulls.is_none()
            {
                macro_rules! fold_runs {
                    ($values:expr, $method:ident, $ty:ty) => {{
                        for (&id, range) in ids.iter().zip(bounds.windows(2)) {
                            let values =
                                &$values[offset + range[0] as usize..offset + range[1] as usize];
                            let total = values
                                .iter()
                                .fold(0 as $ty, |s, &v| s.wrapping_add(v as $ty));
                            self.sums[id as usize].$method(total);
                        }
                        return Ok(());
                    }};
                }
                match (self.adder, view.values) {
                    (Adder::U64, ColumnView::UInt8(v)) => fold_runs!(v, add_u64, u64),
                    (Adder::U64, ColumnView::UInt16(v)) => fold_runs!(v, add_u64, u64),
                    (Adder::U64, ColumnView::UInt32(v)) => fold_runs!(v, add_u64, u64),
                    (Adder::U64, ColumnView::UInt64(v)) => fold_runs!(v, add_u64, u64),
                    (Adder::I64, ColumnView::Int8(v)) => fold_runs!(v, add_i64, i64),
                    (Adder::I64, ColumnView::Int16(v)) => fold_runs!(v, add_i64, i64),
                    (Adder::I64, ColumnView::Int32(v)) => fold_runs!(v, add_i64, i64),
                    (Adder::I64, ColumnView::Int64(v)) => fold_runs!(v, add_i64, i64),
                    (Adder::I128, ColumnView::Int32(v)) => fold_runs!(v, add_i128, i128),
                    (Adder::I128, ColumnView::Int64(v)) => fold_runs!(v, add_i128, i128),
                    (Adder::I128, ColumnView::Int128(v)) => fold_runs!(v, add_i128, i128),
                    (Adder::U128, ColumnView::UInt128(v)) => fold_runs!(v, add_u128, u128),
                    _ => {}
                }
            }
        }
        for (&id, range) in ids.iter().zip(bounds.windows(2)) {
            let (start, end) = (range[0] as usize, range[1] as usize);
            let sum = &mut self.sums[id as usize];
            for row in start..end {
                sum.add_column(&args[0], row)?;
            }
        }
        Ok(())
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<SumGroups>()
            .ok_or_else(|| Error::internal("sum group state types differ"))?;
        for &(from, target) in pairs {
            self.sums[target as usize].add_running(other.sums[from as usize]);
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        Ok(self.sums[group].value())
    }

    fn heap_bytes(&self) -> usize {
        self.sums.capacity() * std::mem::size_of::<Running>()
    }
}

/** The running `sum` of one group. */
struct SumAcc(Running);

impl AggregateAccumulator for SumAcc {
    fn step_masked(
        &mut self,
        value: &coordinator_columns::Column,
        mask: &coordinator_columns::Column,
    ) -> bool {
        let Running::F64(sum) = &mut self.0 else {
            return false;
        };
        let Some((total, count)) = masked_float_sum(value, mask) else {
            return false;
        };
        if count != 0 {
            *sum += total;
        }
        true
    }

    fn step_f64_sum_count(&mut self, sum: f64, count: u64) -> bool {
        let Running::F64(total) = &mut self.0 else {
            return false;
        };
        if count != 0 {
            *total += sum;
        }
        true
    }

    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        self.0.add(&args[0]);
        Ok(())
    }

    fn step_block(
        &mut self,
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let column = &args[0];
        if let Some((buffer, selection)) = column.buffer() {
            let view = buffer.view();
            macro_rules! sum_narrow {
                ($sum:expr, $values:expr, $wide:ty) => {{
                    let values = $values;
                    let dense = match selection {
                        RowSelection::All => Some(values),
                        RowSelection::Range { start, end } => {
                            Some(&values[*start as usize..*end as usize])
                        }
                        RowSelection::Indices(_) => None,
                    };
                    if view.nulls.is_none()
                        && let Some(values) = dense
                    {
                        let total = values
                            .iter()
                            .fold(0 as $wide, |sum, &value| sum.wrapping_add(value as $wide));
                        *$sum = $sum.wrapping_add(total);
                    } else if view.nulls.is_none()
                        && let RowSelection::Indices(indices) = selection
                    {
                        let total = indices.iter().fold(0 as $wide, |sum, &row| {
                            sum.wrapping_add(values[row as usize] as $wide)
                        });
                        *$sum = $sum.wrapping_add(total);
                    } else {
                        crate::selection::for_each_selected(values.len(), selection, |source| {
                            if !view.is_null(source) {
                                *$sum = $sum.wrapping_add(values[source] as $wide);
                            }
                        });
                    }
                    return Ok(());
                }};
            }
            match (&mut self.0, &view.values) {
                (Running::U64(sum), ColumnView::UInt8(values)) => sum_narrow!(sum, *values, u64),
                (Running::U64(sum), ColumnView::UInt16(values)) => sum_narrow!(sum, *values, u64),
                (Running::U64(sum), ColumnView::UInt32(values)) => sum_narrow!(sum, *values, u64),
                (Running::I128(sum), ColumnView::Int32(values)) => sum_narrow!(sum, *values, i128),
                (Running::I128(sum), ColumnView::Int64(values)) => sum_narrow!(sum, *values, i128),
                (Running::I128(sum), ColumnView::Int128(values)) => sum_narrow!(sum, *values, i128),
                (Running::I64(sum), ColumnView::Int8(values)) => sum_narrow!(sum, *values, i64),
                (Running::I64(sum), ColumnView::Int16(values)) => sum_narrow!(sum, *values, i64),
                (Running::I64(sum), ColumnView::Int32(values)) => sum_narrow!(sum, *values, i64),
                (Running::F64(sum), ColumnView::Float64(values)) => {
                    if view.nulls.is_none() {
                        *sum += sum_f64_selected(values, selection);
                    } else {
                        crate::selection::for_each_selected(values.len(), selection, |source| {
                            if !view.is_null(source) {
                                *sum += values[source];
                            }
                        });
                    }
                    return Ok(());
                }
                (Running::U64(sum), ColumnView::UInt64(values)) => {
                    if view.nulls.is_none()
                        && matches!(selection, coordinator_columns::RowSelection::All)
                    {
                        *sum = sum.wrapping_add(sum_u64_values(values));
                    } else {
                        crate::selection::for_each_selected(values.len(), selection, |source| {
                            if !view.is_null(source) {
                                *sum = sum.wrapping_add(values[source]);
                            }
                        });
                    }
                    return Ok(());
                }
                (Running::I64(sum), ColumnView::Int64(values)) => {
                    crate::selection::for_each_selected(values.len(), selection, |source| {
                        if !view.is_null(source) {
                            *sum = sum.wrapping_add(values[source]);
                        }
                    });
                    return Ok(());
                }
                _ => {}
            }
            for row in 0..column.len() {
                let source = selection.source_row(row);
                if view.is_null(source) {
                    continue;
                }
                if let Some(value) = view.as_f64(source) {
                    if let Running::F64(sum) = &mut self.0 {
                        *sum += value;
                        continue;
                    }
                    self.0.add(&Value::Float64(value));
                } else if matches!(&self.0, Running::F64(_)) {
                    self.0.add(&column.value(row)?);
                } else if matches!(
                    &self.0,
                    Running::U64(_) | Running::U128(_) | Running::U256(_)
                ) {
                    if let Some(value) = view.as_u64(source) {
                        self.0.add(&Value::UInt64(value));
                    } else {
                        self.0.add(&column.value(row)?);
                    }
                } else if let Some(value) = view.as_i64(source) {
                    self.0.add(&Value::Int64(value));
                } else {
                    self.0.add(&column.value(row)?);
                }
            }
            return Ok(());
        }
        if let (Running::U64(sum), Some(Value::UInt64(value))) =
            (&mut self.0, column.constant_value())
        {
            // Repeated unsigned addition wraps exactly like multiplication by the row count.
            *sum = sum.wrapping_add(value.wrapping_mul(column.len() as u64));
            return Ok(());
        }
        for row in 0..column.len() {
            self.0.add(&column.value(row)?);
        }
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(self.0.value())
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        self.0.write(out);
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        self.0.merge(input)
    }

    fn heap_bytes(&self) -> usize {
        0
    }
}

/**
 * `sumWithOverflow(X)`: a sum accumulated in the argument's physical type. The result
 * keeps that type except Bool -> UInt8 and Enum8/16 -> Int8/16.
 */
#[derive(Debug)]
struct SumWithOverflow;

impl AggregateFunction for SumWithOverflow {
    fn bind(&self, name: &str, args: &[DataType], _: Collation) -> Result<BoundAggregate> {
        bind_skipping_nulls(args, |types| {
            let ty = &types[0];
            let kind = OverflowKind::of(name, ty)?;
            let result = match ty {
                DataType::Bool => DataType::UInt8,
                DataType::Enum8(_) => DataType::Int8,
                DataType::Enum16(_) => DataType::Int16,
                ty => ty.clone(),
            };
            Ok((result, Arc::new(OverflowKernel(kind))))
        })
    }

    /** Modular integer sums associate exactly; float sums associate up to their last bits. */
    fn merges_in_any_order(&self, _: &[DataType], _: Collation) -> bool {
        true
    }
}

/** The physical width and rounding rule of one `sumWithOverflow` call. */
#[derive(Debug, Clone, Copy)]
enum OverflowKind {
    U8,
    U16,
    U32,
    U64,
    I8,
    I16,
    I32,
    I64,
    U128,
    I128,
    U256,
    I256,
    F16,
    F32,
    BF16,
    F64,
}

impl OverflowKind {
    /** Resolve the native accumulator for `ty`, including Decimal storage and enum backing. */
    fn of(name: &str, ty: &DataType) -> Result<OverflowKind> {
        Ok(match ty {
            DataType::Bool | DataType::UInt8 => OverflowKind::U8,
            DataType::UInt16 => OverflowKind::U16,
            DataType::UInt32 => OverflowKind::U32,
            DataType::UInt64 => OverflowKind::U64,
            DataType::Enum8(_) | DataType::Int8 => OverflowKind::I8,
            DataType::Enum16(_) | DataType::Int16 => OverflowKind::I16,
            DataType::Int32 => OverflowKind::I32,
            DataType::Int64 => OverflowKind::I64,
            DataType::UInt128 => OverflowKind::U128,
            DataType::Int128 => OverflowKind::I128,
            DataType::UInt256 => OverflowKind::U256,
            DataType::Int256 => OverflowKind::I256,
            DataType::Float16 => OverflowKind::F16,
            DataType::BFloat16 => OverflowKind::BF16,
            DataType::Float32 => OverflowKind::F32,
            DataType::Float64 => OverflowKind::F64,
            DataType::Decimal { .. } => match ty.decimal_width() {
                Some(DecimalWidth::W32) => OverflowKind::I32,
                Some(DecimalWidth::W64) => OverflowKind::I64,
                Some(DecimalWidth::W128) => OverflowKind::I128,
                Some(DecimalWidth::W256) => OverflowKind::I256,
                None => return Err(illegal_aggregate_argument(name, ty)),
            },
            _ => return Err(illegal_aggregate_argument(name, ty)),
        })
    }

    /** The zero of this accumulator's working representation. */
    fn zero(self) -> Running {
        match self {
            OverflowKind::U8 | OverflowKind::U16 | OverflowKind::U32 | OverflowKind::U64 => {
                Running::U64(0)
            }
            OverflowKind::I8 | OverflowKind::I16 | OverflowKind::I32 | OverflowKind::I64 => {
                Running::I64(0)
            }
            OverflowKind::U128 => Running::U128(0),
            OverflowKind::I128 => Running::I128(0),
            OverflowKind::U256 => Running::U256(U256::ZERO),
            OverflowKind::I256 => Running::I256(I256::ZERO),
            OverflowKind::F16 | OverflowKind::F32 | OverflowKind::BF16 | OverflowKind::F64 => {
                Running::F64(0.0)
            }
        }
    }

    /** Add one value, rounding floating-point accumulators at their native width. */
    fn add(self, sum: &mut Running, value: &Value) {
        match (self, sum) {
            (OverflowKind::F16, Running::F64(sum)) => {
                *sum = round_to_f16(*sum + value.as_f64().unwrap_or_default());
            }
            (OverflowKind::F32, Running::F64(sum)) => {
                *sum = (*sum as f32 + value.as_f64().unwrap_or_default() as f32) as f64;
            }
            (OverflowKind::BF16, Running::F64(sum)) => {
                *sum = round_to_bf16(*sum + value.as_f64().unwrap_or_default());
            }
            (_, sum) => sum.add(value),
        }
    }

    /** Return the working sum cut back to the argument's physical representation. */
    fn value(self, sum: Running) -> Value {
        match (self, sum) {
            (OverflowKind::U8, Running::U64(sum)) => Value::UInt64((sum as u8).into()),
            (OverflowKind::U16, Running::U64(sum)) => Value::UInt64((sum as u16).into()),
            (OverflowKind::U32, Running::U64(sum)) => Value::UInt64((sum as u32).into()),
            (OverflowKind::I8, Running::I64(sum)) => Value::Int64((sum as i8).into()),
            (OverflowKind::I16, Running::I64(sum)) => Value::Int64((sum as i16).into()),
            (OverflowKind::I32, Running::I64(sum)) => Value::Int64((sum as i32).into()),
            (OverflowKind::F16, Running::F64(sum)) => Value::Float64(round_to_f16(sum)),
            (OverflowKind::F32, Running::F64(sum)) => Value::Float64((sum as f32).into()),
            (OverflowKind::BF16, Running::F64(sum)) => Value::Float64(round_to_bf16(sum)),
            (_, sum) => sum.value(),
        }
    }

    /** Serialize in the engine's width for this accumulator, not the working Rust width. */
    fn write(self, sum: Running, out: &mut Vec<u8>) {
        match (self, sum) {
            (OverflowKind::U8, Running::U64(sum)) => out.push(sum as u8),
            (OverflowKind::U16, Running::U64(sum)) => {
                out.extend_from_slice(&(sum as u16).to_le_bytes());
            }
            (OverflowKind::U32, Running::U64(sum)) => {
                out.extend_from_slice(&(sum as u32).to_le_bytes());
            }
            (OverflowKind::I8, Running::I64(sum)) => out.push(sum as i8 as u8),
            (OverflowKind::I16, Running::I64(sum)) => {
                out.extend_from_slice(&(sum as i16).to_le_bytes());
            }
            (OverflowKind::I32, Running::I64(sum)) => {
                out.extend_from_slice(&(sum as i32).to_le_bytes());
            }
            (OverflowKind::F16, Running::F64(sum)) => {
                out.extend_from_slice(&coordinator_types::f16_from_f64(sum).to_le_bytes());
            }
            (OverflowKind::F32, Running::F64(sum)) => {
                out.extend_from_slice(&(sum as f32).to_le_bytes());
            }
            (OverflowKind::BF16, Running::F64(sum)) => {
                out.extend_from_slice(&coordinator_types::bf16_from_f64(sum).to_le_bytes());
            }
            (_, sum) => sum.write(out),
        }
    }

    /** Whether the ordinary running-sum reader consumes this state's complete representation. */
    fn merges_running(self) -> bool {
        matches!(
            self,
            OverflowKind::U64
                | OverflowKind::I64
                | OverflowKind::U128
                | OverflowKind::I128
                | OverflowKind::U256
                | OverflowKind::I256
                | OverflowKind::F64
        )
    }
}

/** Validate that `ty` has a native-width wrapping sum accumulator. */
pub(crate) fn check_overflow_type(name: &str, ty: &DataType) -> Result<()> {
    OverflowKind::of(name, ty).map(|_| ())
}

/** Add two values at `ty`'s native width, retaining its physical result representation. */
pub(crate) fn overflow_sum_value(ty: &DataType, left: &Value, right: &Value) -> Result<Value> {
    let kind = OverflowKind::of("sumMapWithOverflow", ty)?;
    let mut sum = kind.zero();
    kind.add(&mut sum, left);
    kind.add(&mut sum, right);
    Ok(kind.value(sum))
}

/** `sumWithOverflow` bound to one native width. */
#[derive(Debug)]
struct OverflowKernel(OverflowKind);

impl AggregateKernel for OverflowKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(OverflowAcc {
            kind: self.0,
            sum: self.0.zero(),
        })
    }
}

/** A wrapping sum with no retained heap outside its fixed-width accumulator. */
struct OverflowAcc {
    kind: OverflowKind,
    sum: Running,
}

impl OverflowAcc {
    /** Merge a narrow floating-point state through the same rounding path as a row. */
    fn merge_narrow(&mut self, input: &mut &[u8]) -> Result<()> {
        let value = match self.kind {
            OverflowKind::U8 => Value::UInt64(read_array::<1>(input)?[0].into()),
            OverflowKind::U16 => Value::UInt64(u16::from_le_bytes(read_array(input)?).into()),
            OverflowKind::U32 => Value::UInt64(u32::from_le_bytes(read_array(input)?).into()),
            OverflowKind::I8 => Value::Int64((read_array::<1>(input)?[0] as i8).into()),
            OverflowKind::I16 => Value::Int64(i16::from_le_bytes(read_array(input)?).into()),
            OverflowKind::I32 => Value::Int64(i32::from_le_bytes(read_array(input)?).into()),
            OverflowKind::F16 => Value::Float64(f16_to_f64(u16::from_le_bytes(read_array(input)?))),
            OverflowKind::F32 => Value::Float64(f32::from_le_bytes(read_array(input)?).into()),
            OverflowKind::BF16 => {
                Value::Float64(bf16_to_f32(u16::from_le_bytes(read_array(input)?)).into())
            }
            _ => {
                return Err(coordinator_types::Error::internal(
                    "invalid narrow sum state",
                ));
            }
        };
        self.kind.add(&mut self.sum, &value);
        Ok(())
    }
}

impl AggregateAccumulator for OverflowAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        self.kind.add(&mut self.sum, &args[0]);
        Ok(())
    }

    fn step_block(
        &mut self,
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let column = &args[0];
        for row in 0..column.len() {
            if column.is_null(row) {
                continue;
            }
            if matches!(
                self.kind,
                OverflowKind::F16 | OverflowKind::F32 | OverflowKind::BF16
            ) {
                self.kind.add(
                    &mut self.sum,
                    &Value::Float64(column.as_f64(row).unwrap_or_default()),
                );
            } else if unsigned_kind(self.kind) {
                if let Some(value) = column.as_u64(row) {
                    self.sum.add_u64(value);
                } else {
                    self.kind.add(&mut self.sum, &column.value(row)?);
                }
            } else if matches!(self.kind, OverflowKind::F64) {
                if let Some(value) = column.as_f64(row) {
                    self.sum.add_f64(value);
                } else {
                    self.kind.add(&mut self.sum, &column.value(row)?);
                }
            } else if let Some(value) = column.as_i64(row) {
                self.sum.add_i64(value);
            } else {
                self.kind.add(&mut self.sum, &column.value(row)?);
            }
        }
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(self.kind.value(self.sum))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        self.kind.write(self.sum, out);
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        if self.kind.merges_running() {
            self.sum.merge(input)
        } else {
            self.merge_narrow(input)
        }
    }

    fn heap_bytes(&self) -> usize {
        0
    }
}

/** `avg(X)`. */
#[derive(Debug)]
struct Avg;
impl AggregateFunction for Avg {
    fn bind(&self, name: &str, args: &[DataType], _: Collation) -> Result<BoundAggregate> {
        bind_skipping_nulls(args, |types| {
            let t = &types[0];
            let (result, adder, mean) = match t {
                DataType::Bool
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64 => (DataType::Float64, Adder::U64, Mean::Float { scale: 0 }),
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                    (DataType::Float64, Adder::I64, Mean::Float { scale: 0 })
                }
                DataType::UInt128 => (DataType::Float64, Adder::U128, Mean::Float { scale: 0 }),
                DataType::Int128 => (DataType::Float64, Adder::I128, Mean::Float { scale: 0 }),
                DataType::UInt256 => (DataType::Float64, Adder::U256, Mean::Float { scale: 0 }),
                DataType::Int256 => (DataType::Float64, Adder::I256, Mean::Float { scale: 0 }),
                DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
                    (DataType::Float64, Adder::F64, Mean::Float { scale: 0 })
                }
                DataType::Decimal { precision, scale } => {
                    let adder = if *precision <= 38 {
                        Adder::I128
                    } else {
                        Adder::I256
                    };
                    (DataType::Float64, adder, Mean::Float { scale: *scale })
                }
                // The mean of dates and times is a date or time of the same type.
                DataType::Date | DataType::DateTime(_) => (t.clone(), Adder::U64, Mean::Unsigned),
                DataType::Date32 | DataType::Time => (t.clone(), Adder::I64, Mean::Signed),
                DataType::DateTime64(..) | DataType::Time64(_) => {
                    (t.clone(), Adder::I128, Mean::Signed)
                }
                t => return Err(illegal_aggregate_argument(name, t)),
            };
            Ok((result, Arc::new(AvgKernel { adder, mean })))
        })
    }

    /** The sums and the counts add up whatever the runs (a float sum up to its last bits). */
    fn merges_in_any_order(&self, _: &[DataType], _: Collation) -> bool {
        true
    }
}

/** How `avg` turns the sum and the count into its result. */
#[derive(Debug, Clone, Copy)]
enum Mean {
    /** The `Float64` quotient; a `Decimal`'s sum is read at its `scale` first. */
    Float { scale: u8 },
    /** The quotient rounded to the nearest, ties to even, as a `UInt64` value (`Date`, `DateTime`). */
    Unsigned,
    /** The quotient rounded to the nearest, ties to even, as an `Int64` value (`Date32`, `DateTime64`, `Time`, `Time64`). */
    Signed,
}

/** `avg` bound to its argument's type. */
#[derive(Debug)]
struct AvgKernel {
    /** The width the values add in. */
    adder: Adder,
    /** How the result is made. */
    mean: Mean,
}

impl AggregateKernel for AvgKernel {
    fn can_skip_group(&self) -> bool {
        matches!(self.adder, Adder::U64 | Adder::I64 | Adder::F64)
    }

    fn supports_ordered_runs(&self) -> bool {
        matches!(self.adder, Adder::F64)
    }

    fn supports_float64_window_mean(&self) -> bool {
        matches!(self.adder, Adder::F64) && matches!(self.mean, Mean::Float { scale: 0 })
    }

    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(AvgAcc {
            sum: self.adder.zero(),
            count: 0,
            mean: self.mean,
        })
    }

    fn dense_group_aggregate(&self) -> Option<Box<dyn GroupAggregate>> {
        if matches!(self.adder, Adder::F64) {
            return Some(Box::<FloatGroups<true>>::default());
        }
        Some(Box::new(AvgGroups {
            sums: Vec::new(),
            counts: Vec::new(),
            adder: self.adder,
            mean: self.mean,
        }))
    }
}

struct AvgGroups {
    sums: Vec<Running>,
    counts: Vec<u64>,
    adder: Adder,
    mean: Mean,
}

impl GroupAggregate for AvgGroups {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn add_groups(&mut self, count: usize) {
        self.sums
            .extend(std::iter::repeat_with(|| self.adder.zero()).take(count));
        self.counts.resize(self.counts.len() + count, 0);
    }

    fn groups(&self) -> usize {
        self.sums.len()
    }

    fn step_groups_block(
        &mut self,
        group_ids: &[u32],
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        if step_dense_averages(&mut self.sums, &mut self.counts, group_ids, &args[0]) {
            return Ok(());
        }
        for (row, &group) in group_ids.iter().enumerate() {
            let group = group as usize;
            self.sums[group].add_column(&args[0], row)?;
            self.counts[group] = self.counts[group].wrapping_add(1);
        }
        Ok(())
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<AvgGroups>()
            .ok_or_else(|| Error::internal("avg group state types differ"))?;
        for &(from, target) in pairs {
            let from = from as usize;
            let target = target as usize;
            self.sums[target].add_running(other.sums[from]);
            self.counts[target] = self.counts[target].wrapping_add(other.counts[from]);
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        let count = self.counts[group] as f64;
        Ok(match self.mean {
            Mean::Float { scale } => Value::Float64(self.sums[group].to_f64(scale) / count),
            Mean::Unsigned => {
                Value::UInt64((self.sums[group].to_f64(0) / count).round_ties_even() as u64)
            }
            Mean::Signed => {
                Value::Int64((self.sums[group].to_f64(0) / count).round_ties_even() as i64)
            }
        })
    }

    fn heap_bytes(&self) -> usize {
        self.sums.capacity() * std::mem::size_of::<Running>()
            + self.counts.capacity() * std::mem::size_of::<u64>()
    }
}

/** The running `avg` of one group. */
struct AvgAcc {
    /** The sum of the values so far. */
    sum: Running,
    /** The number of values so far. */
    count: u64,
    /** How the result is made. */
    mean: Mean,
}

impl AggregateAccumulator for AvgAcc {
    fn step_masked(
        &mut self,
        value: &coordinator_columns::Column,
        mask: &coordinator_columns::Column,
    ) -> bool {
        let Running::F64(sum) = &mut self.sum else {
            return false;
        };
        let Some((total, count)) = masked_float_sum(value, mask) else {
            return false;
        };
        if count != 0 {
            *sum += total;
            self.count += count as u64;
        }
        true
    }

    fn step_f64_sum_count(&mut self, sum: f64, count: u64) -> bool {
        let Running::F64(total) = &mut self.sum else {
            return false;
        };
        if count != 0 {
            *total += sum;
            self.count += count;
        }
        true
    }

    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        self.sum.add(&args[0]);
        self.count += 1;
        Ok(())
    }

    fn step_block(
        &mut self,
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let column = &args[0];
        if let Some((buffer, selection)) = column.buffer() {
            let view = buffer.view();
            match (&mut self.sum, &view.values) {
                (Running::F64(sum), ColumnView::Float64(values)) => {
                    if view.nulls.is_none() {
                        *sum += sum_f64_selected(values, selection);
                        self.count += selection.len(values.len()) as u64;
                    } else {
                        let mut count = 0;
                        crate::selection::for_each_selected(values.len(), selection, |source| {
                            if !view.is_null(source) {
                                *sum += values[source];
                                count += 1;
                            }
                        });
                        self.count += count;
                    }
                    return Ok(());
                }
                (Running::U64(sum), ColumnView::UInt64(values)) => {
                    if view.nulls.is_none()
                        && matches!(selection, coordinator_columns::RowSelection::All)
                    {
                        *sum = sum.wrapping_add(sum_u64_values(values));
                        self.count += values.len() as u64;
                    } else {
                        let mut count = 0;
                        crate::selection::for_each_selected(values.len(), selection, |source| {
                            if !view.is_null(source) {
                                *sum = sum.wrapping_add(values[source]);
                                count += 1;
                            }
                        });
                        self.count += count;
                    }
                    return Ok(());
                }
                (Running::I64(sum), ColumnView::Int64(values)) => {
                    let mut count = 0;
                    crate::selection::for_each_selected(values.len(), selection, |source| {
                        if !view.is_null(source) {
                            *sum = sum.wrapping_add(values[source]);
                            count += 1;
                        }
                    });
                    self.count += count;
                    return Ok(());
                }
                _ => {}
            }
            for row in 0..column.len() {
                let source = selection.source_row(row);
                if view.is_null(source) {
                    continue;
                }
                match &mut self.sum {
                    Running::F64(sum) => {
                        if let Some(value) = view.as_f64(source) {
                            *sum += value;
                        } else if let Some(value) = view.as_u64(source) {
                            *sum += value as f64;
                        } else if let Some(value) = view.as_i64(source) {
                            *sum += value as f64;
                        } else {
                            self.sum.add(&column.value(row)?);
                        }
                    }
                    Running::U64(_) | Running::U128(_) | Running::U256(_) => {
                        if let Some(value) = view.as_u64(source) {
                            self.sum.add_u64(value);
                        } else {
                            self.sum.add(&column.value(row)?);
                        }
                    }
                    Running::I64(_) | Running::I128(_) | Running::I256(_) => {
                        if let Some(value) = view.as_i64(source) {
                            self.sum.add_i64(value);
                        } else {
                            self.sum.add(&column.value(row)?);
                        }
                    }
                }
                self.count += 1;
            }
            return Ok(());
        }
        for row in 0..column.len() {
            self.sum.add(&column.value(row)?);
            self.count += 1;
        }
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        // The engine divides as Float64: the sum, a Decimal's read at its scale, by the
        // count. No rows give 0 / 0, nan, which a date or time turns into the epoch (`as`
        // takes NaN to 0).
        let count = self.count as f64;
        Ok(match self.mean {
            Mean::Float { scale } => Value::Float64(self.sum.to_f64(scale) / count),
            Mean::Unsigned => Value::UInt64((self.sum.to_f64(0) / count).round_ties_even() as u64),
            Mean::Signed => Value::Int64((self.sum.to_f64(0) / count).round_ties_even() as i64),
        })
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        self.sum.write(out);
        write_var_uint(self.count, out);
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        self.sum.merge(input)?;
        self.count = self.count.wrapping_add(read_var_uint(input)?);
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        0
    }
}

/** The width a sum adds in. */
#[derive(Debug, Clone, Copy)]
enum Adder {
    U64,
    I64,
    U128,
    I128,
    U256,
    I256,
    F64,
}

impl Adder {
    /** The sum of no values. */
    fn zero(self) -> Running {
        match self {
            Adder::U64 => Running::U64(0),
            Adder::I64 => Running::I64(0),
            Adder::U128 => Running::U128(0),
            Adder::I128 => Running::I128(0),
            Adder::U256 => Running::U256(U256::ZERO),
            Adder::I256 => Running::I256(I256::ZERO),
            Adder::F64 => Running::F64(0.0),
        }
    }
}

/**
 * A running sum, in the width its [`Adder`] chose. Integers wrap around;
 * the values a binding feeds it are of the variant its width reads (an
 * `Int64` or `Int128` value for a `Decimal` of up to 38 digits, ...).
 */
#[derive(Clone, Copy)]
enum Running {
    U64(u64),
    I64(i64),
    U128(u128),
    I128(i128),
    U256(U256),
    I256(I256),
    F64(f64),
}

fn selected_has_nulls(nulls: Option<&[u8]>, selection: &RowSelection) -> bool {
    nulls.is_some_and(|flags| match selection {
        RowSelection::All => flags.iter().any(|&v| v != 0),
        RowSelection::Range { start, end } => flags[*start as usize..*end as usize]
            .iter()
            .any(|&v| v != 0),
        RowSelection::Indices(indices) => indices.iter().any(|&i| flags[i as usize] != 0),
    })
}

/** Step dense sums directly from non-NULL primitive column storage. */
#[inline]
fn step_dense_sums(
    sums: &mut [Running],
    group_ids: &[u32],
    column: &coordinator_columns::Column,
) -> bool {
    let Some((buffer, selection)) = column.buffer() else {
        return false;
    };
    let view = buffer.view();
    if selected_has_nulls(view.nulls, selection) {
        return false;
    }
    macro_rules! step {
        ($values:expr, $method:ident, $ty:ty) => {
            match selection {
                RowSelection::All => {
                    for (row, &group) in group_ids.iter().enumerate() {
                        sums[group as usize].$method($values[row] as $ty);
                    }
                }
                RowSelection::Range { start, .. } => {
                    for (row, &group) in group_ids.iter().enumerate() {
                        sums[group as usize].$method($values[*start as usize + row] as $ty);
                    }
                }
                RowSelection::Indices(indices) => {
                    for (row, &group) in group_ids.iter().enumerate() {
                        sums[group as usize].$method($values[indices[row] as usize] as $ty);
                    }
                }
            }
        };
    }
    match view.values {
        ColumnView::UInt8(values) => step!(values, add_u64, u64),
        ColumnView::UInt16(values) => step!(values, add_u64, u64),
        ColumnView::UInt32(values) => step!(values, add_u64, u64),
        ColumnView::UInt64(values) => step!(values, add_u64, u64),
        ColumnView::Int8(values) => step!(values, add_i64, i64),
        ColumnView::Int16(values) => step!(values, add_i64, i64),
        ColumnView::Int32(values) => step!(values, add_i64, i64),
        ColumnView::Int64(values) => step!(values, add_i64, i64),
        ColumnView::Float32(values) => step!(values, add_f64, f64),
        ColumnView::Float64(values) => step!(values, add_f64, f64),
        _ => return false,
    }
    true
}

fn step_dense_averages(
    sums: &mut [Running],
    counts: &mut [u64],
    group_ids: &[u32],
    column: &coordinator_columns::Column,
) -> bool {
    let Some((buffer, selection)) = column.buffer() else {
        return false;
    };
    let view = buffer.view();
    if selected_has_nulls(view.nulls, selection) {
        return false;
    }
    macro_rules! step {
        ($values:expr, $method:ident, $ty:ty) => {
            match selection {
                RowSelection::All => {
                    for (row, &group) in group_ids.iter().enumerate() {
                        sums[group as usize].$method($values[row] as $ty);
                        let count = &mut counts[group as usize];
                        *count = count.wrapping_add(1);
                    }
                }
                RowSelection::Range { start, .. } => {
                    for (row, &group) in group_ids.iter().enumerate() {
                        sums[group as usize].$method($values[*start as usize + row] as $ty);
                        let count = &mut counts[group as usize];
                        *count = count.wrapping_add(1);
                    }
                }
                RowSelection::Indices(indices) => {
                    for (row, &group) in group_ids.iter().enumerate() {
                        sums[group as usize].$method($values[indices[row] as usize] as $ty);
                        let count = &mut counts[group as usize];
                        *count = count.wrapping_add(1);
                    }
                }
            }
        };
    }
    match view.values {
        ColumnView::UInt8(values) => step!(values, add_u64, u64),
        ColumnView::UInt16(values) => step!(values, add_u64, u64),
        ColumnView::UInt32(values) => step!(values, add_u64, u64),
        ColumnView::UInt64(values) => step!(values, add_u64, u64),
        ColumnView::Int8(values) => step!(values, add_i64, i64),
        ColumnView::Int16(values) => step!(values, add_i64, i64),
        ColumnView::Int32(values) => step!(values, add_i64, i64),
        ColumnView::Int64(values) => step!(values, add_i64, i64),
        ColumnView::Float32(values) => step!(values, add_f64, f64),
        ColumnView::Float64(values) => step!(values, add_f64, f64),
        _ => return false,
    }
    true
}

/** Sum non-NULL floats through independent accumulators so addition latency does not serialize the scan. */
fn sum_f64_values(values: &[f64]) -> f64 {
    let mut partial = [0.0f64; 16];
    let (chunks, remainder) = values.as_chunks::<16>();
    for chunk in chunks {
        for lane in 0..16 {
            partial[lane] += chunk[lane];
        }
    }
    let mut sum = partial.into_iter().sum::<f64>();
    for &value in remainder {
        sum += value;
    }
    sum
}

fn sum_f64_selected(values: &[f64], selection: &RowSelection) -> f64 {
    match selection {
        RowSelection::All => sum_f64_values(values),
        RowSelection::Range { start, end } => {
            sum_f64_values(&values[*start as usize..*end as usize])
        }
        RowSelection::Indices(indices) => {
            let mut partial = [0.0f64; 4];
            let (chunks, remainder) = indices.as_chunks::<4>();
            for chunk in chunks {
                for lane in 0..4 {
                    partial[lane] += values[chunk[lane] as usize];
                }
            }
            let mut sum = partial.into_iter().sum::<f64>();
            for &row in remainder {
                sum += values[row as usize];
            }
            sum
        }
    }
}

/** Consume true positions directly. Contiguous matches and gathered matches
 * use the same addition order as their respective ordinary selections. */
fn masked_float_sum(
    value: &coordinator_columns::Column,
    mask: &coordinator_columns::Column,
) -> Option<(f64, usize)> {
    let (buffer, selection) = value.buffer()?;
    let (predicate, visible) = mask.buffer()?;
    let (value, mask) = (buffer.view(), predicate.view());
    if value.nulls.is_some() || mask.nulls.is_some() {
        return None;
    }
    let (ColumnView::Float64(values), ColumnView::UInt8(flags)) = (value.values, mask.values)
    else {
        return None;
    };
    let values = selection.contiguous(values)?;
    let flags = visible.contiguous(flags)?;
    if values.len() != flags.len() {
        return None;
    }
    let Some(start) = flags.iter().position(|&flag| flag != 0) else {
        return Some((0.0, 0));
    };
    let end = flags.iter().rposition(|&flag| flag != 0)? + 1;
    let (values, flags) = (&values[start..end], &flags[start..end]);
    if !flags.contains(&0) {
        return Some((sum_f64_values(values), flags.len()));
    }
    let mut partial = [0.0; 4];
    let mut pending = [0.0; 4];
    let mut count = 0;
    let mut add = |value| {
        pending[count % 4] = value;
        count += 1;
        if count % 4 == 0 {
            for i in 0..4 {
                partial[i] += pending[i];
            }
        }
    };
    let (words, tail) = flags.as_chunks::<8>();
    for (i, word) in words.iter().enumerate() {
        let bytes = u64::from_le_bytes(*word);
        let low = 0x7f7f_7f7f_7f7f_7f7f;
        let mut live = (((bytes & low) + low) | bytes) & !low;
        while live != 0 {
            add(values[i * 8 + live.trailing_zeros() as usize / 8]);
            live &= live - 1;
        }
    }
    for (&flag, &value) in tail.iter().zip(&values[words.len() * 8..]) {
        if flag != 0 {
            add(value);
        }
    }
    let total = pending[..count % 4]
        .iter()
        .fold(partial.into_iter().sum::<f64>(), |sum, value| sum + value);
    Some((total, count))
}

fn sum_u64_values(values: &[u64]) -> u64 {
    // SAFETY: NEON is baseline and always available on `aarch64`.
    #[cfg(target_arch = "aarch64")]
    unsafe {
        return sum_u64_neon(values);
    }
    #[allow(unreachable_code)]
    values
        .iter()
        .fold(0u64, |sum, &value| sum.wrapping_add(value))
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "neon")]
unsafe fn sum_u64_neon(values: &[u64]) -> u64 {
    use std::arch::aarch64::{vaddq_u64, vgetq_lane_u64, vld1q_dup_u64, vld1q_u64};

    // SAFETY: `&0` is a valid, aligned `u64` reference and NEON is enabled on this function.
    let mut lanes = unsafe { vld1q_dup_u64(&0) };
    let (chunks, remainder) = values.as_chunks::<2>();
    for chunk in chunks {
        // SAFETY: `chunk` is a valid `&[u64; 2]`, so `chunk.as_ptr()` points to two readable `u64`s.
        unsafe {
            lanes = vaddq_u64(lanes, vld1q_u64(chunk.as_ptr()));
        }
    }
    let mut sum = vgetq_lane_u64::<0>(lanes).wrapping_add(vgetq_lane_u64::<1>(lanes));
    for &value in remainder {
        sum = sum.wrapping_add(value);
    }
    sum
}

impl Running {
    fn add_running(&mut self, other: Running) {
        match (self, other) {
            (Running::U64(sum), Running::U64(value)) => *sum = sum.wrapping_add(value),
            (Running::I64(sum), Running::I64(value)) => *sum = sum.wrapping_add(value),
            (Running::U128(sum), Running::U128(value)) => *sum = sum.wrapping_add(value),
            (Running::I128(sum), Running::I128(value)) => *sum = sum.wrapping_add(value),
            (Running::U256(sum), Running::U256(value)) => *sum = sum.wrapping_add(value),
            (Running::I256(sum), Running::I256(value)) => *sum = sum.wrapping_add(value),
            (Running::F64(sum), Running::F64(value)) => *sum += value,
            _ => unreachable!("the same bound aggregate has one running representation"),
        }
    }

    fn add_column(&mut self, column: &coordinator_columns::Column, row: usize) -> Result<()> {
        if let Some((buffer, selection)) = column.buffer() {
            let source = selection.source_row(row);
            let view = buffer.view();
            match self {
                Running::F64(sum) => {
                    if let Some(value) = view.as_f64(source) {
                        *sum += value;
                    } else if let Some(value) = view.as_u64(source) {
                        *sum += value as f64;
                    } else if let Some(value) = view.as_i64(source) {
                        *sum += value as f64;
                    } else {
                        self.add(&column.value(row)?);
                    }
                }
                Running::U64(_) | Running::U128(_) | Running::U256(_) => {
                    if let Some(value) = view.as_u64(source) {
                        self.add_u64(value);
                    } else {
                        self.add(&column.value(row)?);
                    }
                }
                Running::I64(_) | Running::I128(_) | Running::I256(_) => {
                    if let Some(value) = view.as_i64(source) {
                        self.add_i64(value);
                    } else {
                        self.add(&column.value(row)?);
                    }
                }
            }
        } else {
            self.add(&column.value(row)?);
        }
        Ok(())
    }

    fn add_u64(&mut self, value: u64) {
        match self {
            Running::U64(sum) => *sum = sum.wrapping_add(value),
            Running::I64(sum) => *sum = sum.wrapping_add(value as i64),
            Running::U128(sum) => *sum = sum.wrapping_add(value as u128),
            Running::I128(sum) => *sum = sum.wrapping_add(value as i128),
            Running::U256(sum) => *sum = sum.wrapping_add(U256::from_u64(value)),
            Running::I256(sum) => *sum = sum.wrapping_add(I256::from_u128(value as u128)),
            Running::F64(sum) => *sum += value as f64,
        }
    }

    fn add_i64(&mut self, value: i64) {
        match self {
            Running::U64(sum) => *sum = sum.wrapping_add(value as u64),
            Running::I64(sum) => *sum = sum.wrapping_add(value),
            Running::U128(sum) => *sum = sum.wrapping_add(value as u128),
            Running::I128(sum) => *sum = sum.wrapping_add(value as i128),
            Running::U256(sum) => *sum = sum.wrapping_add(U256::from_u64(value as u64)),
            Running::I256(sum) => *sum = sum.wrapping_add(I256::from_i64(value)),
            Running::F64(sum) => *sum += value as f64,
        }
    }

    fn add_u128(&mut self, value: u128) {
        match self {
            Running::U64(sum) => *sum = sum.wrapping_add(value as u64),
            Running::I64(sum) => *sum = sum.wrapping_add(value as i64),
            Running::U128(sum) => *sum = sum.wrapping_add(value),
            Running::I128(sum) => *sum = sum.wrapping_add(value as i128),
            Running::U256(sum) => *sum = sum.wrapping_add(U256::from_u128(value)),
            Running::I256(sum) => *sum = sum.wrapping_add(I256::from_u128(value)),
            Running::F64(sum) => *sum += value as f64,
        }
    }

    fn add_i128(&mut self, value: i128) {
        match self {
            Running::U64(sum) => *sum = sum.wrapping_add(value as u64),
            Running::I64(sum) => *sum = sum.wrapping_add(value as i64),
            Running::U128(sum) => *sum = sum.wrapping_add(value as u128),
            Running::I128(sum) => *sum = sum.wrapping_add(value),
            Running::U256(sum) => *sum = sum.wrapping_add(U256::from_u128(value as u128)),
            Running::I256(sum) => *sum = sum.wrapping_add(I256::from_i128(value)),
            Running::F64(sum) => *sum += value as f64,
        }
    }

    fn add_f64(&mut self, value: f64) {
        match self {
            Running::F64(sum) => *sum += value,
            Running::U64(sum) => *sum = sum.wrapping_add(value as u64),
            Running::I64(sum) => *sum = sum.wrapping_add(value as i64),
            Running::U128(sum) => *sum = sum.wrapping_add(value as u128),
            Running::I128(sum) => *sum = sum.wrapping_add(value as i128),
            Running::U256(sum) => *sum = sum.wrapping_add(U256::from_u64(value as u64)),
            Running::I256(sum) => *sum = sum.wrapping_add(I256::from_i64(value as i64)),
        }
    }

    /** Add the value `v`. */
    fn add(&mut self, v: &Value) {
        // The binding feeds only values of the argument type, whose variant the width
        // reads; the defaults are unreachable.
        match self {
            Running::U64(s) => *s = s.wrapping_add(v.as_u64().unwrap_or_default()),
            Running::I64(s) => *s = s.wrapping_add(v.as_i64().unwrap_or_default()),
            Running::U128(s) => *s = s.wrapping_add(v.as_u128().unwrap_or_default()),
            Running::I128(s) => {
                *s = s.wrapping_add(match v {
                    Value::Int64(n) => i128::from(*n),
                    other => other.as_i128().unwrap_or_default(),
                })
            }
            Running::U256(s) => *s = s.wrapping_add(v.as_u256().unwrap_or_default()),
            Running::I256(s) => *s = s.wrapping_add(v.as_i256().unwrap_or_default()),
            Running::F64(s) => *s += v.as_f64().unwrap_or_default(),
        }
    }

    /** Write the sum, little-endian in its width: the engine's state of a sum. */
    fn write(self, out: &mut Vec<u8>) {
        match self {
            Running::U64(s) => out.extend_from_slice(&s.to_le_bytes()),
            Running::I64(s) => out.extend_from_slice(&s.to_le_bytes()),
            Running::U128(s) => out.extend_from_slice(&s.to_le_bytes()),
            Running::I128(s) => out.extend_from_slice(&s.to_le_bytes()),
            Running::U256(U256(limbs)) | Running::I256(I256(limbs)) => {
                limbs
                    .iter()
                    .for_each(|limb| out.extend_from_slice(&limb.to_le_bytes()));
            }
            Running::F64(s) => out.extend_from_slice(&s.to_le_bytes()),
        }
    }

    /**
     * Read a sum of this width, as [`Running::write`] writes it, from the front of
     * `input`, and add it as a value is added.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when `input` ends inside the sum.
     */
    fn merge(&mut self, input: &mut &[u8]) -> Result<()> {
        let mut limbs = || -> Result<[u64; 4]> {
            Ok([
                read_u64(input)?,
                read_u64(input)?,
                read_u64(input)?,
                read_u64(input)?,
            ])
        };
        match self {
            Running::U64(s) => *s = s.wrapping_add(read_u64(input)?),
            Running::I64(s) => *s = s.wrapping_add(i64::from_le_bytes(read_array(input)?)),
            Running::U128(s) => *s = s.wrapping_add(u128::from_le_bytes(read_array(input)?)),
            Running::I128(s) => *s = s.wrapping_add(i128::from_le_bytes(read_array(input)?)),
            Running::U256(s) => *s = s.wrapping_add(U256(limbs()?)),
            Running::I256(s) => *s = s.wrapping_add(I256(limbs()?)),
            Running::F64(s) => *s += f64::from_le_bytes(read_array(input)?),
        }
        Ok(())
    }

    /** The sum as a value of `sum`'s result type. */
    fn value(self) -> Value {
        match self {
            Running::U64(s) => Value::UInt64(s),
            Running::I64(s) => Value::Int64(s),
            Running::U128(s) => Value::from_u128(s),
            Running::I128(s) => Value::from_i128(s),
            Running::U256(s) => Value::UInt256(Box::new(s)),
            Running::I256(s) => Value::Int256(Box::new(s)),
            Running::F64(s) => Value::Float64(s),
        }
    }

    /** The sum as the nearest `Float64`, read as a decimal of `scale` digits after the point. */
    fn to_f64(self, scale: u8) -> f64 {
        match self {
            Running::U64(s) => s as f64,
            Running::I64(s) => s as f64,
            Running::U128(s) => s as f64,
            Running::I128(s) if scale == 0 => s as f64,
            Running::I128(s) => decimal_to_f64(I256::from_i128(s), scale),
            Running::U256(s) => s.to_f64(),
            Running::I256(s) => decimal_to_f64(s, scale),
            Running::F64(s) => s,
        }
    }
}

/** The sum and non-NULL row count, sharing the ordinary sum's native accumulator. */
#[derive(Debug)]
struct SumCount;

impl AggregateFunction for SumCount {
    fn bind(&self, name: &str, args: &[DataType], _: Collation) -> Result<BoundAggregate> {
        super::bind_skipping_nulls_legacy(args, |types| {
            let (sum_type, adder) = sum_type(name, &types[0])?;
            let result = DataType::Tuple(
                coordinator_types::TupleDef {
                    elements: Box::new([sum_type, DataType::UInt64]),
                    names: None,
                }
                .into(),
            );
            Ok((result, Arc::new(SumCountKernel(adder))))
        })
    }

    fn merges_in_any_order(&self, _: &[DataType], _: Collation) -> bool {
        true
    }
}

#[derive(Debug)]
struct SumCountKernel(Adder);

impl AggregateKernel for SumCountKernel {
    fn can_skip_group(&self) -> bool {
        true
    }

    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(SumCountAcc {
            sum: self.0.zero(),
            count: 0,
        })
    }
}

struct SumCountAcc {
    sum: Running,
    count: u64,
}

impl AggregateAccumulator for SumCountAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        self.sum.add(&args[0]);
        self.count = self.count.wrapping_add(1);
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::Tuple(Box::new([
            self.sum.value(),
            Value::UInt64(self.count),
        ])))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        self.sum.write(out);
        write_var_uint(self.count, out);
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        self.sum.merge(input)?;
        self.count = self.count.wrapping_add(read_var_uint(input)?);
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        0
    }
}

#[derive(Debug)]
struct AvgWeighted;

/** The native weighted accumulator: floats and wide integer weights use Float64. */
fn weighted_kind(name: &str, ty: &DataType) -> Option<OverflowKind> {
    match ty {
        DataType::Int128
        | DataType::UInt128
        | DataType::Int256
        | DataType::UInt256
        | DataType::Float16
        | DataType::BFloat16
        | DataType::Float32
        | DataType::Float64 => Some(OverflowKind::F64),
        DataType::Int8
        | DataType::UInt8
        | DataType::Int16
        | DataType::UInt16
        | DataType::Int32
        | DataType::UInt32
        | DataType::Int64
        | DataType::UInt64 => OverflowKind::of(name, ty).ok(),
        _ => None,
    }
}

fn float_kind(kind: OverflowKind) -> bool {
    matches!(
        kind,
        OverflowKind::F16 | OverflowKind::BF16 | OverflowKind::F32 | OverflowKind::F64
    )
}

/**
 * Choose the numerator accumulator kind from both value and weight kinds.
 *
 * Floating-point values or weights, as well as mixed signed/unsigned pairs,
 * accumulate the weighted sum in `Float64` so fractional prices/measurements
 * are never truncated and negative values never wrap into unsigned integers.
 */
fn weighted_numerator_kind(value_kind: OverflowKind, weight_kind: OverflowKind) -> OverflowKind {
    if float_kind(value_kind)
        || float_kind(weight_kind)
        || unsigned_kind(value_kind) != unsigned_kind(weight_kind)
    {
        OverflowKind::F64
    } else {
        weight_kind
    }
}

fn state_numerator_kind(kind: OverflowKind) -> OverflowKind {
    match kind {
        OverflowKind::U8 | OverflowKind::U16 | OverflowKind::U32 | OverflowKind::U64 => {
            OverflowKind::U64
        }
        OverflowKind::I8 | OverflowKind::I16 | OverflowKind::I32 | OverflowKind::I64 => {
            OverflowKind::I64
        }
        OverflowKind::F16 | OverflowKind::F32 | OverflowKind::BF16 | OverflowKind::F64 => {
            OverflowKind::F64
        }
        wide => wide,
    }
}

fn unsigned_kind(kind: OverflowKind) -> bool {
    matches!(
        kind,
        OverflowKind::U8
            | OverflowKind::U16
            | OverflowKind::U32
            | OverflowKind::U64
            | OverflowKind::U128
            | OverflowKind::U256
    )
}

impl AggregateFunction for AvgWeighted {
    fn bind(&self, name: &str, args: &[DataType], _: Collation) -> Result<BoundAggregate> {
        bind_skipping_nulls(args, |types| {
            let value_type = &types[0];
            let weight_type = &types[1];
            let Some(value_kind) = weighted_kind(name, value_type) else {
                return Err(illegal_aggregate_argument(name, value_type));
            };
            let Some(weight_kind) = weighted_kind(name, weight_type) else {
                return Err(illegal_aggregate_argument(name, weight_type));
            };
            Ok((
                DataType::Float64,
                Arc::new(AvgWeightedKernel {
                    numerator: weighted_numerator_kind(value_kind, weight_kind),
                    denominator: weight_kind,
                }),
            ))
        })
    }

    fn merges_in_any_order(&self, _: &[DataType], _: Collation) -> bool {
        true
    }
}

#[derive(Debug)]
struct AvgWeightedKernel {
    numerator: OverflowKind,
    denominator: OverflowKind,
}

impl AggregateKernel for AvgWeightedKernel {
    fn can_skip_group(&self) -> bool {
        true
    }

    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(AvgWeightedAcc {
            numerator_kind: self.numerator,
            denominator_kind: self.denominator,
            numerator: self.numerator.zero(),
            denominator: self.denominator.zero(),
        })
    }

    fn dense_group_aggregate(&self) -> Option<Box<dyn GroupAggregate>> {
        if matches!(self.numerator, OverflowKind::F64) {
            Some(Box::new(WeightedFloatGroups(Vec::new())) as _)
        } else if unsigned_kind(self.numerator) && unsigned_kind(self.denominator) {
            Some(Box::new(WeightedUnsignedGroups(Vec::new())) as _)
        } else {
            None
        }
    }
}

/** Floating-point or mixed-sign weighted average groups accumulating exact `f64` totals. */
struct WeightedFloatGroups(Vec<(f64, f64)>);

impl GroupAggregate for WeightedFloatGroups {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn groups(&self) -> usize {
        self.0.len()
    }
    fn add_groups(&mut self, count: usize) {
        self.0.resize(self.0.len() + count, (0.0, 0.0));
    }
    fn heap_bytes(&self) -> usize {
        self.0.capacity() * size_of::<(f64, f64)>()
    }

    fn step_groups_block(
        &mut self,
        ids: &[u32],
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let mut add = |id: u32, value: f64, weight: f64| {
            let (total, weights) = &mut self.0[id as usize];
            *total += value * weight;
            *weights += weight;
        };
        if let (Some((xs, xr)), Some((ws, wr))) = (args[0].buffer(), args[1].buffer()) {
            let x = xs.view();
            let w = ws.view();
            if !selected_has_nulls(x.nulls, xr) && !selected_has_nulls(w.nulls, wr) {
                macro_rules! step {
                    ($values:expr, $weights:expr) => {{
                        if matches!((xr, wr), (RowSelection::All, RowSelection::All)) {
                            for ((&id, &value), &weight) in ids.iter().zip($values).zip($weights) {
                                add(id, value as f64, weight as f64);
                            }
                        } else {
                            for (row, &id) in ids.iter().enumerate() {
                                add(
                                    id,
                                    $values[xr.source_row(row)] as f64,
                                    $weights[wr.source_row(row)] as f64,
                                );
                            }
                        }
                        return Ok(());
                    }};
                }
                macro_rules! weighted {
                    ($values:expr) => {
                        match w.values {
                            ColumnView::UInt8(weights) => step!($values, weights),
                            ColumnView::UInt16(weights) => step!($values, weights),
                            ColumnView::UInt32(weights) => step!($values, weights),
                            ColumnView::UInt64(weights) => step!($values, weights),
                            ColumnView::Int8(weights) => step!($values, weights),
                            ColumnView::Int16(weights) => step!($values, weights),
                            ColumnView::Int32(weights) => step!($values, weights),
                            ColumnView::Int64(weights) => step!($values, weights),
                            ColumnView::Float32(weights) => step!($values, weights),
                            ColumnView::Float64(weights) => step!($values, weights),
                            _ => {}
                        }
                    };
                }
                match x.values {
                    ColumnView::Float64(values) => weighted!(values),
                    ColumnView::Float32(values) => weighted!(values),
                    ColumnView::Int64(values) => weighted!(values),
                    ColumnView::Int32(values) => weighted!(values),
                    ColumnView::UInt64(values) => weighted!(values),
                    ColumnView::UInt32(values) => weighted!(values),
                    _ => {}
                }
            }
        }
        for (row, &id) in ids.iter().enumerate() {
            let xv = args[0].value(row)?;
            let wv = args[1].value(row)?;
            if !xv.is_null() && !wv.is_null() {
                add(id, weighted_f64(&xv), weighted_f64(&wv));
            }
        }
        Ok(())
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<Self>()
            .ok_or_else(|| Error::internal("weighted average group state types differ"))?;
        for &(from, to) in pairs {
            let (x, w) = other.0[from as usize];
            let (total, weights) = &mut self.0[to as usize];
            *total += x;
            *weights += w;
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        let (total, weights) = self.0[group];
        Ok(Value::Float64(total / weights))
    }
}

/** Unsigned 64-bit weights use wrapping integer products and sums, as in the scalar state. */
struct WeightedUnsignedGroups(Vec<(u64, u64)>);

impl GroupAggregate for WeightedUnsignedGroups {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn groups(&self) -> usize {
        self.0.len()
    }
    fn add_groups(&mut self, count: usize) {
        self.0.resize(self.0.len() + count, (0, 0));
    }
    fn heap_bytes(&self) -> usize {
        self.0.capacity() * size_of::<(u64, u64)>()
    }

    fn step_groups_block(
        &mut self,
        ids: &[u32],
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let mut add = |id: u32, value: u64, weight: u64| {
            let (total, weights) = &mut self.0[id as usize];
            *total = total.wrapping_add(value.wrapping_mul(weight));
            *weights = weights.wrapping_add(weight);
        };
        if let (Some((xs, xr)), Some((ws, wr))) = (args[0].buffer(), args[1].buffer()) {
            let x = xs.view();
            let w = ws.view();
            if !selected_has_nulls(x.nulls, xr) && !selected_has_nulls(w.nulls, wr) {
                macro_rules! step {
                    ($values:expr, $weights:expr) => {{
                        if matches!((xr, wr), (RowSelection::All, RowSelection::All)) {
                            for ((&id, &value), &weight) in ids.iter().zip($values).zip($weights) {
                                add(id, value as u64, u64::from(weight));
                            }
                        } else {
                            for (row, &id) in ids.iter().enumerate() {
                                add(
                                    id,
                                    $values[xr.source_row(row)] as u64,
                                    u64::from($weights[wr.source_row(row)]),
                                );
                            }
                        }
                        return Ok(());
                    }};
                }
                macro_rules! weighted {
                    ($values:expr) => {
                        match w.values {
                            ColumnView::UInt8(weights) => step!($values, weights),
                            ColumnView::UInt16(weights) => step!($values, weights),
                            ColumnView::UInt32(weights) => step!($values, weights),
                            ColumnView::UInt64(weights) => step!($values, weights),
                            _ => {}
                        }
                    };
                }
                match x.values {
                    ColumnView::UInt8(values) => weighted!(values),
                    ColumnView::UInt16(values) => weighted!(values),
                    ColumnView::UInt32(values) => weighted!(values),
                    ColumnView::UInt64(values) => weighted!(values),
                    _ => {}
                }
            }
        }
        for (row, &id) in ids.iter().enumerate() {
            add(
                id,
                weighted_u64(&args[0].value(row)?),
                weighted_u64(&args[1].value(row)?),
            );
        }
        Ok(())
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<Self>()
            .ok_or_else(|| Error::internal("weighted average group state types differ"))?;
        for &(from, to) in pairs {
            let (x, w) = other.0[from as usize];
            let (total, weights) = &mut self.0[to as usize];
            *total = total.wrapping_add(x);
            *weights = weights.wrapping_add(w);
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        let (total, weights) = self.0[group];
        Ok(Value::Float64(total as f64 / weights as f64))
    }
}

struct AvgWeightedAcc {
    numerator_kind: OverflowKind,
    denominator_kind: OverflowKind,
    numerator: Running,
    denominator: Running,
}

impl AvgWeightedAcc {
    fn read_overflow(kind: OverflowKind, input: &mut &[u8]) -> Result<Running> {
        let mut acc = OverflowAcc {
            kind,
            sum: kind.zero(),
        };
        acc.merge_state(input)?;
        Ok(acc.sum)
    }
}

fn weighted_u64(value: &Value) -> u64 {
    match value {
        Value::Int64(value) => *value as u64,
        Value::UInt64(value) => *value,
        Value::Float64(value) => *value as u64,
        Value::Int128(value) | Value::UInt128(value) => value[0],
        Value::Int256(value) => value.0[0],
        Value::UInt256(value) => value.0[0],
        _ => 0,
    }
}

fn weighted_i64(value: &Value) -> i64 {
    match value {
        Value::Int64(value) => *value,
        Value::UInt64(value) => *value as i64,
        Value::Float64(value) => *value as i64,
        Value::Int128(value) | Value::UInt128(value) => value[0] as i64,
        Value::Int256(value) => value.0[0] as i64,
        Value::UInt256(value) => value.0[0] as i64,
        _ => 0,
    }
}

fn weighted_f64(value: &Value) -> f64 {
    match value {
        Value::Int64(value) => *value as f64,
        Value::UInt64(value) => *value as f64,
        Value::Float64(value) => *value,
        Value::Int128(value) => coordinator_types::u128_from_limbs(*value) as i128 as f64,
        Value::UInt128(value) => coordinator_types::u128_from_limbs(*value) as f64,
        Value::Int256(value) => value.to_f64(),
        Value::UInt256(value) => value.to_f64(),
        _ => 0.0,
    }
}

fn weighted_value(kind: OverflowKind, value: &Value) -> Value {
    match kind {
        OverflowKind::F16 | OverflowKind::F32 | OverflowKind::BF16 | OverflowKind::F64 => {
            Value::Float64(weighted_f64(value))
        }
        _ if unsigned_kind(kind) => Value::UInt64(weighted_u64(value)),
        _ => Value::Int64(weighted_i64(value)),
    }
}

impl AggregateAccumulator for AvgWeightedAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        let value = weighted_value(self.numerator_kind, &args[0]);
        let weight = weighted_value(self.numerator_kind, &args[1]);
        match self.numerator_kind {
            OverflowKind::F16 | OverflowKind::F32 | OverflowKind::BF16 | OverflowKind::F64 => {
                let product = weighted_f64(&value) * weighted_f64(&weight);
                self.numerator_kind
                    .add(&mut self.numerator, &Value::Float64(product));
            }
            _ if unsigned_kind(self.numerator_kind) => {
                let product =
                    (weighted_u64(&value) as u128).wrapping_mul(weighted_u64(&weight) as u128);
                self.numerator_kind
                    .add(&mut self.numerator, &Value::UInt64(product as u64));
            }
            _ => {
                let product =
                    (weighted_i64(&value) as i128).wrapping_mul(weighted_i64(&weight) as i128);
                self.numerator_kind
                    .add(&mut self.numerator, &Value::Int64(product as i64));
            }
        }
        let weight = weighted_value(self.denominator_kind, &args[1]);
        self.denominator_kind.add(&mut self.denominator, &weight);
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::Float64(
            self.numerator.to_f64(0) / self.denominator.to_f64(0),
        ))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        state_numerator_kind(self.numerator_kind).write(self.numerator, out);
        if unsigned_kind(self.denominator_kind) {
            write_var_uint(
                state_numerator_kind(self.denominator_kind)
                    .value(self.denominator)
                    .as_u64()
                    .unwrap_or_default(),
                out,
            );
        } else {
            state_numerator_kind(self.denominator_kind).write(self.denominator, out);
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let numerator = Self::read_overflow(state_numerator_kind(self.numerator_kind), input)?;
        self.numerator_kind.add(
            &mut self.numerator,
            &state_numerator_kind(self.numerator_kind).value(numerator),
        );
        if unsigned_kind(self.denominator_kind) {
            let value = read_var_uint(input)?;
            self.denominator_kind
                .add(&mut self.denominator, &Value::UInt64(value));
        } else {
            let denominator_kind = state_numerator_kind(self.denominator_kind);
            let denominator = Self::read_overflow(denominator_kind, input)?;
            self.denominator_kind
                .add(&mut self.denominator, &denominator_kind.value(denominator));
        }
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        0
    }
}

#[cfg(test)]
mod tests {
    use coordinator_types::{ErrorCode, I256, U256, Value};

    use crate::testing::aggregate;

    /** The result of `name` over one argument of the type named `ty` and the rows `values`, with its type. */
    fn agg1(name: &str, ty: &str, values: &[Value]) -> (Value, String) {
        let rows: Vec<Vec<Value>> = values.iter().map(|v| vec![v.clone()]).collect();
        let (v, t) = aggregate(name, &[ty], &rows)
            .unwrap_or_else(|e| panic!("{name}({ty}): {}", e.message()));
        (v, t.to_string())
    }

    #[test]
    fn sum_adds_in_its_result_type_and_wraps() {
        assert_eq!(
            agg1("sum", "UInt8", &[Value::UInt64(200), Value::UInt64(100)]),
            (Value::UInt64(300), "UInt64".into())
        );
        assert_eq!(
            agg1("sum", "Int8", &[Value::Int64(-128), Value::Int64(-1)]).0,
            Value::Int64(-129)
        );
        assert_eq!(
            agg1("sum", "Int64", &[Value::Int64(i64::MAX), Value::Int64(1)]).0,
            Value::Int64(i64::MIN)
        );
        assert_eq!(
            agg1(
                "sum",
                "UInt64",
                &[Value::UInt64(u64::MAX), Value::UInt64(2)]
            )
            .0,
            Value::UInt64(1)
        );
        assert_eq!(
            agg1(
                "sum",
                "Int128",
                &[Value::from_i128(i128::MAX), Value::from_i128(1)]
            )
            .0,
            Value::from_i128(i128::MIN)
        );
        let big = Value::UInt256(Box::new(U256::from_u64(5)));
        assert_eq!(
            agg1("sum", "UInt256", &[big.clone(), big]).0,
            Value::UInt256(Box::new(U256::from_u64(10)))
        );
        assert_eq!(
            agg1(
                "sum",
                "Enum8('a' = 1, 'b' = -3)",
                &[Value::Int64(1), Value::Int64(-3)]
            ),
            (Value::Int64(-2), "Int64".into())
        );
        assert_eq!(
            agg1("sum", "Bool", &[Value::UInt64(1), Value::UInt64(1)]).0,
            Value::UInt64(2)
        );
    }

    #[test]
    fn sum_with_overflow_keeps_the_argument_type_and_accumulator_width() {
        assert_eq!(
            agg1(
                "sumWithOverflow",
                "UInt8",
                &[Value::UInt64(200), Value::UInt64(100)]
            ),
            (Value::UInt64(44), "UInt8".into())
        );
        assert_eq!(
            agg1(
                "sumWithOverflow",
                "UInt16",
                &[Value::UInt64(20_000), Value::UInt64(48_000)]
            ),
            (Value::UInt64(2_464), "UInt16".into())
        );
        assert_eq!(
            agg1(
                "sumWithOverflow",
                "Int8",
                &[Value::Int64(120), Value::Int64(10)]
            ),
            (Value::Int64(-126), "Int8".into())
        );
        assert_eq!(
            agg1(
                "sumWithOverflow",
                "Float32",
                &[Value::Float64(0.1f32 as f64), Value::Float64(0.2f32 as f64)]
            ),
            (Value::Float64((0.1f32 + 0.2f32) as f64), "Float32".into())
        );
        assert_eq!(
            agg1(
                "sumWithOverflow",
                "Decimal(9, 2)",
                &[Value::Int64(i32::MAX as i64), Value::Int64(1)]
            ),
            (Value::Int64(i32::MIN as i64), "Decimal(9, 2)".into())
        );
        assert_eq!(
            agg1("sumWithOverflow", "Int64", &[]),
            (Value::Int64(0), "Int64".into())
        );
        assert_eq!(
            agg1(
                "sumWithOverflow",
                "Bool",
                &[Value::UInt64(1), Value::UInt64(1)]
            ),
            (Value::UInt64(2), "UInt8".into())
        );
        assert_eq!(
            agg1(
                "sumWithOverflow",
                "Enum8('a' = 1)",
                &[Value::Int64(1), Value::Int64(1)]
            ),
            (Value::Int64(2), "Int8".into())
        );
        for ty in ["String", "IntervalDay"] {
            let error = aggregate("sumWithOverflow", &[ty], &[]).unwrap_err();
            assert_eq!(error.error_code(), ErrorCode::IllegalTypeOfArgument);
        }
    }

    #[test]
    fn sum_of_floats_is_float64_with_nan_and_inf() {
        assert_eq!(
            agg1(
                "sum",
                "Float32",
                &[Value::Float64(0.1f32 as f64), Value::Float64(0.2f32 as f64)]
            )
            .0,
            Value::Float64(0.30000000447034836)
        );
        assert_eq!(
            agg1(
                "sum",
                "Float64",
                &[Value::Float64(1e308), Value::Float64(1e308)]
            )
            .0,
            Value::Float64(f64::INFINITY)
        );
        let Value::Float64(x) = agg1(
            "sum",
            "Float64",
            &[
                Value::Float64(f64::INFINITY),
                Value::Float64(f64::NEG_INFINITY),
            ],
        )
        .0
        else {
            panic!()
        };
        assert!(x.is_nan());
    }

    #[test]
    fn dense_float_sum_handles_full_range_and_indexed_selections() {
        let values = (1..=19).map(|value| value as f64).collect::<Vec<_>>();
        assert_eq!(super::sum_f64_values(&values), 190.0);
        assert_eq!(
            super::sum_f64_selected(
                &values,
                &coordinator_columns::RowSelection::Range { start: 2, end: 7 },
            ),
            25.0
        );
        assert_eq!(
            super::sum_f64_selected(
                &values,
                &coordinator_columns::RowSelection::indices(vec![0, 4, 18]),
            ),
            25.0
        );
    }

    #[test]
    fn sum_of_decimals_widens_without_a_precision_check() {
        let d = |n: i64| Value::Int64(n);
        assert_eq!(
            agg1("sum", "Decimal(9, 2)", &[d(999_999_999), d(999_999_999)]),
            (Value::from_i128(1_999_999_998), "Decimal(38, 2)".into())
        );
        let max38 = 10i128.pow(38) - 1;
        assert_eq!(
            agg1(
                "sum",
                "Decimal(38, 0)",
                &[Value::from_i128(max38), Value::from_i128(1)]
            )
            .0,
            Value::from_i128(10i128.pow(38))
        );
        let (v, t) = agg1(
            "sum",
            "Decimal(39, 1)",
            &[Value::Int256(Box::new(I256::from_i64(5)))],
        );
        assert_eq!(
            (v, t),
            (
                Value::Int256(Box::new(I256::from_i64(5))),
                "Decimal(76, 1)".into()
            )
        );
    }

    #[test]
    fn sum_of_no_rows_is_zero() {
        assert_eq!(agg1("sum", "Int64", &[]).0, Value::Int64(0));
        assert_eq!(agg1("sum", "Decimal(9, 2)", &[]).0, Value::from_i128(0));
        assert_eq!(agg1("sum", "Float64", &[]).0, Value::Float64(0.0));
    }

    #[test]
    fn sum_refuses_what_is_not_a_number() {
        for ty in ["String", "Date", "UUID", "Array(UInt8)", "Dynamic"] {
            let e = aggregate("sum", &[ty], &[]).unwrap_err();
            assert_eq!(e.error_code(), ErrorCode::IllegalTypeOfArgument, "{ty}");
        }
    }

    #[test]
    fn avg_divides_the_wrapping_sum_by_the_count() {
        assert_eq!(
            agg1("avg", "Int64", &[Value::Int64(1), Value::Int64(2)]),
            (Value::Float64(1.5), "Float64".into())
        );
        assert_eq!(
            agg1(
                "avg",
                "Int64",
                &[Value::Int64(i64::MAX), Value::Int64(i64::MAX)]
            )
            .0,
            Value::Float64(-1.0)
        );
        assert_eq!(
            agg1(
                "avg",
                "UInt64",
                &[Value::UInt64(u64::MAX), Value::UInt64(u64::MAX)]
            )
            .0,
            Value::Float64(9223372036854775807.0)
        );
        assert_eq!(
            agg1(
                "avg",
                "Decimal(9, 2)",
                &[Value::Int64(110), Value::Int64(225)]
            )
            .0,
            Value::Float64(1.675)
        );
        assert_eq!(
            agg1(
                "avg",
                "Decimal(9, 1)",
                &[Value::Int64(1), Value::Int64(2), Value::Int64(4)]
            )
            .0,
            Value::Float64(0.2333333333333333)
        );
        assert_eq!(
            agg1("avg", "Bool", &[Value::UInt64(1), Value::UInt64(0)]).0,
            Value::Float64(0.5)
        );
        let Value::Float64(x) = agg1("avg", "Int64", &[]).0 else {
            panic!()
        };
        assert!(x.is_nan(), "avg over no rows is nan");
    }

    #[test]
    fn avg_of_dates_and_times_rounds_ties_to_even() {
        let day = |n: u64| Value::UInt64(n);
        assert_eq!(
            agg1("avg", "Date", &[day(18262), day(18263)]),
            (day(18262), "Date".into())
        );
        assert_eq!(agg1("avg", "Date", &[day(18262), day(18265)]).0, day(18264));
        assert_eq!(
            agg1("avg", "Date32", &[Value::Int64(-1), Value::Int64(-2)]).0,
            Value::Int64(-2)
        );
        assert_eq!(
            agg1("avg", "Date32", &[Value::Int64(-1), Value::Int64(0)]).0,
            Value::Int64(0)
        );
        assert_eq!(
            agg1("avg", "Time", &[Value::Int64(1), Value::Int64(2)]).0,
            Value::Int64(2)
        );
        assert_eq!(
            agg1("avg", "DateTime64(3)", &[Value::Int64(1), Value::Int64(4)]),
            (Value::Int64(2), "DateTime64(3)".into())
        );
        assert_eq!(
            agg1("avg", "DateTime('Asia/Tokyo')", &[]),
            (Value::UInt64(0), "DateTime('Asia/Tokyo')".into())
        );
        let e = aggregate("avg", &["Enum8('a' = 1)"], &[]).unwrap_err();
        assert_eq!(e.error_code(), ErrorCode::IllegalTypeOfArgument);
    }

    #[test]
    fn weighted_average_and_sum_count_share_native_accumulators() {
        let rows = vec![
            vec![Value::Int64(4), Value::Int64(1)],
            vec![Value::Int64(1), Value::Int64(0)],
            vec![Value::Int64(10), Value::Int64(2)],
        ];
        assert_eq!(
            aggregate("avgWeighted", &["Int64", "Int64"], &rows)
                .unwrap()
                .0,
            Value::Float64(8.0)
        );
        let bound = coordinator_expr::AggregateFunction::bind(
            &super::AvgWeighted,
            "avgWeighted",
            &[
                coordinator_types::DataType::Int128,
                coordinator_types::DataType::Int8,
            ],
            coordinator_types::Collation::Binary,
        )
        .unwrap();
        assert_eq!(
            format!("{:?}", bound.kernel),
            "AvgWeightedKernel { numerator: F64, denominator: I8 }"
        );
        let float_rows = vec![
            vec![Value::Float64(101.5), Value::UInt64(200)],
            vec![Value::Float64(103.0), Value::UInt64(200)],
        ];
        assert_eq!(
            aggregate("avgWeighted", &["Float64", "UInt32"], &float_rows)
                .unwrap()
                .0,
            Value::Float64(102.25)
        );
        let mixed_sign = vec![vec![Value::Int64(-1), Value::UInt64(1)]];
        assert_eq!(
            aggregate("avgWeighted", &["Int8", "UInt8"], &mixed_sign)
                .unwrap()
                .0,
            Value::Float64(-1.0)
        );
        let rows = vec![vec![Value::Int64(2)], vec![Value::Int64(3)]];
        assert_eq!(
            aggregate("sumCount", &["Int16"], &rows).unwrap().0,
            Value::Tuple(Box::new([Value::Int64(5), Value::UInt64(2)]))
        );
        assert_eq!(
            aggregate("sumCount", &["Int16"], &[]).unwrap().0,
            Value::Tuple(Box::new([Value::Int64(0), Value::UInt64(0)]))
        );
    }

    #[test]
    fn sum_groups_step_runs_accumulates_decimal64_in_128_bits() {
        use coordinator_columns::{Column, ColumnBuffer};
        use coordinator_expr::{AggregateFunction, FnContext};
        use coordinator_types::{Collation, DataType};
        use std::sync::Arc;

        struct Ctx;
        impl FnContext for Ctx {
            fn now_unix_millis(&self) -> i64 {
                0
            }
            fn random_i64(&mut self) -> i64 {
                0
            }
            fn fill_random(&mut self, buf: &mut [u8]) {
                buf.fill(0);
            }
        }

        let dec64 = DataType::Decimal {
            precision: 18,
            scale: 2,
        };
        let bound = super::Sum
            .bind("sum", std::slice::from_ref(&dec64), Collation::Binary)
            .unwrap();
        let mut groups = bound.kernel.dense_group_aggregate().unwrap();
        groups.add_groups(1);

        let mut buf = ColumnBuffer::new(&dec64);
        let big = 5_000_000_000_000_000_000i64;
        for _ in 0..3 {
            buf.push(Value::Int64(big)).unwrap();
        }
        let col = Column::new(Arc::new(buf));
        let mut ctx = Ctx;
        groups.step_runs(&[0], &[0, 3], &[col], &mut ctx).unwrap();
        assert_eq!(
            groups.finalize(0, &mut ctx).unwrap(),
            Value::from_i128(15_000_000_000_000_000_000i128)
        );
    }
}
