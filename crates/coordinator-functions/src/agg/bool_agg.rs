/*!
 * Boolean aggregates `bool_and(X)`, `every(X)`, and `bool_or(X)`.
 *
 * Each folds a `Bool` or native integer (`UInt8`..`UInt64`, `Int8`..`Int64`) expression
 * (including `Nullable` and `LowCardinality` wrappers, and `Nullable(Nothing)` for the
 * `NULL` literal). NULL values are skipped; any non-zero integer counts as `true` and zero
 * counts as `false`.
 *
 * The result type is always `Nullable(Bool)`: an empty or all-NULL group returns `NULL`,
 * `false` is `Value::UInt64(0)`, and `true` is `Value::UInt64(1)`.
 *
 * # State format
 *
 * One byte: `0` for an empty group, `1` for `false`, and `2` for `true`. Merging is
 * commutative, associative, and idempotent.
 */

use std::any::Any;
use std::sync::Arc;

use coordinator_columns::{Column, ColumnBuffer, ColumnView, RowSelection};
use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, FnContext,
    GroupAggregate,
};
use coordinator_types::{Collation, DataType, Error, Result, Value};

use super::state::{corrupt, read_array};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{illegal_aggregate_argument, is_native_integer};

/** Empty group: no non-NULL value has been folded yet. */
const STATE_EMPTY: u8 = 0;
/** Group has folded at least one non-NULL value and currently evaluates to `false`. */
const STATE_FALSE: u8 = 1;
/** Group has folded at least one non-NULL value and currently evaluates to `true`. */
const STATE_TRUE: u8 = 2;

/** Register `bool_and`, its SQL-standard alias `every`, and `bool_or`. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_aggregate(
        "bool_and",
        Arity::Exact(1),
        Arc::new(BoolAgg { is_or: false }),
    );
    reg.add_aggregate("every", Arity::Exact(1), Arc::new(BoolAgg { is_or: false }));
    reg.add_aggregate(
        "bool_or",
        Arity::Exact(1),
        Arc::new(BoolAgg { is_or: true }),
    );
}

/** `bool_and` / `every` (`is_or = false`) and `bool_or` (`is_or = true`). */
#[derive(Debug)]
struct BoolAgg {
    /** `false` for logical conjunction (`bool_and`/`every`), `true` for disjunction (`bool_or`). */
    is_or: bool,
}

impl AggregateFunction for BoolAgg {
    fn bind(&self, name: &str, args: &[DataType], _: Collation) -> Result<BoundAggregate> {
        let unwrapped = args[0].remove_low_cardinality_recursive();
        let inner = unwrapped.remove_nullable();
        if !matches!(inner, DataType::Nothing) && !is_native_integer(inner) {
            return Err(illegal_aggregate_argument(name, &args[0]));
        }
        Ok(BoundAggregate {
            return_type: DataType::Bool.make_nullable(),
            kernel: Arc::new(BoolKernel { is_or: self.is_or }),
        })
    }

    /** Logical conjunction and disjunction are associative and commutative. */
    fn merges_in_any_order(&self, _: &[DataType], _: Collation) -> bool {
        true
    }

    /** Repeating an identical boolean value never changes conjunction or disjunction. */
    fn is_duplicate_insensitive(&self) -> bool {
        true
    }
}

/** Bound boolean aggregate kernel. */
#[derive(Debug)]
struct BoolKernel {
    /** `false` for `bool_and`/`every`, `true` for `bool_or`. */
    is_or: bool,
}

impl AggregateKernel for BoolKernel {
    fn can_skip_group(&self) -> bool {
        true
    }

    fn supports_ordered_runs(&self) -> bool {
        true
    }

    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(BoolAcc {
            state: STATE_EMPTY,
            is_or: self.is_or,
        })
    }

    fn dense_group_aggregate(&self) -> Option<Box<dyn GroupAggregate>> {
        Some(Box::new(BoolGroups {
            state: Vec::new(),
            is_or: self.is_or,
        }))
    }
}

/** Fold one non-NULL boolean observation into a 1-byte group state slot. */
#[inline]
fn fold_bool(slot: &mut u8, truthy: bool, is_or: bool) {
    if is_or {
        if truthy {
            *slot = STATE_TRUE;
        } else if *slot == STATE_EMPTY {
            *slot = STATE_FALSE;
        }
    } else if !truthy {
        *slot = STATE_FALSE;
    } else if *slot == STATE_EMPTY {
        *slot = STATE_TRUE;
    }
}

/** Merge two validated 1-byte group states (`0..=2`). */
#[inline]
fn merge_byte(target: &mut u8, other: u8, is_or: bool) {
    if other == STATE_EMPTY {
        return;
    }
    if *target == STATE_EMPTY {
        *target = other;
        return;
    }
    *target = if is_or {
        (*target).max(other)
    } else {
        (*target).min(other)
    };
}

/** Convert a 1-byte group state into its `Nullable(Bool)` [`Value`]. */
#[inline]
fn state_to_value(state: u8) -> Value {
    match state {
        STATE_EMPTY => Value::Null,
        STATE_FALSE => Value::UInt64(0),
        _ => Value::UInt64(1),
    }
}

/**
 * Extract the boolean truthiness of a `Bool` or native integer [`Value`], returning
 * `Ok(None)` for `Value::Null`.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` if a value of an unexpected variant reaches a bound boolean kernel.
 */
#[inline]
fn value_truth(value: &Value) -> Result<Option<bool>> {
    match value {
        Value::Null => Ok(None),
        Value::UInt64(v) => Ok(Some(*v != 0)),
        Value::Int64(v) => Ok(Some(*v != 0)),
        other => Err(Error::internal(format!(
            "unexpected value in boolean aggregate: {other:?}"
        ))),
    }
}

/** Dense 1-byte-per-group state for `bool_and`, `every`, and `bool_or`. */
struct BoolGroups {
    /** One state byte per group: `0` = empty, `1` = false, `2` = true. */
    state: Vec<u8>,
    /** `false` for `bool_and`/`every`, `true` for `bool_or`. */
    is_or: bool,
}

impl BoolGroups {
    /** Fold a typed integer/bool slice into dense group slots, honoring selection and nulls. */
    fn step_slice<T: Copy + PartialEq>(
        &mut self,
        group_ids: &[u32],
        values: &[T],
        zero: T,
        nulls: Option<&[u8]>,
        selection: &RowSelection,
    ) {
        let is_or = self.is_or;
        match nulls {
            Some(nulls) => {
                if let (Some(vals), Some(null_flags)) =
                    (selection.contiguous(values), selection.contiguous(nulls))
                {
                    for ((&group, &null_flag), &val) in group_ids.iter().zip(null_flags).zip(vals) {
                        if null_flag == 0 {
                            fold_bool(&mut self.state[group as usize], val != zero, is_or);
                        }
                    }
                } else {
                    for (row, &group) in group_ids.iter().enumerate() {
                        let src = selection.source_row(row);
                        if nulls[src] == 0 {
                            fold_bool(&mut self.state[group as usize], values[src] != zero, is_or);
                        }
                    }
                }
            }
            None => {
                if let Some(vals) = selection.contiguous(values) {
                    for (&group, &val) in group_ids.iter().zip(vals) {
                        fold_bool(&mut self.state[group as usize], val != zero, is_or);
                    }
                } else {
                    for (row, &group) in group_ids.iter().enumerate() {
                        let src = selection.source_row(row);
                        fold_bool(&mut self.state[group as usize], values[src] != zero, is_or);
                    }
                }
            }
        }
    }

    /** Fold contiguous per-group runs from a typed slice, short-circuiting on the absorbing value. */
    fn step_slice_runs<T: Copy + PartialEq>(
        &mut self,
        ids: &[u32],
        bounds: &[u32],
        values: &[T],
        zero: T,
        nulls: Option<&[u8]>,
        selection: &RowSelection,
    ) {
        let is_or = self.is_or;
        let absorbing = if is_or { STATE_TRUE } else { STATE_FALSE };
        let dense_vals = selection.contiguous(values);
        let dense_nulls = nulls.and_then(|flags| selection.contiguous(flags));
        for (&id, span) in ids.iter().zip(bounds.windows(2)) {
            let slot = &mut self.state[id as usize];
            if *slot == absorbing {
                continue;
            }
            let start = span[0] as usize;
            let end = span[1] as usize;
            match (dense_vals, nulls, dense_nulls) {
                (Some(vals), Some(_), Some(null_flags)) => {
                    for (&null_flag, &val) in null_flags[start..end].iter().zip(&vals[start..end]) {
                        if null_flag == 0 {
                            fold_bool(slot, val != zero, is_or);
                            if *slot == absorbing {
                                break;
                            }
                        }
                    }
                }
                (Some(vals), None, _) => {
                    for &val in &vals[start..end] {
                        fold_bool(slot, val != zero, is_or);
                        if *slot == absorbing {
                            break;
                        }
                    }
                }
                (_, Some(null_flags), _) => {
                    for row in start..end {
                        let src = selection.source_row(row);
                        if null_flags[src] == 0 {
                            fold_bool(slot, values[src] != zero, is_or);
                            if *slot == absorbing {
                                break;
                            }
                        }
                    }
                }
                (None, None, _) => {
                    for row in start..end {
                        let src = selection.source_row(row);
                        fold_bool(slot, values[src] != zero, is_or);
                        if *slot == absorbing {
                            break;
                        }
                    }
                }
            }
        }
    }
}

impl GroupAggregate for BoolGroups {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn add_groups(&mut self, count: usize) {
        self.state.resize(self.state.len() + count, STATE_EMPTY);
    }

    fn groups(&self) -> usize {
        self.state.len()
    }

    fn step_groups_block(
        &mut self,
        group_ids: &[u32],
        args: &[Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let column = &args[0];
        if let Some(constant) = column.constant_value() {
            let Some(truthy) = value_truth(constant)? else {
                return Ok(());
            };
            let is_or = self.is_or;
            for &group in group_ids {
                fold_bool(&mut self.state[group as usize], truthy, is_or);
            }
            return Ok(());
        }
        if let Some((buffer, selection)) = column.buffer() {
            let view = buffer.view();
            match view.values {
                ColumnView::UInt8(v) => {
                    self.step_slice(group_ids, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::UInt16(v) => {
                    self.step_slice(group_ids, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::UInt32(v) => {
                    self.step_slice(group_ids, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::UInt64(v) => {
                    self.step_slice(group_ids, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::Int8(v) => {
                    self.step_slice(group_ids, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::Int16(v) => {
                    self.step_slice(group_ids, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::Int32(v) => {
                    self.step_slice(group_ids, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::Int64(v) => {
                    self.step_slice(group_ids, v, 0, view.nulls, selection);
                    return Ok(());
                }
                _ => {}
            }
        }
        let is_or = self.is_or;
        for (row, &group) in group_ids.iter().enumerate() {
            if column.is_null(row) {
                continue;
            }
            if let Some(truthy) = value_truth(&column.value(row)?)? {
                fold_bool(&mut self.state[group as usize], truthy, is_or);
            }
        }
        Ok(())
    }

    fn step_runs(
        &mut self,
        ids: &[u32],
        bounds: &[u32],
        args: &[Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let column = &args[0];
        if let Some(constant) = column.constant_value() {
            let Some(truthy) = value_truth(constant)? else {
                return Ok(());
            };
            let is_or = self.is_or;
            for (&id, span) in ids.iter().zip(bounds.windows(2)) {
                if span[0] < span[1] {
                    fold_bool(&mut self.state[id as usize], truthy, is_or);
                }
            }
            return Ok(());
        }
        if let Some((buffer, selection)) = column.buffer() {
            let view = buffer.view();
            match view.values {
                ColumnView::UInt8(v) => {
                    self.step_slice_runs(ids, bounds, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::UInt16(v) => {
                    self.step_slice_runs(ids, bounds, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::UInt32(v) => {
                    self.step_slice_runs(ids, bounds, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::UInt64(v) => {
                    self.step_slice_runs(ids, bounds, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::Int8(v) => {
                    self.step_slice_runs(ids, bounds, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::Int16(v) => {
                    self.step_slice_runs(ids, bounds, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::Int32(v) => {
                    self.step_slice_runs(ids, bounds, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::Int64(v) => {
                    self.step_slice_runs(ids, bounds, v, 0, view.nulls, selection);
                    return Ok(());
                }
                _ => {}
            }
        }
        let is_or = self.is_or;
        let absorbing = if is_or { STATE_TRUE } else { STATE_FALSE };
        for (&id, span) in ids.iter().zip(bounds.windows(2)) {
            let slot = &mut self.state[id as usize];
            if *slot == absorbing {
                continue;
            }
            for row in span[0] as usize..span[1] as usize {
                if column.is_null(row) {
                    continue;
                }
                if let Some(truthy) = value_truth(&column.value(row)?)? {
                    fold_bool(slot, truthy, is_or);
                    if *slot == absorbing {
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<BoolGroups>()
            .ok_or_else(|| Error::internal("boolean aggregate group state types differ"))?;
        if self.is_or != other.is_or {
            return Err(Error::internal("boolean aggregate group modes differ"));
        }
        let is_or = self.is_or;
        for &(from, target) in pairs {
            merge_byte(
                &mut self.state[target as usize],
                other.state[from as usize],
                is_or,
            );
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        Ok(state_to_value(self.state[group]))
    }

    fn numeric_results(&self, range: std::ops::Range<usize>) -> Option<ColumnBuffer> {
        let slice = &self.state[range];
        let mut values = Vec::with_capacity(slice.len());
        let mut nulls = Vec::with_capacity(slice.len());
        for &state in slice {
            match state {
                STATE_EMPTY => {
                    values.push(0);
                    nulls.push(1);
                }
                STATE_FALSE => {
                    values.push(0);
                    nulls.push(0);
                }
                _ => {
                    values.push(1);
                    nulls.push(0);
                }
            }
        }
        ColumnBuffer::from_u8(&DataType::Bool, values)
            .and_then(|buffer| buffer.with_numeric_nulls(nulls))
            .ok()
    }

    fn heap_bytes(&self) -> usize {
        self.state.capacity()
    }
}

/** Single-group accumulator for `bool_and`, `every`, and `bool_or`. */
struct BoolAcc {
    /** `0` = empty, `1` = false, `2` = true. */
    state: u8,
    /** `false` for `bool_and`/`every`, `true` for `bool_or`. */
    is_or: bool,
}

impl BoolAcc {
    /** Fold a typed slice into this single accumulator with early exit on the absorbing state. */
    fn step_slice<T: Copy + PartialEq>(
        &mut self,
        rows: usize,
        values: &[T],
        zero: T,
        nulls: Option<&[u8]>,
        selection: &RowSelection,
    ) {
        let absorbing = if self.is_or { STATE_TRUE } else { STATE_FALSE };
        if self.state == absorbing {
            return;
        }
        match nulls {
            Some(nulls) => {
                if let (Some(vals), Some(null_flags)) =
                    (selection.contiguous(values), selection.contiguous(nulls))
                {
                    for (&null_flag, &val) in null_flags.iter().zip(vals) {
                        if null_flag == 0 {
                            fold_bool(&mut self.state, val != zero, self.is_or);
                            if self.state == absorbing {
                                return;
                            }
                        }
                    }
                } else {
                    for row in 0..rows {
                        let src = selection.source_row(row);
                        if nulls[src] == 0 {
                            fold_bool(&mut self.state, values[src] != zero, self.is_or);
                            if self.state == absorbing {
                                return;
                            }
                        }
                    }
                }
            }
            None => {
                if let Some(vals) = selection.contiguous(values) {
                    for &val in vals {
                        fold_bool(&mut self.state, val != zero, self.is_or);
                        if self.state == absorbing {
                            return;
                        }
                    }
                } else {
                    for row in 0..rows {
                        let src = selection.source_row(row);
                        fold_bool(&mut self.state, values[src] != zero, self.is_or);
                        if self.state == absorbing {
                            return;
                        }
                    }
                }
            }
        }
    }
}

impl AggregateAccumulator for BoolAcc {
    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        let Some(other) = (other as &mut dyn Any).downcast_mut::<Self>() else {
            return false;
        };
        if self.is_or != other.is_or {
            return false;
        }
        merge_byte(&mut self.state, other.state, self.is_or);
        true
    }

    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if let Some(truthy) = value_truth(&args[0])? {
            fold_bool(&mut self.state, truthy, self.is_or);
        }
        Ok(())
    }

    fn step_many(&mut self, n: usize, args: &[Value], ctx: &mut dyn FnContext) -> Result<()> {
        if n == 0 {
            return Ok(());
        }
        self.step(args, ctx)
    }

    fn step_block(&mut self, args: &[Column], _: &mut dyn FnContext) -> Result<()> {
        let column = &args[0];
        let rows = column.len();
        if rows == 0 {
            return Ok(());
        }
        let absorbing = if self.is_or { STATE_TRUE } else { STATE_FALSE };
        if self.state == absorbing {
            return Ok(());
        }
        if let Some(constant) = column.constant_value() {
            if let Some(truthy) = value_truth(constant)? {
                fold_bool(&mut self.state, truthy, self.is_or);
            }
            return Ok(());
        }
        if let Some((buffer, selection)) = column.buffer() {
            let view = buffer.view();
            match view.values {
                ColumnView::UInt8(v) => {
                    self.step_slice(rows, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::UInt16(v) => {
                    self.step_slice(rows, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::UInt32(v) => {
                    self.step_slice(rows, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::UInt64(v) => {
                    self.step_slice(rows, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::Int8(v) => {
                    self.step_slice(rows, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::Int16(v) => {
                    self.step_slice(rows, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::Int32(v) => {
                    self.step_slice(rows, v, 0, view.nulls, selection);
                    return Ok(());
                }
                ColumnView::Int64(v) => {
                    self.step_slice(rows, v, 0, view.nulls, selection);
                    return Ok(());
                }
                _ => {}
            }
        }
        for row in 0..rows {
            if column.is_null(row) {
                continue;
            }
            if let Some(truthy) = value_truth(&column.value(row)?)? {
                fold_bool(&mut self.state, truthy, self.is_or);
                if self.state == absorbing {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(state_to_value(self.state))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        out.push(self.state);
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let [byte] = read_array::<1>(input)?;
        if byte > STATE_TRUE {
            return Err(corrupt(format!(
                "boolean aggregate state byte is {byte}, expected 0, 1, or 2"
            )));
        }
        merge_byte(&mut self.state, byte, self.is_or);
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        0
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use coordinator_columns::{Column, ColumnBuffer, RowSelection};
    use coordinator_types::{Collation, DataType, ErrorCode, Value};

    use crate::testing::{Ctx, aggregate, bind_aggregate};

    fn eval(name: &str, ty: &str, values: &[Value]) -> (Value, DataType) {
        let rows: Vec<Vec<Value>> = values.iter().map(|v| vec![v.clone()]).collect();
        aggregate(name, &[ty], &rows).unwrap_or_else(|e| panic!("{name}({ty}): {}", e.message()))
    }

    #[test]
    fn bool_and_every_and_bool_or_handle_empty_null_and_booleans() {
        let nullable_bool = DataType::Bool.make_nullable();

        for name in ["bool_and", "every", "bool_or"] {
            assert_eq!(
                eval(name, "Bool", &[]),
                (Value::Null, nullable_bool.clone())
            );
            assert_eq!(
                eval(name, "Nullable(Bool)", &[Value::Null, Value::Null]),
                (Value::Null, nullable_bool.clone())
            );
            assert_eq!(
                eval(name, "Nullable(Nothing)", &[Value::Null]),
                (Value::Null, nullable_bool.clone())
            );
        }

        for name in ["bool_and", "every"] {
            assert_eq!(
                eval(name, "Bool", &[Value::UInt64(1), Value::UInt64(1)]).0,
                Value::UInt64(1)
            );
            assert_eq!(
                eval(name, "Bool", &[Value::UInt64(1), Value::UInt64(0)]).0,
                Value::UInt64(0)
            );
            assert_eq!(
                eval(
                    name,
                    "Nullable(Bool)",
                    &[Value::UInt64(1), Value::Null, Value::UInt64(1)]
                )
                .0,
                Value::UInt64(1)
            );
            assert_eq!(
                eval(
                    name,
                    "Nullable(Bool)",
                    &[Value::Null, Value::UInt64(0), Value::UInt64(1)]
                )
                .0,
                Value::UInt64(0)
            );
        }

        assert_eq!(
            eval("bool_or", "Bool", &[Value::UInt64(0), Value::UInt64(0)]).0,
            Value::UInt64(0)
        );
        assert_eq!(
            eval("bool_or", "Bool", &[Value::UInt64(0), Value::UInt64(1)]).0,
            Value::UInt64(1)
        );
        assert_eq!(
            eval(
                "bool_or",
                "Nullable(Bool)",
                &[Value::Null, Value::UInt64(0), Value::Null]
            )
            .0,
            Value::UInt64(0)
        );
        assert_eq!(
            eval(
                "bool_or",
                "Nullable(Bool)",
                &[Value::Null, Value::UInt64(1), Value::UInt64(0)]
            )
            .0,
            Value::UInt64(1)
        );
    }

    #[test]
    fn native_integers_and_low_cardinality_are_accepted_while_other_types_fail() {
        assert_eq!(
            eval("bool_and", "Int32", &[Value::Int64(-5), Value::Int64(7)]).0,
            Value::UInt64(1)
        );
        assert_eq!(
            eval("bool_and", "Int32", &[Value::Int64(-5), Value::Int64(0)]).0,
            Value::UInt64(0)
        );
        assert_eq!(
            eval(
                "bool_or",
                "LowCardinality(Nullable(Int64))",
                &[Value::Null, Value::Int64(0), Value::Int64(-1)]
            )
            .0,
            Value::UInt64(1)
        );
        for bad in ["String", "Float64", "Date", "Array(Bool)"] {
            let err = aggregate("bool_and", &[bad], &[]).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::IllegalTypeOfArgument, "{bad}");
        }
    }

    #[test]
    fn state_round_trip_and_corrupt_validation() {
        let mut ctx = Ctx::default();
        let bound = bind_aggregate("bool_and", Collation::Binary, &["Nullable(Bool)"]);
        let mut a = bound.kernel.new_accumulator();
        let mut b = bound.kernel.new_accumulator();
        a.step(&[Value::UInt64(1)], &mut ctx).unwrap();
        b.step(&[Value::UInt64(0)], &mut ctx).unwrap();

        let mut bytes_a = Vec::new();
        let mut bytes_b = Vec::new();
        a.write_state(&mut bytes_a).unwrap();
        b.write_state(&mut bytes_b).unwrap();
        assert_eq!(bytes_a, [2]);
        assert_eq!(bytes_b, [1]);

        let mut merged = bound.kernel.new_accumulator();
        merged.merge_state(&mut &bytes_a[..]).unwrap();
        assert_eq!(merged.finalize(&mut ctx).unwrap(), Value::UInt64(1));
        merged.merge_state(&mut &bytes_b[..]).unwrap();
        assert_eq!(merged.finalize(&mut ctx).unwrap(), Value::UInt64(0));

        let err = merged.merge_state(&mut &[3][..]).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::FormatError);
    }

    #[test]
    fn dense_group_aggregate_handles_nulls_selections_merges_and_column_output() {
        let mut ctx = Ctx::default();
        let bound = bind_aggregate("bool_or", Collation::Binary, &["Nullable(Bool)"]);
        let mut groups = bound.kernel.dense_group_aggregate().unwrap();
        groups.add_groups(3);

        let buf = ColumnBuffer::from_u8(&DataType::Bool, vec![0, 1, 0, 1])
            .unwrap()
            .with_numeric_nulls(vec![1, 0, 0, 1])
            .unwrap();
        let col = Column::new(Arc::new(buf)).selected(RowSelection::indices(vec![0, 1, 2, 3]));
        // group 0 gets NULL (row 0) and NULL (row 3) -> NULL
        // group 1 gets true (row 1) -> true
        // group 2 gets false (row 2) -> false
        groups
            .step_groups_block(&[0, 1, 2, 0], &[col], &mut ctx)
            .unwrap();

        assert_eq!(groups.finalize(0, &mut ctx).unwrap(), Value::Null);
        assert_eq!(groups.finalize(1, &mut ctx).unwrap(), Value::UInt64(1));
        assert_eq!(groups.finalize(2, &mut ctx).unwrap(), Value::UInt64(0));

        let out = groups.numeric_results(0..3).unwrap();
        assert_eq!(out.data_type(), &DataType::Bool.make_nullable());
        assert_eq!(out.value(0).unwrap(), Value::Null);
        assert_eq!(out.value(1).unwrap(), Value::UInt64(1));
        assert_eq!(out.value(2).unwrap(), Value::UInt64(0));
    }
}
