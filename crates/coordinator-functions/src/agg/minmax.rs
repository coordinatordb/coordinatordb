/*!
 * The aggregates `min(X)` and `max(X)`.
 *
 * The result is of `X`'s type (`LowCardinality` removed), and is the least or greatest
 * value under the type's order ([`compare_values`]) with the call's collation for
 * strings; of equal values the first one seen is kept. A NaN, and a NULL inside a
 * composite value, are never preferred: `min` places them after every other value and
 * `max` before, so `min` and `max` of `nan, 1, 2`
 * are 1 and 2 (and of only NaNs, nan). Over no rows the result is the type's default
 * (0, the empty string, an `Enum`'s element with the least number, ...), and the
 * `-Null` combinator ([`bind_skipping_nulls`]) handles a `Nullable` `X`. A `Variant` or
 * `Dynamic` `X` is refused.
 *
 * The state is the best value so far, by the type of `X`: for a `String`,
 * its length plus one as a little-endian `i32`, its bytes and a 0 byte (`-1` alone when
 * there is no value yet: `FF FF FF FF`); for any other type, a byte 1 and the value in
 * `RowBinary` (a byte 0 alone when there is none). `maxState('abc')` is
 * `04 00 00 00 61 62 63 00`, `minState(to_uint8(5))` is `01 05`. Merging keeps the better
 * of the two values, as a step does.
 *
 * The multi-argument `min(...)`/`max(...)` are the *scalar* functions and live in
 * `scalar/math.rs`, a separate namespace — this file owns only the aggregates.
 */

use std::cmp::Ordering;
use std::sync::Arc;

use coordinator_columns::{Column, ColumnView, RowSelection};
use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, FnContext,
    GroupAggregate,
};
use coordinator_types::{
    Collation, DataType, Error, ErrorCode, NullOrder, Result, Value, compare_values, value_bytes,
};

use coordinator_fileformat::value_codec::{read_value, write_value};

use super::bind_skipping_nulls;
use super::state::{corrupt, in_state, read_array, read_flag};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::illegal_aggregate_argument;

/** Register the aggregate `min` and `max` (single-argument). */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_aggregate(
        "min",
        Arity::Exact(1),
        Arc::new(Extremum {
            max: false,
            arbitrary: None,
        }),
    );
    reg.add_aggregate(
        "max",
        Arity::Exact(1),
        Arc::new(Extremum {
            max: true,
            arbitrary: None,
        }),
    );
    for name in ["any", "first_value"] {
        reg.add_aggregate(
            name,
            Arity::Exact(1),
            Arc::new(Extremum {
                max: false,
                arbitrary: Some(false),
            }),
        );
    }
    for name in ["anyLast", "last_value"] {
        reg.add_aggregate(
            name,
            Arity::Exact(1),
            Arc::new(Extremum {
                max: false,
                arbitrary: Some(true),
            }),
        );
    }
}

/** `min(X)` or `max(X)`. */
#[derive(Debug)]
struct Extremum {
    /** `true` for `max`, `false` for `min`. */
    max: bool,
    /** Some(false) keeps the first non-NULL row, Some(true) the last. */
    arbitrary: Option<bool>,
}

impl AggregateFunction for Extremum {
    fn bind(&self, name: &str, args: &[DataType], collation: Collation) -> Result<BoundAggregate> {
        let max = self.max;
        let arbitrary = self.arbitrary;
        bind_skipping_nulls(args, |types| match &types[0] {
            t if arbitrary.is_some() => Ok((
                t.clone(),
                Arc::new(ExtremumKernel {
                    ty: t.clone(),
                    collation,
                    max,
                    arbitrary,
                }) as Arc<dyn AggregateKernel>,
            )),
            // A Variant or Dynamic value has no order of its own across its member types,
            // and an aggregate state none at all.
            t @ (DataType::Variant(_) | DataType::Dynamic { .. }) => {
                Err(illegal_aggregate_argument(name, t))
            }
            t if !t.is_comparable() => Err(illegal_aggregate_argument(name, t)),
            t => Ok((
                t.clone(),
                Arc::new(ExtremumKernel {
                    ty: t.clone(),
                    collation,
                    max,
                    arbitrary,
                }) as Arc<dyn AggregateKernel>,
            )),
        })
    }

    fn is_duplicate_insensitive(&self) -> bool {
        self.arbitrary.is_none()
    }

    /**
     * Whether the extreme of the runs' extremes is the value one accumulator keeps:
     * only when two values that compare equal are the same value, since of equal values
     * a group keeps the first it sees. That holds for the integers, `Bool`, `Decimal`,
     * dates and times, enums, `UUID`, `IPv4`, `IPv6`, `Interval`, `FixedString`, and a
     * `String` under the binary collation; not for a float (`-0.0` equals `0.0`, every NaN
     * every other), a string under another collation, or a compound type, which may hold
     * either.
     */
    fn merges_in_any_order(&self, args: &[DataType], collation: Collation) -> bool {
        if self.arbitrary.is_some() {
            return false;
        }
        let Some(t) = args.first() else { return false };
        match t.remove_low_cardinality_recursive().remove_nullable() {
            DataType::String | DataType::FixedString(_) => collation == Collation::Binary,
            t => {
                t.is_integer()
                    || t.is_decimal()
                    || matches!(
                        t,
                        DataType::Nothing
                            | DataType::Bool
                            | DataType::Date
                            | DataType::Date32
                            | DataType::DateTime(_)
                            | DataType::DateTime64(..)
                            | DataType::Time
                            | DataType::Time64(_)
                            | DataType::Enum8(_)
                            | DataType::Enum16(_)
                            | DataType::Uuid
                            | DataType::IPv4
                            | DataType::IPv6
                            | DataType::Interval(_)
                    )
            }
        }
    }
    /**
     * `min` and `max` are associative for every type and collation: folding contiguous
     * scan ranges and merging left-to-right preserves first-occurrence tie-breaking
     * (including signed zero, NaN, and non-binary collations).
     */
    fn merges_in_order(&self, _args: &[DataType], _collation: Collation) -> bool {
        self.arbitrary.is_none()
    }
}

/** `min` or `max` bound to its argument's type and collation. */
#[derive(Debug)]
struct ExtremumKernel {
    /** The type of `X` and of the result. */
    ty: DataType,
    /** The collation strings compare under. */
    collation: Collation,
    /** `true` for `max`, `false` for `min`. */
    max: bool,
    /** Some(false) keeps the first non-NULL row, Some(true) the last. */
    arbitrary: Option<bool>,
}

impl AggregateKernel for ExtremumKernel {
    fn can_skip_group(&self) -> bool {
        true
    }

    fn window_endpoint(&self) -> Option<bool> {
        self.arbitrary
    }

    fn stored_extremum(&self) -> Option<bool> {
        (self.arbitrary.is_none() && self.collation == Collation::Binary).then_some(self.max)
    }

    fn supports_ordered_runs(&self) -> bool {
        self.arbitrary.is_none() && self.collation == Collation::Binary
    }

    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        // A NaN or a NULL inside a value goes where it is never preferred: last for `min`,
        // first for `max`.
        let (nulls, wins) = if self.max {
            (NullOrder::Least, Ordering::Greater)
        } else {
            (NullOrder::Greatest, Ordering::Less)
        };
        Box::new(ExtremumAcc {
            ty: self.ty.clone(),
            collation: self.collation,
            nulls,
            wins,
            best: None,
            arbitrary: self.arbitrary,
        })
    }

    fn dense_group_aggregate(&self) -> Option<Box<dyn GroupAggregate>> {
        if self.arbitrary.is_none() && self.ty == DataType::Float64 {
            return Some(if self.max {
                Box::new(Float64Extrema::<true>::default())
            } else {
                Box::new(Float64Extrema::<false>::default())
            });
        }
        if self.arbitrary.is_none()
            && (matches!(
                self.ty,
                DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::Date
                    | DataType::DateTime(_)
            ) || (self.max && self.ty == DataType::UInt64))
        {
            return Some(if self.max {
                Box::new(UnsignedExtrema::<true> {
                    ty: self.ty.clone(),
                    values: Vec::new(),
                })
            } else {
                Box::new(UnsignedExtrema::<false> {
                    ty: self.ty.clone(),
                    values: Vec::new(),
                })
            });
        }
        let (nulls, wins) = if self.max {
            (NullOrder::Least, Ordering::Greater)
        } else {
            (NullOrder::Greatest, Ordering::Less)
        };
        Some(Box::new(ExtremumGroups {
            ty: self.ty.clone(),
            collation: self.collation,
            nulls,
            wins,
            arbitrary: self.arbitrary,
            best: Vec::new(),
        }))
    }
}

/** Store non-null unsigned extrema up to 32 bits directly by group. The minimum
 * uses an out-of-domain initial value; the maximum's identity is already zero. */
struct UnsignedExtrema<const MAX: bool> {
    ty: DataType,
    values: Vec<u64>,
}

impl<const MAX: bool> UnsignedExtrema<MAX> {
    fn add(&mut self, group: u32, value: u64) {
        let slot = &mut self.values[group as usize];
        *slot = if MAX {
            (*slot).max(value)
        } else {
            (*slot).min(value)
        };
    }

    fn step<T: Copy + Into<u64>>(&mut self, ids: &[u32], values: &[T], selection: &RowSelection) {
        if let Some(values) = selection.contiguous(values) {
            for (&id, &value) in ids.iter().zip(values) {
                self.add(id, value.into());
            }
        } else {
            for (row, &id) in ids.iter().enumerate() {
                self.add(id, values[selection.source_row(row)].into());
            }
        }
    }

    fn runs<T: Copy + Ord + Into<u64>>(
        &mut self,
        ids: &[u32],
        bounds: &[u32],
        values: &[T],
        selection: &RowSelection,
    ) {
        let dense = selection.contiguous(values);
        for (&id, bounds) in ids.iter().zip(bounds.windows(2)) {
            let range = bounds[0] as usize..bounds[1] as usize;
            let best = if let Some(values) = dense {
                let run = values[range].iter().copied();
                if MAX { run.max() } else { run.min() }
            } else {
                let run = range.map(|i| values[selection.source_row(i)]);
                if MAX { run.max() } else { run.min() }
            };
            if let Some(value) = best {
                self.add(id, value.into());
            }
        }
    }

    fn value(&self, group: usize) -> u64 {
        let value = self.values[group];
        if !MAX && value == u64::MAX { 0 } else { value }
    }
}

impl<const MAX: bool> GroupAggregate for UnsignedExtrema<MAX> {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn groups(&self) -> usize {
        self.values.len()
    }
    fn add_groups(&mut self, count: usize) {
        self.values
            .resize(self.groups() + count, if MAX { 0 } else { u64::MAX });
    }
    fn step_groups_block(
        &mut self,
        ids: &[u32],
        args: &[Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let column = &args[0];
        if let Some((buffer, selection)) = column.buffer() {
            match buffer.view().values {
                ColumnView::UInt8(v) => {
                    return {
                        self.step(ids, v, selection);
                        Ok(())
                    };
                }
                ColumnView::UInt16(v) => {
                    return {
                        self.step(ids, v, selection);
                        Ok(())
                    };
                }
                ColumnView::UInt32(v) => {
                    return {
                        self.step(ids, v, selection);
                        Ok(())
                    };
                }
                ColumnView::UInt64(v) => {
                    return {
                        self.step(ids, v, selection);
                        Ok(())
                    };
                }
                _ => {}
            }
        }
        for (row, &id) in ids.iter().enumerate() {
            if let Some(value) = column.as_u64(row) {
                self.add(id, value);
            }
        }
        Ok(())
    }
    fn merge_from(&mut self, source: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let source = source
            .as_any()
            .downcast_ref::<Self>()
            .ok_or_else(|| Error::internal("extremum group state types differ"))?;
        for &(from, to) in pairs {
            self.add(to, source.values[from as usize]);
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
        if let Some((buffer, selection)) = column.buffer() {
            match buffer.view().values {
                ColumnView::UInt8(v) => {
                    return {
                        self.runs(ids, bounds, v, selection);
                        Ok(())
                    };
                }
                ColumnView::UInt16(v) => {
                    return {
                        self.runs(ids, bounds, v, selection);
                        Ok(())
                    };
                }
                ColumnView::UInt32(v) => {
                    return {
                        self.runs(ids, bounds, v, selection);
                        Ok(())
                    };
                }
                ColumnView::UInt64(v) => {
                    return {
                        self.runs(ids, bounds, v, selection);
                        Ok(())
                    };
                }
                _ => {}
            }
        }
        for (&id, span) in ids.iter().zip(bounds.windows(2)) {
            for row in span[0]..span[1] {
                if let Some(value) = column.as_u64(row as usize) {
                    self.add(id, value);
                }
            }
        }
        Ok(())
    }
    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::UInt64(self.value(group)))
    }
    fn numeric_results(
        &self,
        range: std::ops::Range<usize>,
    ) -> Option<coordinator_columns::ColumnBuffer> {
        use coordinator_columns::ColumnBuffer;
        let values = range.map(|i| self.value(i));
        match &self.ty {
            DataType::Date => Some(ColumnBuffer::from_dates(values.map(|v| v as u16).collect())),
            DataType::DateTime(zone) => Some(ColumnBuffer::from_datetime(
                values.map(|v| v as u32).collect(),
                zone.clone(),
            )),
            ty => ColumnBuffer::from_unsigned(ty, values.collect()).ok(),
        }
    }
    fn heap_bytes(&self) -> usize {
        self.values.capacity() * size_of::<u64>()
    }
}

/** Quiet NaN payload marking an empty `Float64Extrema` slot; any real NaN input with
 * these exact bits is normalized to canonical `f64::NAN`, avoiding a separate bitmap. */
const EMPTY_F64_BITS: u64 = 0x7ff8_0000_0000_0001;

/** Compact 8-byte-per-group `min(Float64)` / `max(Float64)` state with columnar output. */
#[derive(Default)]
struct Float64Extrema<const MAX: bool> {
    values: Vec<f64>,
}

impl<const MAX: bool> Float64Extrema<MAX> {
    #[inline]
    fn empty() -> f64 {
        f64::from_bits(EMPTY_F64_BITS)
    }

    #[inline]
    fn add(&mut self, group: u32, value: f64) {
        let value = if value.to_bits() == EMPTY_F64_BITS {
            f64::NAN
        } else {
            value
        };
        let slot = &mut self.values[group as usize];
        let best = *slot;
        let wins = if MAX { value > best } else { value < best };
        if wins || (best.is_nan() && (!value.is_nan() || best.to_bits() == EMPTY_F64_BITS)) {
            *slot = value;
        }
    }

    #[inline]
    fn value(&self, group: usize) -> f64 {
        let value = self.values[group];
        if value.to_bits() == EMPTY_F64_BITS {
            0.0
        } else {
            value
        }
    }
}

impl<const MAX: bool> GroupAggregate for Float64Extrema<MAX> {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn groups(&self) -> usize {
        self.values.len()
    }
    fn add_groups(&mut self, count: usize) {
        self.values.resize(self.groups() + count, Self::empty());
    }
    fn step_groups_block(
        &mut self,
        ids: &[u32],
        args: &[Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let column = &args[0];
        if let Some((buffer, selection)) = column.buffer() {
            let view = buffer.view();
            if view.nulls.is_none()
                && let ColumnView::Float64(values) = view.values
            {
                if let Some(slice) = selection.contiguous(values) {
                    for (&id, &v) in ids.iter().zip(slice) {
                        self.add(id, v);
                    }
                } else {
                    for (row, &id) in ids.iter().enumerate() {
                        self.add(id, values[selection.source_row(row)]);
                    }
                }
                return Ok(());
            }
        }
        for (row, &id) in ids.iter().enumerate() {
            if column.is_null(row) {
                continue;
            }
            if let Some(v) = column.value(row)?.as_f64() {
                self.add(id, v);
            }
        }
        Ok(())
    }
    fn merge_from(&mut self, source: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let source = source
            .as_any()
            .downcast_ref::<Self>()
            .ok_or_else(|| Error::internal("float extremum group state types differ"))?;
        for &(from, to) in pairs {
            let v = source.values[from as usize];
            if v.to_bits() != EMPTY_F64_BITS {
                self.add(to, v);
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
        if let Some((buffer, selection)) = column.buffer() {
            let view = buffer.view();
            if view.nulls.is_none()
                && let ColumnView::Float64(values) = view.values
            {
                if let Some(slice) = selection.contiguous(values) {
                    for (&id, span) in ids.iter().zip(bounds.windows(2)) {
                        let run = &slice[span[0] as usize..span[1] as usize];
                        if let Some(v) =
                            run.iter()
                                .copied()
                                .reduce(if MAX { f64::max } else { f64::min })
                        {
                            let v = if v == 0.0 {
                                *run.iter().find(|&&x| x == 0.0).expect("zero extremum")
                            } else if v.is_nan() {
                                run[0]
                            } else {
                                v
                            };
                            self.add(id, v);
                        }
                    }
                    return Ok(());
                }
                if let RowSelection::Indices(indices) = selection {
                    for (&id, span) in ids.iter().zip(bounds.windows(2)) {
                        let run = &indices[span[0] as usize..span[1] as usize];
                        if let Some(v) = run
                            .iter()
                            .map(|&idx| values[idx as usize])
                            .reduce(if MAX { f64::max } else { f64::min })
                        {
                            let v = if v == 0.0 {
                                run.iter()
                                    .map(|&idx| values[idx as usize])
                                    .find(|&x| x == 0.0)
                                    .expect("zero extremum")
                            } else if v.is_nan() {
                                values[run[0] as usize]
                            } else {
                                v
                            };
                            self.add(id, v);
                        }
                    }
                    return Ok(());
                }
                for (&id, span) in ids.iter().zip(bounds.windows(2)) {
                    for row in span[0]..span[1] {
                        self.add(id, values[selection.source_row(row as usize)]);
                    }
                }
                return Ok(());
            }
        }
        for (&id, span) in ids.iter().zip(bounds.windows(2)) {
            for row in span[0]..span[1] {
                let r = row as usize;
                if column.is_null(r) {
                    continue;
                }
                if let Some(v) = column.value(r)?.as_f64() {
                    self.add(id, v);
                }
            }
        }
        Ok(())
    }
    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::Float64(self.value(group)))
    }
    fn numeric_results(
        &self,
        range: std::ops::Range<usize>,
    ) -> Option<coordinator_columns::ColumnBuffer> {
        Some(coordinator_columns::ColumnBuffer::from_f64(
            range.map(|i| self.value(i)).collect(),
        ))
    }
    fn heap_bytes(&self) -> usize {
        self.values.capacity() * size_of::<f64>()
    }
}

struct ExtremumGroups {
    ty: DataType,
    collation: Collation,
    nulls: NullOrder,
    wins: Ordering,
    arbitrary: Option<bool>,
    best: Vec<Option<Value>>,
}

impl ExtremumGroups {
    /** Reduce each contiguous group before updating its state. Strict comparisons
     * keep the first equal value, and a number always displaces a NaN. */
    fn float_runs<const MAX: bool>(&mut self, ids: &[u32], bounds: &[u32], values: &[f64]) {
        let better = |best: f64, next: f64| {
            let wins = if MAX { next > best } else { next < best };
            if wins || (best.is_nan() && !next.is_nan()) {
                next
            } else {
                best
            }
        };
        for (&id, span) in ids.iter().zip(bounds.windows(2)) {
            let run = &values[span[0] as usize..span[1] as usize];
            if let Some(value) = run
                .iter()
                .copied()
                .reduce(if MAX { f64::max } else { f64::min })
            {
                // Native extrema can reduce independent lanes. Recover the first
                // representation only when equal values can have different bits.
                let value = if value == 0.0 {
                    *run.iter().find(|&&v| v == 0.0).expect("zero extremum")
                } else if value.is_nan() {
                    run[0]
                } else {
                    value
                };
                let slot = &mut self.best[id as usize];
                *slot = Some(Value::Float64(match slot {
                    Some(Value::Float64(best)) => better(*best, value),
                    _ => value,
                }));
            }
        }
    }

    /** Keep the first value on ties, including signed zeros and groups of NaNs. */
    fn step_float<const MAX: bool>(
        &mut self,
        ids: &[u32],
        values: &[f64],
        positions: &RowSelection,
    ) {
        let mut add = |group: u32, value: f64| {
            let slot = &mut self.best[group as usize];
            if let Some(Value::Float64(best)) = slot {
                let wins = if MAX { value > *best } else { value < *best };
                if wins || (best.is_nan() && !value.is_nan()) {
                    *best = value;
                }
            } else {
                *slot = Some(Value::Float64(value));
            }
        };
        if let Some(values) = positions.contiguous(values) {
            for (&group, &value) in ids.iter().zip(values) {
                add(group, value);
            }
        } else {
            for (row, &group) in ids.iter().enumerate() {
                add(group, values[positions.source_row(row)]);
            }
        }
    }

    /** Dates and timestamps have the order of their unsigned physical values. */
    fn step_unsigned<T: Copy + Into<u64>>(
        &mut self,
        groups: &[u32],
        values: &[T],
        positions: &coordinator_columns::RowSelection,
    ) {
        for (row, &group) in groups.iter().enumerate() {
            let value = values[positions.source_row(row)].into();
            let best = &mut self.best[group as usize];
            if !matches!(best, Some(Value::UInt64(current)) if value.cmp(current) != self.wins) {
                *best = Some(Value::UInt64(value));
            }
        }
    }
}

impl GroupAggregate for ExtremumGroups {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn add_groups(&mut self, count: usize) {
        self.best
            .extend(std::iter::repeat_with(|| None).take(count));
    }

    fn groups(&self) -> usize {
        self.best.len()
    }

    fn step_groups_block(
        &mut self,
        group_ids: &[u32],
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let column = &args[0];
        if self.arbitrary.is_none()
            && let Some((buffer, positions)) = column.buffer()
            && let view = buffer.view()
            && view.nulls.is_none()
        {
            match (&self.ty, view.values) {
                (DataType::Date | DataType::UInt16, ColumnView::UInt16(values)) => {
                    self.step_unsigned(group_ids, values, positions);
                    return Ok(());
                }
                (DataType::DateTime(_) | DataType::UInt32, ColumnView::UInt32(values)) => {
                    self.step_unsigned(group_ids, values, positions);
                    return Ok(());
                }
                (DataType::UInt64, ColumnView::UInt64(values)) => {
                    self.step_unsigned(group_ids, values, positions);
                    return Ok(());
                }
                (DataType::Int64, ColumnView::Int64(values)) => {
                    for (row, &group) in group_ids.iter().enumerate() {
                        let value = values[positions.source_row(row)];
                        let best = &mut self.best[group as usize];
                        if !matches!(best, Some(Value::Int64(v)) if value.cmp(v) != self.wins) {
                            *best = Some(Value::Int64(value));
                        }
                    }
                    return Ok(());
                }
                (DataType::Float64, ColumnView::Float64(values)) => {
                    if self.wins == Ordering::Greater {
                        self.step_float::<true>(group_ids, values, positions);
                    } else {
                        self.step_float::<false>(group_ids, values, positions);
                    }
                    return Ok(());
                }
                _ => {}
            }
        }
        for (row, &group) in group_ids.iter().enumerate() {
            if column.is_null(row) {
                continue;
            }
            let group = group as usize;
            let mut state = ExtremumAcc {
                ty: self.ty.clone(),
                collation: self.collation,
                nulls: self.nulls,
                wins: self.wins,
                best: self.best[group].take(),
                arbitrary: self.arbitrary,
            };
            if state.replaces_column(column, row)? {
                state.best = Some(column.value(row)?);
            }
            self.best[group] = state.best;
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
        if self.arbitrary.is_none()
            && self.ty == DataType::Float64
            && let Some((buffer, selection)) = args[0].buffer()
            && let view = buffer.view()
            && view.nulls.is_none()
            && let ColumnView::Float64(values) = view.values
            && let Some(values) = selection.contiguous(values)
        {
            if self.wins == Ordering::Greater {
                self.float_runs::<true>(ids, bounds, values);
            } else {
                self.float_runs::<false>(ids, bounds, values);
            }
            return Ok(());
        }
        for (&id, range) in ids.iter().zip(bounds.windows(2)) {
            let (start, end) = (range[0] as usize, range[1] as usize);
            let mut state = ExtremumAcc {
                ty: self.ty.clone(),
                collation: self.collation,
                nulls: self.nulls,
                wins: self.wins,
                arbitrary: self.arbitrary,
                best: self.best[id as usize].take(),
            };
            for row in start..end {
                if !args[0].is_null(row) && state.replaces_column(&args[0], row)? {
                    state.best = Some(args[0].value(row)?);
                }
            }
            self.best[id as usize] = state.best;
        }
        Ok(())
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<ExtremumGroups>()
            .ok_or_else(|| Error::internal("extremum group state types differ"))?;
        for &(from, target) in pairs {
            let Some(value) = other.best[from as usize].as_ref() else {
                continue;
            };
            let best = &mut self.best[target as usize];
            let replace = if let Some(last) = self.arbitrary {
                last || best.is_none()
            } else {
                best.as_ref().is_none_or(|best| {
                    compare_values(&self.ty, value, best, self.nulls, self.collation) == self.wins
                })
            };
            if replace {
                *best = Some(value.clone());
            }
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        Ok(self.best[group]
            .clone()
            .unwrap_or_else(|| self.ty.default_value()))
    }

    fn heap_bytes(&self) -> usize {
        let inline = self.best.capacity() * std::mem::size_of::<Option<Value>>();
        if matches!(
            self.ty,
            DataType::Int64
                | DataType::Float64
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Date
                | DataType::DateTime(_)
        ) {
            return inline;
        }
        inline
            + self
                .best
                .iter()
                .flatten()
                .map(|value| value_bytes(value) - std::mem::size_of::<Value>())
                .sum::<usize>()
    }
}

/** The running extremum of one group. */
struct ExtremumAcc {
    /** The type of `X` and of the result. */
    ty: DataType,
    /** The collation strings compare under. */
    collation: Collation,
    /** Where a NaN or a NULL inside a value compares. */
    nulls: NullOrder,
    /** How a new value compares with the best for it to replace it. */
    wins: Ordering,
    /** The best value so far; `None` before the first. */
    best: Option<Value>,
    arbitrary: Option<bool>,
}

impl ExtremumAcc {
    /** Whether `v` replaces the best value so far. */
    fn replaces(&self, v: &Value) -> bool {
        if let Some(last) = self.arbitrary {
            return last || self.best.is_none();
        }
        match &self.best {
            None => true,
            Some(best) => {
                compare_values(&self.ty, v, best, self.nulls, self.collation) == self.wins
            }
        }
    }

    fn replaces_column(&self, column: &coordinator_columns::Column, row: usize) -> Result<bool> {
        if let Some(last) = self.arbitrary {
            return Ok(last || self.best.is_none());
        }
        let Some(best) = &self.best else {
            return Ok(true);
        };
        let ordering = match self.ty.remove_low_cardinality_recursive().remove_nullable() {
            DataType::Bool
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64 => match (column.as_u64(row), best.as_u64()) {
                (Some(value), Some(best)) => Some(value.cmp(&best)),
                _ => None,
            },
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                match (column.as_i64(row), best.as_i64()) {
                    (Some(value), Some(best)) => Some(value.cmp(&best)),
                    _ => None,
                }
            }
            DataType::Float32 | DataType::Float64 => match (column.as_f64(row), best.as_f64()) {
                (Some(value), Some(best)) => value.partial_cmp(&best),
                _ => None,
            },
            DataType::String if self.collation == Collation::Binary => {
                match (column.as_bytes(row), best.as_bytes()) {
                    (Some(value), Some(best)) => Some(value.cmp(best)),
                    _ => None,
                }
            }
            _ => None,
        };
        if let Some(ordering) = ordering
            && ordering != Ordering::Equal
        {
            return Ok(ordering == self.wins);
        }
        Ok(compare_values(
            &self.ty,
            &column.value(row)?,
            best,
            self.nulls,
            self.collation,
        ) == self.wins)
    }

    fn best_row_f64(&self, column: &coordinator_columns::Column) -> Option<Option<usize>> {
        let (buffer, selection) = column.buffer()?;
        let view = buffer.view();
        let (values, nulls) = match view {
            coordinator_columns::ColumnViewWithNulls {
                values: coordinator_columns::ColumnView::Float64(values),
                nulls,
            } => (values, nulls),
            _ => return None,
        };
        let mut best: Option<(usize, f64)> = None;
        for row in 0..column.len() {
            let source = selection.source_row(row);
            if nulls.is_some_and(|nulls| nulls[source] != 0) {
                continue;
            }
            let value = values[source];
            let replaces = match best {
                None => true,
                Some((_, current)) => match (value.is_nan(), current.is_nan()) {
                    (true, true) | (true, false) => false,
                    (false, true) => true,
                    (false, false) => {
                        value.partial_cmp(&current).unwrap_or(Ordering::Equal) == self.wins
                    }
                },
            };
            if replaces {
                best = Some((row, value));
            }
        }
        Some(best.map(|(row, _)| row))
    }

    /** Reduce native integer representations, including dates and timestamps, without
     * loading a scalar value for each comparison. */
    fn integer_extreme(&self, column: &Column) -> Option<Option<Value>> {
        let (buffer, selection) = column.buffer()?;
        let view = buffer.view();
        let max = self.wins == Ordering::Greater;
        macro_rules! reduce {
            ($values:expr, $value:path, $cast:ty) => {{
                native_extreme($values, selection, view.nulls, max)
                    .map(|value| $value(value as $cast))
            }};
        }
        Some(match view.values {
            ColumnView::UInt8(values) => reduce!(values, Value::UInt64, u64),
            ColumnView::UInt16(values) => reduce!(values, Value::UInt64, u64),
            ColumnView::UInt32(values) => reduce!(values, Value::UInt64, u64),
            ColumnView::UInt64(values) => reduce!(values, Value::UInt64, u64),
            ColumnView::Int8(values) => reduce!(values, Value::Int64, i64),
            ColumnView::Int16(values) => reduce!(values, Value::Int64, i64),
            ColumnView::Int32(values) => reduce!(values, Value::Int64, i64),
            ColumnView::Int64(values) => reduce!(values, Value::Int64, i64),
            _ => return None,
        })
    }
}

fn native_extreme<T: Ord + Copy>(
    values: &[T],
    selection: &RowSelection,
    nulls: Option<&[u8]>,
    max: bool,
) -> Option<T> {
    let dense = match selection {
        RowSelection::All => Some(values),
        RowSelection::Range { start, end } => Some(&values[*start as usize..*end as usize]),
        RowSelection::Indices(_) => None,
    };
    if nulls.is_none()
        && let Some(values) = dense
    {
        return if max {
            values.iter().copied().max()
        } else {
            values.iter().copied().min()
        };
    }
    let selected = (0..selection.len(values.len()))
        .map(|row| selection.source_row(row))
        .filter(|&row| nulls.is_none_or(|nulls| nulls[row] == 0))
        .map(|row| values[row]);
    if max { selected.max() } else { selected.min() }
}

impl AggregateAccumulator for ExtremumAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        let v = &args[0];
        if self.replaces(v) {
            self.best = Some(v.clone());
        }
        Ok(())
    }

    fn step_block(
        &mut self,
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let column = &args[0];
        if self.arbitrary.is_none()
            && let Some(best) = self.integer_extreme(column)
        {
            if let Some(value) = best
                && self.replaces(&value)
            {
                self.best = Some(value);
            }
            return Ok(());
        }
        if self.arbitrary.is_none()
            && let Some(best_row) = self.best_row_f64(column)
        {
            if let Some(row) = best_row
                && self.replaces_column(column, row)?
            {
                self.best = Some(column.value(row)?);
            }
            return Ok(());
        }
        for row in 0..column.len() {
            if !column.is_null(row) && self.replaces_column(column, row)? {
                self.best = Some(column.value(row)?);
            }
        }
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(self.best.clone().unwrap_or_else(|| self.ty.default_value()))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        match (&self.ty, &self.best) {
            (DataType::String, None) => out.extend_from_slice(&(-1i32).to_le_bytes()),
            (DataType::String, Some(best)) => {
                let bytes = best.as_bytes().unwrap_or_default();
                // The state format reserves 31 bits for the size.
                let size = i32::try_from(bytes.len() + 1)
                    .map_err(|_| Error::new(ErrorCode::StringTooLong, "string or blob too big"))?;
                out.extend_from_slice(&size.to_le_bytes());
                out.extend_from_slice(bytes);
                out.push(0);
            }
            (_, None) => out.push(0),
            (ty, Some(best)) => {
                out.push(1);
                write_value(ty, best, out)?;
            }
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let value = if self.ty == DataType::String {
            match i32::from_le_bytes(read_array(input)?) {
                -1 => None,
                size if size >= 1 && size as usize <= input.len() => {
                    let (bytes, rest) = input.split_at(size as usize);
                    *input = rest;
                    let Some((&0, text)) = bytes.split_last() else {
                        return Err(corrupt(
                            "a string in a min or max state does not end with a 0 byte",
                        ));
                    };
                    Some(Value::string(text))
                }
                size => {
                    return Err(corrupt(format!(
                        "a string size of {size} in a min or max state"
                    )));
                }
            }
        } else if read_flag(input, "the value flag of a min or max state")? {
            Some(read_value(&self.ty, input).map_err(in_state)?)
        } else {
            None
        };
        if let Some(v) = value
            && self.replaces(&v)
        {
            self.best = Some(v);
        }
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        self.best
            .as_ref()
            .map_or(0, |v| value_bytes(v) - size_of::<Value>())
    }
}

#[cfg(test)]
mod tests {
    use coordinator_types::{Collation, DataType, ErrorCode, Value};

    use crate::testing::aggregate;

    /** The `min` and `max` of the values `values` of the type named `ty`. */
    fn min_max(ty: &str, values: &[Value]) -> (Value, Value) {
        let rows: Vec<Vec<Value>> = values.iter().map(|v| vec![v.clone()]).collect();
        let run = |name| {
            aggregate(name, &[ty], &rows)
                .unwrap_or_else(|e| panic!("{name}({ty}): {}", e.message()))
                .0
        };
        (run("min"), run("max"))
    }

    fn f(x: f64) -> Value {
        Value::Float64(x)
    }

    #[test]
    fn nan_is_never_preferred() {
        let nan = f64::NAN;
        for values in [
            [f(nan), f(1.0), f(2.0)],
            [f(1.0), f(nan), f(2.0)],
            [f(1.0), f(2.0), f(nan)],
        ] {
            assert_eq!(min_max("Float64", &values), (f(1.0), f(2.0)));
        }
        let (min, max) = min_max("Float64", &[f(nan), f(nan)]);
        assert!(
            matches!((min, max), (Value::Float64(a), Value::Float64(b)) if a.is_nan() && b.is_nan())
        );
    }

    #[test]
    fn equal_values_keep_the_first() {
        let (min, max) = min_max("Float64", &[f(-0.0), f(0.0)]);
        assert!(
            matches!((min, max), (Value::Float64(a), Value::Float64(b)) if a.is_sign_negative() && b.is_sign_negative())
        );
    }

    #[test]
    fn numeric_block_selection_matches_row_batches() {
        let cases = vec![
            (
                "Float64",
                vec![f(f64::NAN), f(2.0), f(-0.0), f(0.0), f(2.0), f(f64::NAN)],
            ),
            (
                "UInt64",
                vec![2, 0, 2, 1, 5, 3]
                    .into_iter()
                    .map(Value::UInt64)
                    .collect(),
            ),
        ];
        for (type_name, values) in cases {
            let ty = DataType::from_name(type_name).unwrap();
            for name in ["min", "max"] {
                let registry = crate::FunctionRegistry::builtins();
                let bound = registry
                    .resolve_aggregate(name, 1)
                    .unwrap()
                    .bind(name, std::slice::from_ref(&ty), Collation::Binary)
                    .unwrap();
                let mut block_acc = bound.kernel.new_accumulator();
                let mut row_acc = bound.kernel.new_accumulator();
                let mut ctx = crate::testing::Ctx::default();
                let mut column = coordinator_columns::ColumnBuffer::new(&ty);
                for value in &values {
                    column.push(value.clone()).unwrap();
                }
                let selection =
                    coordinator_columns::RowSelection::indices([5u32, 0, 3, 2, 4].as_slice());
                let column = coordinator_columns::Column::new(std::sync::Arc::new(column))
                    .selected(selection.clone());
                for row in 0..column.len() {
                    row_acc
                        .step(&[column.value(row).unwrap()], &mut ctx)
                        .unwrap();
                }
                block_acc.step_block(&[column], &mut ctx).unwrap();
                assert_eq!(
                    block_acc.finalize(&mut ctx).unwrap(),
                    row_acc.finalize(&mut ctx).unwrap(),
                    "{name}({type_name})"
                );
            }
        }
    }

    #[test]
    fn values_compare_by_their_type() {
        let s = Value::string;
        assert_eq!(
            min_max("String", &[s("B"), s("a"), s("é")]),
            (s("B"), s("é"))
        );
        // An Enum compares by number, not by name.
        assert_eq!(
            min_max(
                "Enum8('b' = -1, 'a' = 5)",
                &[Value::Int64(5), Value::Int64(-1)]
            ),
            (Value::Int64(-1), Value::Int64(5))
        );
        // A UUID compares its low half first.
        let (low_first, high_first) = (Value::from_u128(1 << 64), Value::from_u128(2));
        assert_eq!(
            min_max("UUID", &[low_first.clone(), high_first.clone()]),
            (low_first, high_first)
        );
        let arr = |items: &[Value]| Value::Array(items.to_vec().into());
        let arrays = [
            arr(&[Value::UInt64(1), Value::UInt64(2)]),
            arr(&[Value::UInt64(1)]),
            arr(&[Value::UInt64(2)]),
            arr(&[]),
        ];
        assert_eq!(
            min_max("Array(UInt8)", &arrays),
            (arr(&[]), arr(&[Value::UInt64(2)]))
        );
    }

    #[test]
    fn a_null_inside_a_value_is_never_preferred() {
        let arr = |items: &[Value]| Value::Array(items.to_vec().into());
        let arrays = [
            arr(&[Value::UInt64(1), Value::Null]),
            arr(&[Value::UInt64(1), Value::UInt64(2)]),
            arr(&[Value::Null]),
        ];
        let both = arr(&[Value::UInt64(1), Value::UInt64(2)]);
        assert_eq!(
            min_max("Array(Nullable(UInt8))", &arrays),
            (both.clone(), both)
        );
    }

    #[test]
    fn no_rows_give_the_type_default() {
        assert_eq!(min_max("Float64", &[]), (f(0.0), f(0.0)));
        assert_eq!(
            min_max("String", &[]),
            (Value::string(""), Value::string(""))
        );
        assert_eq!(
            min_max("Enum8('b' = -1, 'a' = 5)", &[]),
            (Value::Int64(-1), Value::Int64(-1))
        );
        assert_eq!(
            min_max("Array(UInt8)", &[]),
            (Value::Array(Box::new([])), Value::Array(Box::new([])))
        );
    }

    #[test]
    fn variant_and_dynamic_are_refused() {
        for ty in ["Dynamic", "Variant(Int8, String)"] {
            let e = aggregate("min", &[ty], &[]).unwrap_err();
            assert_eq!(e.error_code(), ErrorCode::IllegalTypeOfArgument);
        }
    }

    #[test]
    fn stored_extremum_requires_binary_collation() {
        let registry = crate::FunctionRegistry::builtins();
        let min = registry.resolve_aggregate("min", 1).unwrap();
        let binary = min
            .bind("min", &[DataType::String], Collation::Binary)
            .unwrap();
        assert_eq!(binary.kernel.stored_extremum(), Some(false));
        let locale = min
            .bind(
                "min",
                &[DataType::String],
                Collation::Locale(std::num::NonZeroU32::new(1).unwrap()),
            )
            .unwrap();
        assert_eq!(locale.kernel.stored_extremum(), None);
    }
}
