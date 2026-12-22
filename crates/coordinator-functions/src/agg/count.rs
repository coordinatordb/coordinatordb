/*!
 * `count()`, `count(*)`, and `count(X)`.
 *
 * One registration under `count` at `Arity::Range(0, 1)` covers every form: the binder
 * lowers `count(*)` to a zero-argument `count` call, and `count(X)` is the one-argument
 * form. The result is `UInt64`, and 0 (never NULL) for a group with no rows.
 *
 * `count(X)` counts the rows where `X` is not NULL when `X`'s type is `Nullable` (or
 * `LowCardinality(Nullable(T))`, or the NULL literal's `Nullable(Nothing)`), and every row
 * otherwise: the NULL a `Variant` or `Dynamic` value can hold is counted,
 * since those types are not `Nullable`.
 *
 * The state is the count as a `VarUInt`: `countState()` over three rows is
 * `03`. Merging adds the counts, saturating at `u64::MAX` as counting does.
 */

use std::sync::Arc;

use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, FnContext,
    GroupAggregate,
};
use coordinator_types::{Collation, DataType, Error, Result, Value};

use super::state::{read_var_uint, write_var_uint};
use crate::registry::{Arity, FunctionRegistry};

/** Register `count` (the single entry covering `count(*)` and `count(X)`). */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_aggregate("count", Arity::Range(0, 1), Arc::new(Count));
}

/** The `count` aggregate. */
#[derive(Debug)]
struct Count;

impl AggregateFunction for Count {
    fn bind(&self, _: &str, args: &[DataType], _: Collation) -> Result<BoundAggregate> {
        let skips_nulls = args
            .first()
            .is_some_and(|t| t.is_nullable_or_lc_nullable() || t.is_only_null());
        Ok(BoundAggregate {
            return_type: DataType::UInt64,
            kernel: Arc::new(CountKernel { skips_nulls }),
        })
    }

    /**
     * `count`'s finalized value is exactly its step count, so it is the one aggregate
     * eligible for the operator's `count(*)` row-count fast path (see
     * [`AggregateFunction::is_row_count`]). The caller additionally restricts that path
     * to the bare zero-argument `count(*)` form.
     */
    fn is_row_count(&self) -> bool {
        true
    }

    /** Counts add up whatever the runs. */
    fn merges_in_any_order(&self, _: &[DataType], _: Collation) -> bool {
        true
    }
}

/** `count` bound to its argument's type. */
#[derive(Debug)]
struct CountKernel {
    /** The argument is `Nullable`, so a NULL is not counted. */
    skips_nulls: bool,
}

impl AggregateKernel for CountKernel {
    fn can_skip_group(&self) -> bool {
        true
    }

    fn supports_ordered_runs(&self) -> bool {
        true
    }

    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(CountAcc {
            n: 0,
            skips_nulls: self.skips_nulls,
        })
    }

    fn dense_distinct_groups(&self, types: &[DataType]) -> Option<Box<dyn GroupAggregate>> {
        super::collection::unsigned_distinct_groups(types)
            .or_else(|| super::collection::binary_distinct_groups(types))
            .or_else(|| super::collection::float_distinct_groups(types))
    }

    fn dense_group_aggregate(&self) -> Option<Box<dyn GroupAggregate>> {
        Some(Box::new(CountGroups {
            counts: Vec::new(),
            skips_nulls: self.skips_nulls,
        }))
    }
}

struct CountGroups {
    counts: Vec<u64>,
    skips_nulls: bool,
}

impl CountGroups {
    /** Accumulate a block locally when the group domain is small. Apply
     * saturation to the persistent totals once per group. */
    fn add_rows(&mut self, groups: &[u32], present: impl Fn(usize) -> u64) {
        const BINS: usize = 128;
        if self.counts.len() <= BINS && groups.len() >= 1024 {
            let mut bins = [[0u64; BINS]; 4];
            let (chunks, tail) = groups.as_chunks::<4>();
            for (chunk, ids) in chunks.iter().enumerate() {
                for (i, (lane, &group)) in bins.iter_mut().zip(ids).enumerate() {
                    lane[group as usize] += present(chunk * 4 + i);
                }
            }
            for (i, &group) in tail.iter().enumerate() {
                bins[0][group as usize] += present(chunks.len() * 4 + i);
            }
            for (group, count) in self.counts.iter_mut().enumerate() {
                *count = count.saturating_add(bins.iter().map(|lane| lane[group]).sum());
            }
        } else {
            for (row, &group) in groups.iter().enumerate() {
                let count = &mut self.counts[group as usize];
                *count = count.saturating_add(present(row));
            }
        }
    }
}

impl GroupAggregate for CountGroups {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn row_counts(&mut self) -> Option<&mut [u64]> {
        (!self.skips_nulls).then_some(self.counts.as_mut_slice())
    }

    fn add_groups(&mut self, count: usize) {
        self.counts.resize(self.counts.len() + count, 0);
    }

    fn groups(&self) -> usize {
        self.counts.len()
    }

    fn step_groups_block(
        &mut self,
        group_ids: &[u32],
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        if !self.skips_nulls {
            if let Some(groups) = super::repeated_groups(group_ids) {
                for (group, rows) in groups {
                    self.counts[group] = self.counts[group].saturating_add(rows);
                }
                return Ok(());
            }
            self.add_rows(group_ids, |_| 1);
            return Ok(());
        }
        let argument = args.first();
        if let Some((buffer, selection)) = argument.and_then(|column| column.buffer()) {
            let view = buffer.view();
            if !matches!(
                view.values,
                coordinator_columns::ColumnView::Values(_)
                    | coordinator_columns::ColumnView::Dictionary { .. }
            ) {
                if let Some(nulls) = view.nulls.and_then(|flags| selection.contiguous(flags)) {
                    self.add_rows(group_ids, |row| u64::from(nulls[row] == 0));
                    return Ok(());
                }
                for (row, &group) in group_ids.iter().enumerate() {
                    if !view.is_null(selection.source_row(row)) {
                        let count = &mut self.counts[group as usize];
                        *count = count.saturating_add(1);
                    }
                }
                return Ok(());
            }
        }
        for (row, &group) in group_ids.iter().enumerate() {
            if argument.is_some_and(|column| column.is_null(row)) {
                continue;
            }
            let count = &mut self.counts[group as usize];
            *count = count.saturating_add(1);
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
        for (&id, range) in ids.iter().zip(bounds.windows(2)) {
            let (start, end) = (range[0] as usize, range[1] as usize);
            let count = if self.skips_nulls {
                (start..end).filter(|&row| !args[0].is_null(row)).count()
            } else {
                end - start
            };
            self.counts[id as usize] = self.counts[id as usize].saturating_add(count as u64);
        }
        Ok(())
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<CountGroups>()
            .ok_or_else(|| Error::internal("count group state types differ"))?;
        for &(from, target) in pairs {
            let count = &mut self.counts[target as usize];
            *count = count.saturating_add(other.counts[from as usize]);
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::UInt64(self.counts[group]))
    }

    fn numeric_results(
        &self,
        range: std::ops::Range<usize>,
    ) -> Option<coordinator_columns::ColumnBuffer> {
        Some(coordinator_columns::ColumnBuffer::from_u64(
            self.counts[range].to_vec(),
        ))
    }

    fn heap_bytes(&self) -> usize {
        self.counts.capacity() * std::mem::size_of::<u64>()
    }
}

/** Running count for one group. */
struct CountAcc {
    /** Rows counted so far; saturates at `u64::MAX` instead of overflowing. */
    n: u64,
    /** The argument is `Nullable`, so a NULL is not counted. */
    skips_nulls: bool,
}

impl CountAcc {
    /** Whether the row `args` counts. */
    fn counts(&self, args: &[Value]) -> bool {
        !(self.skips_nulls && args.first().is_some_and(Value::is_null))
    }
}

impl AggregateAccumulator for CountAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if self.counts(args) {
            self.n = self.n.saturating_add(1);
        }
        Ok(())
    }

    fn step_block(
        &mut self,
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let Some(column) = args.first() else {
            return Ok(());
        };
        if !self.skips_nulls {
            self.n = self.n.saturating_add(column.len() as u64);
            return Ok(());
        }
        use coordinator_columns::RowSelection;
        let count = if let Some((buffer, selection)) = column.buffer() {
            let view = buffer.view();
            if let Some(nulls) = view.nulls {
                match selection {
                    RowSelection::All => nulls.iter().filter(|&&flag| flag == 0).count(),
                    RowSelection::Range { start, end } => nulls[*start as usize..*end as usize]
                        .iter()
                        .filter(|&&flag| flag == 0)
                        .count(),
                    RowSelection::Indices(indices) => indices
                        .iter()
                        .filter(|&&row| nulls[row as usize] == 0)
                        .count(),
                }
            } else {
                (0..column.len())
                    .filter(|&row| !view.is_null(selection.source_row(row)))
                    .count()
            }
        } else if column
            .constant_value()
            .is_some_and(|value| !value.is_null())
        {
            column.len()
        } else {
            0
        } as u64;
        self.n = self.n.saturating_add(count);
        Ok(())
    }

    fn step_many(&mut self, n: usize, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        // Repeating the SAME row `n` times adds `n` when the row counts — the closed form
        // of `n` `step` calls. This lets the `count(*)` fast path apply a whole hash-join
        // bucket in O(1) instead of `n` virtual `step` calls.
        if self.counts(args) {
            self.n = self.n.saturating_add(n as u64);
        }
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::UInt64(self.n))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_var_uint(self.n, out);
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        self.n = self.n.saturating_add(read_var_uint(input)?);
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        0
    }
}

#[cfg(test)]
mod tests {
    use coordinator_types::{DataType, Value};

    use crate::testing::aggregate;

    fn count(types: &[&str], rows: &[Vec<Value>]) -> Value {
        let (v, t) = aggregate("count", types, rows).expect("count never errors");
        assert_eq!(t, DataType::UInt64);
        v
    }

    #[test]
    fn count_x_skips_nulls_of_a_nullable_argument() {
        let rows = [
            vec![Value::Int64(1)],
            vec![Value::Null],
            vec![Value::Int64(2)],
        ];
        assert_eq!(count(&["Nullable(Int64)"], &rows), Value::UInt64(2));
        assert_eq!(
            count(&["LowCardinality(Nullable(String))"], &[vec![Value::Null]]),
            Value::UInt64(0)
        );
        assert_eq!(
            count(&["Nullable(Nothing)"], &[vec![Value::Null]]),
            Value::UInt64(0)
        );
    }

    #[test]
    fn count_x_counts_the_null_of_a_variant_or_dynamic() {
        assert_eq!(
            count(
                &["Variant(UInt8, String)"],
                &[vec![Value::Null], vec![Value::Null]]
            ),
            Value::UInt64(2)
        );
        assert_eq!(count(&["Dynamic"], &[vec![Value::Null]]), Value::UInt64(1));
    }

    #[test]
    fn count_star_counts_every_row() {
        assert_eq!(count(&[], &[vec![], vec![], vec![]]), Value::UInt64(3));
    }

    #[test]
    fn count_of_no_rows_is_zero_not_null() {
        assert_eq!(count(&["Nullable(Int64)"], &[]), Value::UInt64(0));
        assert_eq!(count(&[], &[]), Value::UInt64(0));
    }

    #[test]
    fn step_many_is_n_steps() {
        use crate::testing::{Ctx, bind_aggregate};
        use coordinator_types::Collation;
        let bound = bind_aggregate("count", Collation::Binary, &["Nullable(Int64)"]);
        let mut acc = bound.kernel.new_accumulator();
        let mut ctx = Ctx::default();
        acc.step_many(5, &[Value::Int64(1)], &mut ctx).unwrap();
        acc.step_many(7, &[Value::Null], &mut ctx).unwrap();
        acc.step(&[Value::Int64(1)], &mut ctx).unwrap();
        assert_eq!(acc.finalize(&mut ctx).unwrap(), Value::UInt64(6));
    }
}
