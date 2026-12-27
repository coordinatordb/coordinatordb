/*! Typed native aggregate kernels and their combinators. */

mod bitmap;
mod bool_agg;
mod collection;
mod collection_extra;
pub(crate) mod combinator;
mod concat;
mod count;
mod event;
mod json_agg;
mod map;
mod minmax;
mod ordered_set;
mod quantile;
pub(crate) mod state;
pub(crate) mod state_check;
mod statistics;
mod stats_extra;
pub(crate) mod sum;
mod theta;
mod topk;
mod uniq;
mod uniq_bias;
pub(crate) mod user_aggregate;

use std::sync::Arc;

use coordinator_expr::{
    AggregateAccumulator, AggregateKernel, BoundAggregate, FnContext, GroupAggregate,
};
use coordinator_types::{DataType, Error, Result, Value};

/** A verified short cycle lets an aggregate count occurrences without a write per row. */
fn repeated_groups(ids: &[u32]) -> Option<impl ExactSizeIterator<Item = (usize, u64)> + '_> {
    if ids.len() < 512 {
        return None;
    }
    let period = ids[1..=64].iter().position(|id| *id == ids[0])? + 1;
    let matched = ids[period..].eq(&ids[..ids.len() - period]);
    if !matched {
        return None;
    }
    let repeats = (ids.len() / period) as u64;
    let tail = ids.len() % period;
    Some(
        ids[..period]
            .iter()
            .enumerate()
            .map(move |(position, &id)| (id as usize, repeats + u64::from(position < tail))),
    )
}

use self::state::read_flag;
use crate::FunctionRegistry;

/**
 * Register every aggregate family into `reg`'s aggregate namespace. Adding a family is
 * a one-line change here plus its own submodule.
 */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    count::register(reg);
    sum::register(reg);
    minmax::register(reg);
    collection::register(reg);
    collection_extra::register(reg);
    map::register(reg);
    statistics::register(reg);
    stats_extra::register(reg);
    quantile::register(reg);
    ordered_set::register(reg);
    uniq::register(reg);
    topk::register(reg);
    concat::register(reg);
    event::register(reg);
    bitmap::register(reg);
    bool_agg::register(reg);
    json_agg::register(reg);
}

/**
 * Bind an aggregate call over the argument types `args` under the engine's `-Null`
 * combinator, which every aggregate here but `count`, `total`, and the JSON aggregates
 * follows. `rule` gets the argument types with domains as their storage types,
 * `LowCardinality` removed at every depth, and `Nullable` removed, and gives the result
 * type over them and the kernel that folds values of those types.
 *
 * - A NULL argument (`Nullable(Nothing)`) gives `Nullable(Nothing)`, and the call is NULL.
 * - With a `Nullable` argument the result is `rule`'s made `Nullable`: a row whose
 *   `Nullable` argument is NULL is skipped, and a group with no other row is NULL.
 * - Otherwise the result is `rule`'s.
 *
 * # Errors
 *
 * Whatever `rule` returns, normally `ILLEGAL_TYPE_OF_ARGUMENT` for a type the aggregate
 * does not take.
 *
 * # Examples
 *
 * `sum(Nullable(Int32))` is `rule(&[Int32])`'s `Int64` made `Nullable(Int64)`; over the
 * rows 1, NULL, 2 the kernel `rule` gave folds 1 and 2, and over only NULLs the call is
 * NULL.
 */
pub(crate) fn bind_skipping_nulls(
    args: &[DataType],
    rule: impl FnOnce(&[DataType]) -> Result<(DataType, Arc<dyn AggregateKernel>)>,
) -> Result<BoundAggregate> {
    bind_skipping_nulls_impl(args, false, rule)
}

/**
 * Bind an aggregate with the engine's legacy nullable adapter: rows containing NULL are
 * skipped, but the result stays non-nullable and states never gain an outer null flag.
 * `sumCount` uses this contract because its inner count already records whether any row
 * was seen.
 */
pub(crate) fn bind_skipping_nulls_legacy(
    args: &[DataType],
    rule: impl FnOnce(&[DataType]) -> Result<(DataType, Arc<dyn AggregateKernel>)>,
) -> Result<BoundAggregate> {
    bind_skipping_nulls_impl(args, true, rule)
}

fn bind_skipping_nulls_impl(
    args: &[DataType],
    legacy: bool,
    rule: impl FnOnce(&[DataType]) -> Result<(DataType, Arc<dyn AggregateKernel>)>,
) -> Result<BoundAggregate> {
    let types: Vec<DataType> = args
        .iter()
        .map(|t| t.storage_type().remove_low_cardinality_recursive())
        .collect();
    if types.iter().any(DataType::is_only_null) {
        return Ok(BoundAggregate {
            return_type: DataType::Nothing.make_nullable(),
            kernel: Arc::new(AlwaysNull),
        });
    }
    let nullable: Arc<[bool]> = types.iter().map(DataType::is_nullable).collect();
    if !nullable.contains(&true) {
        let (return_type, kernel) = rule(&types)?;
        return Ok(BoundAggregate {
            return_type,
            kernel,
        });
    }
    let inner: Vec<DataType> = types.iter().map(|t| t.remove_nullable().clone()).collect();
    let (return_type, kernel) = rule(&inner)?;
    let return_type = if legacy {
        return_type
    } else {
        return_type.make_nullable()
    };
    // Composite results such as `Array` or `Map` cannot be wrapped in `Nullable`; an empty or
    // all-NULL group must return the inner aggregate's empty value rather than `Value::Null`.
    let returns_null = !legacy && return_type.holds_null();
    Ok(BoundAggregate {
        return_type,
        kernel: Arc::new(SkipNulls {
            inner: kernel,
            nullable,
            legacy,
            returns_null,
        }),
    })
}

/** The kernel of a call over a NULL argument: every group is NULL. */
#[derive(Debug)]
struct AlwaysNull;

impl AggregateKernel for AlwaysNull {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(AlwaysNull)
    }
}

impl AggregateAccumulator for AlwaysNull {
    fn step(&mut self, _: &[Value], _: &mut dyn FnContext) -> Result<()> {
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::Null)
    }

    /** A group whose argument is always NULL has nothing to keep: its state is empty. */
    fn write_state(&self, _: &mut Vec<u8>) -> Result<()> {
        Ok(())
    }

    fn merge_state(&mut self, _: &mut &[u8]) -> Result<()> {
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        0
    }
}

/** A kernel under the `-Null` combinator: `inner` folds the rows whose `Nullable` arguments are not NULL. */
#[derive(Debug)]
struct SkipNulls {
    /** The kernel over the argument types without `Nullable`. */
    inner: Arc<dyn AggregateKernel>,
    /** Which arguments are `Nullable`, by position. */
    nullable: Arc<[bool]>,
    /** Preserve the non-nullable result and unflagged state used by legacy aggregates. */
    legacy: bool,
    /** Whether an empty/all-NULL group returns `Value::Null` (false for non-nullable outputs). */
    returns_null: bool,
}

impl AggregateKernel for SkipNulls {
    fn can_skip_group(&self) -> bool {
        self.inner.can_skip_group()
    }

    fn supports_float64_window_mean(&self) -> bool {
        self.inner.supports_float64_window_mean()
    }

    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(SkipNullsAcc {
            inner: self.inner.new_accumulator(),
            nullable: self.nullable.clone(),
            seen: false,
            legacy: self.legacy,
            returns_null: self.returns_null,
        })
    }

    fn dense_group_aggregate(&self) -> Option<Box<dyn GroupAggregate>> {
        Some(Box::new(SkipNullsGroups {
            inner: self.inner.dense_group_aggregate()?,
            nullable: self.nullable.clone(),
            seen: Vec::new(),
            returns_null: self.returns_null,
        }))
    }
}

struct SkipNullsGroups {
    inner: Box<dyn GroupAggregate>,
    nullable: Arc<[bool]>,
    seen: Vec<bool>,
    returns_null: bool,
}

impl GroupAggregate for SkipNullsGroups {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn float_totals(&mut self) -> Option<(&mut [f64], Option<&mut [u64]>, Option<&mut [bool]>)> {
        if self.nullable.len() != 1 {
            return None;
        }
        let (sums, denoms, inner_seen) = self.inner.float_totals()?;
        if inner_seen.is_some() {
            return None;
        }
        Some((sums, denoms, Some(self.seen.as_mut_slice())))
    }

    fn add_groups(&mut self, count: usize) {
        self.inner.add_groups(count);
        self.seen.resize(self.seen.len() + count, false);
    }

    fn groups(&self) -> usize {
        self.seen.len()
    }

    fn step_groups_block(
        &mut self,
        group_ids: &[u32],
        args: &[coordinator_columns::Column],
        ctx: &mut dyn FnContext,
    ) -> Result<()> {
        // A contiguous null map can be applied while updating floating-point
        // totals, preserving row order without gathering a second copy of the group IDs.
        if let ([arg], [true]) = (args, self.nullable.as_ref())
            && let Some((buffer, selection)) = arg.buffer()
            && let view = buffer.view()
            && let Some(nulls) = view.nulls.and_then(|flags| selection.contiguous(flags))
            && let Some((sums, counts, None)) = self.inner.float_totals()
        {
            fn accumulate<T: Copy + Into<f64>>(
                values: &[T],
                nulls: &[u8],
                ids: &[u32],
                sums: &mut [f64],
                mut counts: Option<&mut [u64]>,
                seen: &mut [bool],
            ) {
                // For a small average state, its counts already record which groups
                // received a value. Update presence once per group after the block.
                if seen.len() <= ids.len() / 4
                    && let Some(counts) = counts.as_deref_mut()
                {
                    for ((&group, &flag), &value) in ids.iter().zip(nulls).zip(values) {
                        if flag == 0 {
                            let group = group as usize;
                            sums[group] += value.into();
                            counts[group] = counts[group].wrapping_add(1);
                        }
                    }
                    for (seen, &count) in seen.iter_mut().zip(counts.iter()) {
                        *seen |= count != 0;
                    }
                    return;
                }
                for ((&group, &flag), &value) in ids.iter().zip(nulls).zip(values) {
                    if flag == 0 {
                        let group = group as usize;
                        sums[group] += value.into();
                        if let Some(counts) = counts.as_deref_mut() {
                            counts[group] = counts[group].wrapping_add(1);
                        }
                        seen[group] = true;
                    }
                }
            }
            match view.values {
                coordinator_columns::ColumnView::Float64(values) => {
                    accumulate(
                        selection.contiguous(values).expect("contiguous flags"),
                        nulls,
                        group_ids,
                        sums,
                        counts,
                        &mut self.seen,
                    );
                    return Ok(());
                }
                coordinator_columns::ColumnView::Float32(values) => {
                    accumulate(
                        selection.contiguous(values).expect("contiguous flags"),
                        nulls,
                        group_ids,
                        sums,
                        counts,
                        &mut self.seen,
                    );
                    return Ok(());
                }
                _ => {}
            }
        }
        if all_present(args, &self.nullable) {
            self.inner.step_groups_block(group_ids, args, ctx)?;
            for &group in group_ids {
                self.seen[group as usize] = true;
            }
            return Ok(());
        }
        let mut indices = Vec::with_capacity(group_ids.len());
        let mut retained = Vec::with_capacity(group_ids.len());
        for_each_present(args, &self.nullable, group_ids.len(), |row| {
            let group = group_ids[row];
            indices.push(row as u32);
            retained.push(group);
            self.seen[group as usize] = true;
        });
        if indices.is_empty() {
            return Ok(());
        }
        let selection = coordinator_columns::RowSelection::indices(indices);
        let selected = args
            .iter()
            .map(|column| column.selected(selection.clone()))
            .collect::<Vec<_>>();
        self.inner.step_groups_block(&retained, &selected, ctx)
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<SkipNullsGroups>()
            .ok_or_else(|| Error::internal("nullable aggregate group state types differ"))?;
        self.inner.merge_from(other.inner.as_ref(), pairs)?;
        for &(from, target) in pairs {
            self.seen[target as usize] |= other.seen[from as usize];
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, ctx: &mut dyn FnContext) -> Result<Value> {
        if self.seen[group] || !self.returns_null {
            self.inner.finalize(group, ctx)
        } else {
            Ok(Value::Null)
        }
    }

    fn heap_bytes(&self) -> usize {
        self.inner.heap_bytes() + self.seen.capacity() * std::mem::size_of::<bool>()
    }
}

/** One group under the `-Null` combinator. */
struct SkipNullsAcc {
    /** The group's state over the rows folded so far. */
    inner: Box<dyn AggregateAccumulator>,
    /** Which arguments are `Nullable`, by position. */
    nullable: Arc<[bool]>,
    /** A row has been folded, so the group is not NULL. */
    seen: bool,
    legacy: bool,
    returns_null: bool,
}

/** Dense values with an empty validity map can pass directly to the inner aggregate. */
fn all_present(args: &[coordinator_columns::Column], nullable: &[bool]) -> bool {
    args.iter().zip(nullable).all(|(column, &check)| {
        if !check {
            return true;
        }
        if let Some(value) = column.constant_value() {
            return !value.is_null();
        }
        column.buffer().is_some_and(|(buffer, selection)| {
            use coordinator_columns::{ColumnView, RowSelection};
            let view = buffer.view();
            if matches!(
                view.values,
                ColumnView::Dictionary { .. } | ColumnView::Values(_)
            ) {
                return false;
            }
            view.nulls.is_none_or(|flags| match selection {
                RowSelection::Range { start, end } => flags[*start as usize..*end as usize]
                    .iter()
                    .all(|&v| v == 0),
                _ => flags.iter().all(|&v| v == 0),
            })
        })
    })
}

/** Visit logical rows in input order after applying the aggregate's null checks. */
fn for_each_present(
    args: &[coordinator_columns::Column],
    nullable: &[bool],
    rows: usize,
    mut keep: impl FnMut(usize),
) {
    use coordinator_columns::ColumnView;
    if let ([arg], [true]) = (args, nullable)
        && let Some((buffer, selection)) = arg.buffer()
        && let view = buffer.view()
        && let Some(flags) = view.nulls
        && !matches!(
            view.values,
            ColumnView::Values(_) | ColumnView::Dictionary { .. }
        )
    {
        if let Some(flags) = selection.contiguous(flags) {
            for (row, &flag) in flags.iter().enumerate() {
                if flag == 0 {
                    keep(row);
                }
            }
        } else {
            for row in 0..rows {
                if flags[selection.source_row(row)] == 0 {
                    keep(row);
                }
            }
        }
        return;
    }
    for row in 0..rows {
        if !args
            .iter()
            .zip(nullable)
            .any(|(arg, &check)| check && arg.is_null(row))
        {
            keep(row);
        }
    }
}

impl SkipNullsAcc {
    /** Whether the row `args` has NULL in a `Nullable` argument, so it is skipped. */
    fn skips(&self, args: &[Value]) -> bool {
        args.iter()
            .zip(self.nullable.iter())
            .any(|(v, &nullable)| nullable && v.is_null())
    }
}

impl AggregateAccumulator for SkipNullsAcc {
    fn step(&mut self, args: &[Value], ctx: &mut dyn FnContext) -> Result<()> {
        if self.skips(args) {
            return Ok(());
        }
        self.inner.step(args, ctx)?;
        self.seen = true;
        Ok(())
    }

    fn step_f64_sum_count(&mut self, sum: f64, count: u64) -> bool {
        if self.nullable.len() != 1 {
            return false;
        }
        if !self.inner.step_f64_sum_count(sum, count) {
            return false;
        }
        if count != 0 {
            self.seen = true;
        }
        true
    }

    fn step_many(&mut self, n: usize, args: &[Value], ctx: &mut dyn FnContext) -> Result<()> {
        if n == 0 || self.skips(args) {
            return Ok(());
        }
        self.inner.step_many(n, args, ctx)?;
        self.seen = true;
        Ok(())
    }

    fn step_block(
        &mut self,
        args: &[coordinator_columns::Column],
        ctx: &mut dyn FnContext,
    ) -> Result<()> {
        let rows = args.first().map_or(0, coordinator_columns::Column::len);
        if rows > 0 && all_present(args, &self.nullable) {
            self.inner.step_block(args, ctx)?;
            self.seen = true;
            return Ok(());
        }
        let mut indices = Vec::with_capacity(rows);
        for_each_present(args, &self.nullable, rows, |row| indices.push(row as u32));
        if indices.is_empty() {
            return Ok(());
        }
        let selection = coordinator_columns::RowSelection::indices(indices);
        let selected = args
            .iter()
            .map(|column| column.selected(selection.clone()))
            .collect::<Vec<_>>();
        self.inner.step_block(&selected, ctx)?;
        self.seen = true;
        Ok(())
    }

    fn finalize(&mut self, ctx: &mut dyn FnContext) -> Result<Value> {
        if self.seen || !self.returns_null {
            self.inner.finalize(ctx)
        } else {
            Ok(Value::Null)
        }
    }

    /**
     * The engine's state under `-Null`: a byte 1 and the inner state once a row has been
     * folded, a byte 0 alone before: `sumState(to_nullable(5))` is
     * `01 05 00 00 00 00 00 00 00`. Legacy adapters write only the inner state.
     */
    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        if self.legacy {
            return self.inner.write_state(out);
        }
        out.push(u8::from(self.seen));
        if self.seen {
            self.inner.write_state(out)?;
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        if self.legacy || read_flag(input, "the value flag of a state under -Null")? {
            self.inner.merge_state(input)?;
            self.seen = true;
        }
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        size_of_val(&*self.inner) + self.inner.heap_bytes()
    }
}

#[cfg(test)]
mod tests {
    use coordinator_types::{DataType, ErrorCode, Value};

    use crate::FunctionRegistry;
    use crate::testing::aggregate;

    /** The result of `name` over one argument of the type named `ty` and the rows `values`, with its type. */
    fn agg1(name: &str, ty: &str, values: &[Value]) -> (Value, String) {
        let rows: Vec<Vec<Value>> = values.iter().map(|v| vec![v.clone()]).collect();
        let (v, t) = aggregate(name, &[ty], &rows)
            .unwrap_or_else(|e| panic!("{name}({ty}): {}", e.message()));
        (v, t.to_string())
    }

    /**
     * The families register under the aggregate namespace and are classified as
     * aggregates, and the scalar/aggregate namespaces stay separate (an aggregate
     * name does not resolve as a scalar).
     */
    #[test]
    fn aggregates_register_and_classify() {
        let reg = FunctionRegistry::builtins();
        for (name, argc) in [
            ("count", 0usize),
            ("count", 1),
            ("sum", 1),
            ("avg", 1),
            ("min", 1),
            ("max", 1),
            ("group_concat", 1),
            ("group_concat", 2),
            ("string_agg", 1),
            ("string_agg", 2),
        ] {
            assert!(
                reg.resolve_aggregate(name, argc).is_ok(),
                "{name}/{argc} should resolve"
            );
            assert!(
                reg.is_aggregate(name),
                "{name} should classify as an aggregate"
            );
        }
        // Case-insensitive, like every other function name.
        assert!(reg.resolve_aggregate("COUNT", 0).is_ok());
        assert!(reg.is_aggregate("SUM"));
        // Namespaces are separate: an aggregate name is unknown as a scalar.
        assert!(reg.resolve_scalar("sum", 1).is_err());
        assert!(reg.resolve_scalar("group_concat", 1).is_err());
    }

    /** Wrong argument counts are rejected with the registry's wrong-arity error. */
    #[test]
    fn registered_arities_reject_bad_argc() {
        let reg = FunctionRegistry::builtins();
        for (name, argc) in [
            ("count", 2),
            ("sum", 0),
            ("sum", 2),
            ("group_concat", 0),
            ("group_concat", 3),
            ("string_agg", 3),
        ] {
            let e = reg.resolve_aggregate(name, argc).unwrap_err();
            assert_eq!(
                e.error_code(),
                ErrorCode::WrongArgumentCount,
                "{name}/{argc}"
            );
        }
    }

    /**
     * The `-Null` combinator: a `Nullable` argument makes the result `Nullable`, NULL rows
     * are skipped, and a group of only NULLs (or no rows) is NULL; a NULL argument gives
     * `Nullable(Nothing)`.
     */
    #[test]
    fn nullable_arguments_skip_nulls_and_give_null_for_none() {
        let some = [Value::Int64(1), Value::Null, Value::Int64(2)];
        assert_eq!(
            agg1("sum", "Nullable(Int32)", &some),
            (Value::Int64(3), "Nullable(Int64)".into())
        );
        assert_eq!(
            agg1("sum", "Nullable(Int32)", &[Value::Null, Value::Null]),
            (Value::Null, "Nullable(Int64)".into())
        );
        assert_eq!(
            agg1("max", "LowCardinality(Nullable(Int8))", &[]),
            (Value::Null, "Nullable(Int8)".into())
        );
        assert_eq!(
            agg1("avg", "Nullable(Nothing)", &[Value::Null]),
            (Value::Null, "Nullable(Nothing)".into())
        );
        // Not Nullable: the empty set's value of the aggregate.
        assert_eq!(agg1("sum", "Int32", &[]), (Value::Int64(0), "Int64".into()));
    }

    #[test]
    fn non_nullable_composite_aggregates_return_empty_value_for_all_null_groups() {
        let reg = FunctionRegistry::builtins();
        let mut ctx = crate::testing::Ctx::default();

        // Scalar accumulator path: argMin(Array(Int64), Nullable(Int64)) returns Array(Int64).
        let (value, ty) = aggregate(
            "argMin",
            &["Array(Int64)", "Nullable(Int64)"],
            &[vec![Value::Array(Box::new([Value::Int64(1)])), Value::Null]],
        )
        .unwrap();
        assert_eq!(ty, DataType::Array(Box::new(DataType::Int64).into()));
        assert_eq!(value, Value::Array(Box::new([])));

        // Dense group aggregate path: groupArraySorted(3)(Nullable(UInt64)) returns Array(UInt64).
        let sorted = reg.resolve_aggregate("groupArraySorted", 1).unwrap();
        let bound = sorted
            .bind_with_params(
                "groupArraySorted",
                &[coordinator_types::AggregateParam::UInt(3)],
                &[DataType::UInt64.make_nullable()],
                coordinator_types::Collation::Binary,
            )
            .unwrap();
        assert_eq!(
            bound.return_type,
            DataType::Array(Box::new(DataType::UInt64).into())
        );
        let mut acc = bound.kernel.new_accumulator();
        acc.step(&[Value::Null], &mut ctx).unwrap();
        assert_eq!(acc.finalize(&mut ctx).unwrap(), Value::Array(Box::new([])));

        let mut groups = bound.kernel.dense_group_aggregate().unwrap();
        groups.add_groups(1);
        assert_eq!(
            groups.finalize(0, &mut ctx).unwrap(),
            Value::Array(Box::new([]))
        );
    }

    /** Each name resolves to the right implementation (`sum` is not `total`, `min` not `max`). */
    #[test]
    fn resolved_aggregates_produce_correct_results() {
        let ints = [Value::Int64(3), Value::Int64(1), Value::Int64(2)];
        assert_eq!(agg1("count", "Int64", &ints).0, Value::UInt64(3));
        assert_eq!(agg1("sum", "Int64", &ints).0, Value::Int64(6));
        assert_eq!(agg1("avg", "Int64", &ints).0, Value::Float64(2.0));
        assert_eq!(agg1("min", "Int64", &ints).0, Value::Int64(1));
        assert_eq!(agg1("max", "Int64", &ints).0, Value::Int64(3));
        let texts = [Value::string("a"), Value::string("b")];
        assert_eq!(
            agg1("group_concat", "String", &texts).0,
            Value::string("ab")
        );
        let rows = [
            vec![Value::string("a"), Value::string(";")],
            vec![Value::string("b"), Value::string(";")],
        ];
        let (v, t) = aggregate("string_agg", &["String", "String"], &rows).unwrap();
        assert_eq!((v, t), (Value::string("a;b"), DataType::String));
    }
}
