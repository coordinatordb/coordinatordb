/*!
 * The aggregate combinators `-State` and `-Merge`, and the scalar `finalize_aggregation`,
 * which carry an aggregate's group state through a value of an `AggregateFunction`
 * type.
 *
 * * `fState(args)` folds its group as `f(args)` does, and its result is the group's state
 *   in `f`'s state format, of the type `AggregateFunction(f, T...)`: `f` spelled
 *   canonically ([`canonical_aggregate_name`]), `T...` the argument types without
 *   `LowCardinality`, plus an explicit version when the aggregate versions its state.
 *   `sumState(x)` over a `Nullable(UInt8)` `x` is of type
 *   `AggregateFunction(sum, Nullable(UInt8))`.
 * * `fMerge(s)` folds the states `s` of a type `AggregateFunction(f, T...)` into its
 *   group, and its result is `f`'s over the rows they were built from: `sumMerge(s)`
 *   over states of sums 1 and 2 is 3.
 * * `fMergeState(s)` merges the same way, and its result is the merged state, of the
 *   type of `s`.
 * * `finalize_aggregation(s)` is the scalar `f`'s result over the one state `s`.
 *
 * A name is a combinator call only when no aggregate has that name, and only these
 * forms are: another chain of combinators over an aggregate (`sumStateState`,
 * `sumMergeMerge`, `sumStateMerge`) is `FUNCTION_MISUSE`. The zero-length state is the
 * state over no rows (see [`super::state`]), so a `-Merge` reads the default value of a
 * state column as no rows.
 *
 * a `-State` call over a NULL argument (of type `Nullable(Nothing)`)
 * whose aggregate gives NULL for it is NULL itself: `sumState(NULL)` is a
 * `Nullable(Nothing)` NULL.
 */

use std::collections::HashMap;
use std::sync::Arc;

use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, BoundScalar,
    FnContext, ScalarFunction, ScalarKernel,
};
use coordinator_types::{
    AggregateSignature, ArgType, Collation, DataType, Error, ErrorCode, Result, Value,
    canonical_aggregate_name,
};

use super::state::merge_whole_state;
use crate::names::function_key;
use crate::registry::{Arity, resolve_overload, wrong_arg_count};

/** The aggregates of a registry by lower-case name, each with its overloads. */
pub(crate) type AggregateTable = HashMap<String, Vec<(Arity, Arc<dyn AggregateFunction>)>>;

/** A combinator a function name ends with. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Combinator {
    /** `-State`: the result is the group state. */
    State,
    /** `-Merge`: the arguments are states to merge. */
    Merge,
    /** `-MergeState`: states to merge, and the result is the merged state. */
    MergeState,
}

/** The suffixes of the combinators, the longer first so `MergeState` is not read as `State`. */
const SUFFIXES: [(&str, Combinator); 3] = [
    ("MergeState", Combinator::MergeState),
    ("State", Combinator::State),
    ("Merge", Combinator::Merge),
];

/**
 * The function name `name` without its combinator suffix, and that combinator, or `None`
 * when it ends with none. Suffixes match without regard to ASCII case, as function names
 * do: `SUMSTATE` is `sum` with `-State`.
 *
 * # Examples
 *
 * ```ignore
 * assert_eq!(split_combinator("sumMergeState"), Some(("sum", Combinator::MergeState)));
 * assert_eq!(split_combinator("count"), None);
 * ```
 */
pub(crate) fn split_combinator(name: &str) -> Option<(&str, Combinator)> {
    SUFFIXES.iter().find_map(|&(suffix, combinator)| {
        let base = name.len().checked_sub(suffix.len()).filter(|&n| n > 0)?;
        let tail = name.get(base..)?;
        (tail == suffix).then(|| (&name[..base], combinator))
    })
}

/**
 * The aggregate under every combinator suffix of `name`, stripped one after another:
 * `sum` for `sumStateState`. A name is an aggregate call when this names an aggregate,
 * whether or not its chain of combinators is one this engine has.
 *
 * # Returns
 *
 * A prefix of `name`; `name` itself when it ends with no combinator.
 *
 * # Examples
 *
 * ```
 * use coordinator_functions::aggregate_base;
 *
 * assert_eq!(aggregate_base("countMergeState"), "count");
 * assert_eq!(aggregate_base("SUMState"), "SUM");
 * assert_eq!(aggregate_base("max"), "max");
 * ```
 */
pub fn aggregate_base(name: &str) -> &str {
    let mut base = name;
    while let Some((inner, _)) = split_combinator(base) {
        base = inner;
    }
    base
}

/**
 * The aggregate the combinator call `name` with `argc` arguments makes over the
 * aggregates `table`, or `None` when `name` has no combinator suffix over an aggregate.
 *
 * # Errors
 *
 * * `FUNCTION_MISUSE` — `name` chains combinators this engine does not have
 *   (`sumStateState`).
 * * `WRONG_ARGUMENT_COUNT` — no overload of the aggregate takes `argc` arguments, or a
 *   `-Merge` call has other than one argument.
 */
pub(crate) fn resolve_combinator(
    table: &Arc<AggregateTable>,
    name: &str,
    argc: usize,
) -> Result<Option<Arc<dyn AggregateFunction>>> {
    let Some((base, combinator)) = split_combinator(name) else {
        return Ok(None);
    };
    let Some(overloads) = table.get(function_key(base).as_ref()) else {
        if aggregate_base(base) != base
            && table.contains_key(function_key(aggregate_base(base)).as_ref())
        {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                format!(
                    "the aggregate function {name}() chains combinators: only -State, -Merge, and -MergeState are supported"
                ),
            ));
        }
        return Ok(None);
    };
    let base: Box<str> = canonical_aggregate_name(base).into();
    Ok(Some(match combinator {
        Combinator::State => {
            let inner = resolve_overload(table, &base, argc).map_err(|_| wrong_arg_count(name))?;
            Arc::new(StateOf { base, inner })
        }
        Combinator::Merge | Combinator::MergeState => {
            if argc != 1 {
                return Err(wrong_arg_count(name));
            }
            let merge = MergeOf {
                base,
                overloads: overloads.clone(),
            };
            if combinator == Combinator::Merge {
                Arc::new(merge)
            } else {
                Arc::new(MergeStateOf(merge))
            }
        }
    }))
}

/** `fState`: the aggregate `inner`, whose result is its group state. */
#[derive(Debug)]
struct StateOf {
    /** The canonical name of the aggregate, as its state type writes it. */
    base: Box<str>,
    /** The aggregate, at the overload the call's argument count picked. */
    inner: Arc<dyn AggregateFunction>,
}

impl AggregateFunction for StateOf {
    fn bind_with_params(
        &self,
        _: &str,
        params: &[coordinator_types::AggregateParam],
        args: &[DataType],
        collation: Collation,
    ) -> Result<BoundAggregate> {
        let bound = self
            .inner
            .bind_with_params(&self.base, params, args, collation)?;
        if bound.return_type.is_only_null() && args.iter().any(DataType::is_only_null) {
            return Ok(bound);
        }
        let signature = AggregateSignature {
            version: self.inner.state_version(),
            function: self.base.clone(),
            params: params.into(),
            args: args
                .iter()
                .map(DataType::remove_low_cardinality_recursive)
                .collect(),
        };
        Ok(BoundAggregate {
            return_type: DataType::AggregateFunction(Arc::new(signature)),
            kernel: Arc::new(StateKernel(bound.kernel)),
        })
    }

    fn bind(&self, name: &str, args: &[DataType], collation: Collation) -> Result<BoundAggregate> {
        self.bind_with_params(name, &[], args, collation)
    }

    fn returns_state(&self) -> bool {
        true
    }

    /** The state is the aggregate's, so it merges as the aggregate's does. */
    fn merges_in_any_order(&self, args: &[DataType], collation: Collation) -> bool {
        self.inner.merges_in_any_order(args, collation)
    }

    fn merges_in_any_order_with_params(
        &self,
        params: &[coordinator_types::AggregateParam],
        args: &[DataType],
        collation: Collation,
    ) -> bool {
        self.inner
            .merges_in_any_order_with_params(params, args, collation)
    }

    fn merges_in_order(&self, args: &[DataType], collation: Collation) -> bool {
        self.inner.merges_in_order(args, collation)
    }

    fn merges_in_order_with_params(
        &self,
        params: &[coordinator_types::AggregateParam],
        args: &[DataType],
        collation: Collation,
    ) -> bool {
        self.inner
            .merges_in_order_with_params(params, args, collation)
    }
}

/** `fMerge`: the aggregate `f` over the rows of the states it merges. */
#[derive(Debug)]
struct MergeOf {
    /** The canonical name of the aggregate, which the states' type must name. */
    base: Box<str>,
    /** The overloads of the aggregate; the states' type picks one by its argument count. */
    overloads: Vec<(Arity, Arc<dyn AggregateFunction>)>,
}

impl MergeOf {
    /**
     * The aggregate over the argument types of the state type `state`, the one argument
     * of the call `name`.
     *
     * # Errors
     *
     * * `ILLEGAL_TYPE_OF_ARGUMENT` — `state` is no `AggregateFunction` of this aggregate.
     * * `WRONG_ARGUMENT_COUNT` — the aggregate takes no such number of arguments.
     * * The aggregate's errors over those argument types.
     */
    fn bind_inner(
        &self,
        name: &str,
        state: &DataType,
        collation: Collation,
    ) -> Result<BoundAggregate> {
        let DataType::AggregateFunction(sig) = state else {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                format!(
                    "Illegal type {state} of argument for aggregate function {name}: it must be AggregateFunction({}, ...)",
                    self.base
                ),
            ));
        };
        if *sig.function != *self.base {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                format!(
                    "Illegal type {state} of argument for aggregate function {name}: it is the state of another aggregate function"
                ),
            ));
        }
        let inner = self
            .overloads
            .iter()
            .find(|(arity, _)| arity.accepts(sig.args.len()))
            .ok_or_else(|| wrong_arg_count(&self.base))?;
        inner
            .1
            .bind_state_with_params(&self.base, &sig.params, &sig.args, collation, sig.version)
    }

    /**
     * Whether the aggregate over the argument types of the state type `state` merges in
     * any order (`false` when `state` is no state of it).
     */
    fn inner_merges_in_any_order(&self, state: &DataType, collation: Collation) -> bool {
        let DataType::AggregateFunction(sig) = state else {
            return false;
        };
        *sig.function == *self.base
            && self
                .overloads
                .iter()
                .find(|(arity, _)| arity.accepts(sig.args.len()))
                .is_some_and(|(_, inner)| {
                    inner.merges_in_any_order_with_params(&sig.params, &sig.args, collation)
                })
    }
}

impl AggregateFunction for MergeOf {
    fn bind(&self, name: &str, args: &[DataType], collation: Collation) -> Result<BoundAggregate> {
        self.bind_with_params(name, &[], args, collation)
    }

    fn bind_with_params(
        &self,
        name: &str,
        params: &[coordinator_types::AggregateParam],
        args: &[DataType],
        collation: Collation,
    ) -> Result<BoundAggregate> {
        let [_state] = args else {
            return Err(wrong_arg_count(name));
        };
        if let [DataType::AggregateFunction(signature)] = args
            && signature.params.as_ref() != params
        {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                format!("parameters of aggregate function {name} do not match its state"),
            ));
        }
        let bound = self.bind_inner(name, &args[0], collation)?;
        Ok(BoundAggregate {
            return_type: bound.return_type,
            kernel: Arc::new(MergeKernel(bound.kernel)),
        })
    }

    /** Merging states folds their rows, so it merges as the aggregate does. */
    fn merges_in_any_order(&self, args: &[DataType], collation: Collation) -> bool {
        matches!(args, [state] if self.inner_merges_in_any_order(state, collation))
    }
}

/** `fMergeState`: the states merged as `fMerge` merges them, and the merged state as the result. */
#[derive(Debug)]
struct MergeStateOf(MergeOf);

impl AggregateFunction for MergeStateOf {
    fn bind(&self, name: &str, args: &[DataType], collation: Collation) -> Result<BoundAggregate> {
        self.bind_with_params(name, &[], args, collation)
    }

    fn bind_with_params(
        &self,
        name: &str,
        params: &[coordinator_types::AggregateParam],
        args: &[DataType],
        collation: Collation,
    ) -> Result<BoundAggregate> {
        let [_state] = args else {
            return Err(wrong_arg_count(name));
        };
        if let [DataType::AggregateFunction(signature)] = args
            && signature.params.as_ref() != params
        {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                format!("parameters of aggregate function {name} do not match its state"),
            ));
        }
        let bound = self.0.bind_inner(name, &args[0], collation)?;
        Ok(BoundAggregate {
            return_type: args[0].clone(),
            kernel: Arc::new(StateKernel(Arc::new(MergeKernel(bound.kernel)))),
        })
    }

    fn returns_state(&self) -> bool {
        true
    }

    /** As `fMerge` (see [`MergeOf`]). */
    fn merges_in_any_order(&self, args: &[DataType], collation: Collation) -> bool {
        self.0.merges_in_any_order(args, collation)
    }
}

/** A kernel whose groups fold as `0`'s do and finalize to their state. */
#[derive(Debug)]
struct StateKernel(Arc<dyn AggregateKernel>);

impl AggregateKernel for StateKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(StateAcc(self.0.new_accumulator()))
    }

    fn dense_group_aggregate(&self) -> Option<Box<dyn coordinator_expr::GroupAggregate>> {
        self.0.dense_state_groups()
    }
}

/** A group whose result is its state. */
struct StateAcc(Box<dyn AggregateAccumulator>);

impl AggregateAccumulator for StateAcc {
    fn step(&mut self, args: &[Value], ctx: &mut dyn FnContext) -> Result<()> {
        self.0.step(args, ctx)
    }

    fn step_many(&mut self, n: usize, args: &[Value], ctx: &mut dyn FnContext) -> Result<()> {
        self.0.step_many(n, args, ctx)
    }

    fn step_block(
        &mut self,
        args: &[coordinator_columns::Column],
        ctx: &mut dyn FnContext,
    ) -> Result<()> {
        self.0.step_block(args, ctx)
    }

    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        (other as &mut dyn std::any::Any)
            .downcast_mut::<Self>()
            .is_some_and(|other| self.0.merge_local(&mut *other.0))
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        let mut state = Vec::new();
        self.0.write_state(&mut state)?;
        Ok(Value::AggState(state.into_boxed_slice()))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        self.0.write_state(out)
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        self.0.merge_state(input)
    }

    fn heap_bytes(&self) -> usize {
        size_of_val(&*self.0) + self.0.heap_bytes()
    }
}

/** A kernel whose groups merge the states they step over, into a group of `0`. */
#[derive(Debug)]
struct MergeKernel(Arc<dyn AggregateKernel>);

impl AggregateKernel for MergeKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(MergeAcc(self.0.new_accumulator()))
    }
}

/** A group that merges the states it steps over. */
struct MergeAcc(Box<dyn AggregateAccumulator>);

impl AggregateAccumulator for MergeAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        merge_whole_state(&mut *self.0, state_bytes(&args[0])?)
    }

    fn finalize(&mut self, ctx: &mut dyn FnContext) -> Result<Value> {
        self.0.finalize(ctx)
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        self.0.write_state(out)
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        self.0.merge_state(input)
    }

    fn heap_bytes(&self) -> usize {
        size_of_val(&*self.0) + self.0.heap_bytes()
    }
}

/**
 * The bytes of the state `v`, a value of an `AggregateFunction` type.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` for another value, which the binding of a call over a state type
 * never passes.
 */
fn state_bytes(v: &Value) -> Result<&[u8]> {
    match v {
        Value::AggState(bytes) => Ok(bytes),
        other => Err(Error::internal(format!(
            "an aggregate state was expected, not {other:?}"
        ))),
    }
}

/**
 * `finalize_aggregation(s)`: the result of the aggregate of the state type of `s` over
 * the one state `s`. It reads the aggregates of the registry that resolved it, so the
 * registry makes one per resolution (see `FunctionRegistry::resolve_scalar`).
 *
 * # Examples
 *
 * `finalize_aggregation(sumState(1))` is the `UInt64` 1, and over a column of type
 * `AggregateFunction(avg, Nullable(Int8))` its type is `Nullable(Float64)`.
 */
#[derive(Debug)]
pub(crate) struct FinalizeAggregation {
    /** The aggregates the state types name. */
    pub(crate) aggregates: Arc<AggregateTable>,
}

impl ScalarFunction for FinalizeAggregation {
    /**
     * # Errors
     *
     * * `ILLEGAL_TYPE_OF_ARGUMENT` — the argument is not of an `AggregateFunction` type.
     * * `UNKNOWN_FUNCTION` or `WRONG_ARGUMENT_COUNT` — the state type names no aggregate
     *   of this registry that takes its argument types' number.
     * * The aggregate's errors over the state type's argument types.
     */
    fn bind(&self, name: &str, args: &[ArgType<'_>], _: Collation) -> Result<BoundScalar> {
        let [state] = args else {
            return Err(wrong_arg_count(name));
        };
        let DataType::AggregateFunction(sig) = state.ty else {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                format!(
                    "Argument for function {name} must have type AggregateFunction - state of aggregate function. Got {} instead",
                    state.ty
                ),
            ));
        };
        let aggregate = resolve_overload(&self.aggregates, &sig.function, sig.args.len())?;
        let bound = aggregate.bind_state_with_params(
            &sig.function,
            &sig.params,
            &sig.args,
            Collation::Binary,
            sig.version,
        )?;
        Ok(BoundScalar {
            return_type: bound.return_type,
            kernel: Arc::new(Finalize(bound.kernel)),
        })
    }
}

/** `finalize_aggregation` bound to a state type: a fresh group of its aggregate per call. */
#[derive(Debug)]
struct Finalize(Arc<dyn AggregateKernel>);

impl ScalarKernel for Finalize {
    fn call(&self, args: &[Value], ctx: &mut dyn FnContext) -> Result<Value> {
        let mut group = self.0.new_accumulator();
        merge_whole_state(&mut *group, state_bytes(&args[0])?)?;
        group.finalize(ctx)
    }
}

#[cfg(test)]
mod tests {
    use coordinator_types::{ArgType, Collation, DataType, ErrorCode, Value};

    use super::*;
    use crate::FunctionRegistry;
    use crate::testing::{Ctx, aggregate, ty};

    /** The `-State` of `name` over the rows `rows` of arguments of the types `types`: its bytes and type. */
    fn state(name: &str, types: &[&str], rows: &[Vec<Value>]) -> (Vec<u8>, String) {
        match aggregate(&format!("{name}State"), types, rows)
            .unwrap_or_else(|e| panic!("{name}State: {}", e.message()))
        {
            (Value::AggState(bytes), t) => (bytes.into_vec(), t.to_string()),
            other => panic!("{name}State: {other:?}"),
        }
    }

    /** The hexadecimal digits of `bytes` them. */
    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02X}")).collect()
    }

    /** One-argument rows of the values `values`. */
    fn rows(values: &[Value]) -> Vec<Vec<Value>> {
        values.iter().map(|v| vec![v.clone()]).collect()
    }

    /** The result of `name` over the states `states` of the type named `state_type`. */
    fn merge(
        name: &str,
        state_type: &str,
        states: &[&[u8]],
    ) -> coordinator_types::Result<(Value, DataType)> {
        let states: Vec<Vec<Value>> = states
            .iter()
            .map(|s| vec![Value::AggState((*s).into())])
            .collect();
        aggregate(name, &[state_type], &states)
    }

    /** The bytes and types the reference engine (26.8) gives (`hex_encode(fState(...))`, `toTypeName`). */
    #[test]
    fn states_are_reference_states() {
        let u = Value::UInt64;
        assert_eq!(
            state("count", &[], &[vec![], vec![], vec![]]),
            (vec![3], "AggregateFunction(count)".into())
        );
        let (bytes, t) = state("count", &["Nullable(UInt8)"], &rows(&[u(1), Value::Null]));
        assert_eq!(
            (hex(&bytes), t.as_str()),
            ("01".into(), "AggregateFunction(count, Nullable(UInt8))")
        );
        let (bytes, t) = state("sum", &["UInt8"], &rows(&[u(5)]));
        assert_eq!(
            (hex(&bytes), t.as_str()),
            ("0500000000000000".into(), "AggregateFunction(sum, UInt8)")
        );
        assert_eq!(
            hex(&state("sum", &["Int128"], &rows(&[Value::from_i128(5)])).0),
            "05000000000000000000000000000000"
        );
        assert_eq!(
            hex(&state("sum", &["Float64"], &rows(&[Value::Float64(1.5)])).0),
            "000000000000F83F"
        );
        let (bytes, t) = state("sum", &["Decimal(9, 2)"], &rows(&[Value::Int64(150)]));
        assert_eq!(
            (hex(&bytes), t.as_str()),
            (
                "96000000000000000000000000000000".into(),
                "AggregateFunction(sum, Decimal(9, 2))"
            )
        );
        let (bytes, t) = state("sum", &["Nullable(UInt8)"], &rows(&[u(5)]));
        assert_eq!(
            (hex(&bytes), t.as_str()),
            (
                "010500000000000000".into(),
                "AggregateFunction(sum, Nullable(UInt8))"
            )
        );
        assert_eq!(
            hex(&state("sum", &["Nullable(UInt8)"], &rows(&[Value::Null])).0),
            "00"
        );
        assert_eq!(
            hex(&state("avg", &["Int8"], &rows(&[Value::Int64(3)])).0),
            "030000000000000001"
        );
        assert_eq!(
            hex(&state("avg", &["Int128"], &rows(&[Value::from_i128(3)])).0),
            "0300000000000000000000000000000001"
        );
        assert_eq!(
            hex(&state("avg", &["Float32"], &rows(&[Value::Float64(1.5)])).0),
            "000000000000F83F01"
        );
        assert_eq!(
            hex(&state("avg", &["Decimal(9, 2)"], &rows(&[Value::Int64(150)])).0),
            "9600000000000000000000000000000001"
        );
        assert_eq!(
            hex(&state("avg", &["Date"], &rows(&[u(2)])).0),
            "020000000000000001"
        );
        assert_eq!(
            hex(&state("avg", &["Nullable(Int8)"], &rows(&[Value::Int64(3)])).0),
            "01030000000000000001"
        );
        assert_eq!(hex(&state("min", &["UInt8"], &rows(&[u(5)])).0), "0105");
        assert_eq!(hex(&state("min", &["UInt8"], &[]).0), "00");
        assert_eq!(
            hex(&state("max", &["String"], &rows(&[Value::string("abc")])).0),
            "0400000061626300"
        );
        assert_eq!(hex(&state("max", &["String"], &[]).0), "FFFFFFFF");
        assert_eq!(
            hex(&state("max", &["Nullable(String)"], &rows(&[Value::string("abc")])).0),
            "010400000061626300"
        );
        assert_eq!(
            hex(&state("max", &["FixedString(3)"], &rows(&[Value::string("ab\0")])).0),
            "01616200"
        );
        assert_eq!(
            hex(&state("max", &["Int64"], &rows(&[Value::Int64(-2)])).0),
            "01FEFFFFFFFFFFFFFF"
        );
        assert_eq!(
            hex(&state("max", &["Decimal(9, 2)"], &rows(&[Value::Int64(150)])).0),
            "0196000000"
        );
        assert_eq!(hex(&state("max", &["Date"], &rows(&[u(2)])).0), "010200");
        assert_eq!(
            hex(&state(
                "max",
                &["Enum8('a' = 1, 'b' = 2)"],
                &rows(&[Value::Int64(2)])
            )
            .0),
            "0102"
        );
        assert_eq!(
            hex(&state("max", &["IPv4"], &rows(&[u(0x0102_0304)])).0),
            "0104030201"
        );
        assert_eq!(
            hex(&state("max", &["UUID"], &rows(&[Value::from_u128(1)])).0),
            "0100000000000000000100000000000000"
        );
        let array = Value::Array(Box::new([Value::string("a"), Value::Null]));
        assert_eq!(
            hex(&state("max", &["Array(Nullable(String))"], &rows(&[array])).0),
            "010200016101"
        );
        let (bytes, t) = state(
            "max",
            &["LowCardinality(String)"],
            &rows(&[Value::string("a")]),
        );
        assert_eq!(
            (hex(&bytes), t.as_str()),
            ("020000006100".into(), "AggregateFunction(max, String)")
        );
        let (_, t) = state("max", &["Array(LowCardinality(String))"], &[]);
        assert_eq!(t, "AggregateFunction(max, Array(String))");
        let (bytes, t) = state("groupConcat", &["UInt8"], &rows(&[u(1), u(22)]));
        assert_eq!(
            (hex(&bytes), t.as_str()),
            ("03313232".into(), "AggregateFunction(groupConcat, UInt8)")
        );
        assert_eq!(hex(&state("groupConcat", &["String"], &[]).0), "00");
    }

    /** Every spelling of an aggregate writes its canonical name in the state type. */
    #[test]
    fn state_types_spell_the_aggregate_canonically() {
        for name in ["SUM", "Sum"] {
            assert_eq!(
                state(name, &["UInt8"], &[]).1,
                "AggregateFunction(sum, UInt8)"
            );
        }
        for name in ["group_concat", "string_agg", "GROUP_CONCAT"] {
            assert_eq!(
                state(name, &["String"], &[]).1,
                "AggregateFunction(groupConcat, String)"
            );
        }
    }

    /**
     * Merging the states of a split of the rows gives what folding all the rows gives,
     * for every aggregate; and the zero-length state is no rows.
     */
    #[test]
    fn merging_states_is_folding_their_rows() {
        type MergeCase<'a> = (&'a str, &'a [&'a str], Vec<Vec<Value>>);
        let cases: [MergeCase<'_>; 9] = [
            ("count", &[], vec![vec![]; 5]),
            (
                "count",
                &["Nullable(Int64)"],
                rows(&[
                    Value::Int64(1),
                    Value::Null,
                    Value::Int64(2),
                    Value::Null,
                    Value::Int64(3),
                ]),
            ),
            (
                "sum",
                &["Int64"],
                rows(&[
                    Value::Int64(i64::MAX),
                    Value::Int64(1),
                    Value::Int64(5),
                    Value::Int64(-2),
                ]),
            ),
            (
                "sum",
                &["Nullable(Decimal(9, 2))"],
                rows(&[
                    Value::Null,
                    Value::Int64(150),
                    Value::Int64(-25),
                    Value::Null,
                ]),
            ),
            (
                "avg",
                &["UInt256"],
                rows(&[
                    Value::UInt256(Box::new(coordinator_types::U256::from_u64(7))),
                    Value::UInt256(Box::new(coordinator_types::U256::from_u64(8))),
                ]),
            ),
            (
                "avg",
                &["DateTime64(3)"],
                rows(&[Value::Int64(1), Value::Int64(4), Value::Int64(6)]),
            ),
            (
                "min",
                &["String"],
                rows(&[Value::string("b"), Value::string(""), Value::string("a")]),
            ),
            (
                "max",
                &["Array(Nullable(Int8))"],
                rows(&[
                    Value::Array(Box::new([Value::Null])),
                    Value::Array(Box::new([Value::Int64(1)])),
                    Value::Array(Box::new([])),
                ]),
            ),
            (
                "group_concat",
                &["String", "String"],
                vec![
                    vec![Value::string("a"), Value::string("1")],
                    vec![Value::string(""), Value::string("2")],
                    vec![Value::string("c"), Value::string("3")],
                    vec![Value::string("d"), Value::string("4")],
                ],
            ),
        ];
        for (name, types, all) in cases {
            let expected = aggregate(name, types, &all).unwrap();
            for split in 0..=all.len() {
                let (head, tail) = all.split_at(split);
                let (a, state_type) = state(name, types, head);
                let (b, _) = state(name, types, tail);
                let merged = merge(&format!("{name}Merge"), &state_type, &[&a, &[], &b]).unwrap();
                assert_eq!(
                    format!("{merged:?}"),
                    format!("{expected:?}"),
                    "{name}{types:?} split at {split}"
                );
            }
        }
        let rows = [
            vec![Value::string("x"), Value::string(",")],
            vec![Value::string("y"), Value::string(";")],
        ];
        let (a, t) = state("group_concat", &["String", "String"], &rows[..1]);
        let (b, _) = state("group_concat", &["String", "String"], &rows[1..]);
        assert_eq!(
            merge("group_concatMerge", &t, &[&b, &a]).unwrap().0,
            Value::string("y,x")
        );
    }

    /** `-MergeState` gives the merged state, of the type of its argument. */
    #[test]
    fn merge_state_gives_the_merged_state() {
        let (one, t) = state("sum", &["UInt8"], &rows(&[Value::UInt64(1)]));
        let (two, _) = state("sum", &["UInt8"], &rows(&[Value::UInt64(2)]));
        let (merged, merged_type) = merge("sumMergeState", &t, &[&one, &two]).unwrap();
        assert_eq!(
            (merged, merged_type.to_string()),
            (Value::AggState(Box::new([3, 0, 0, 0, 0, 0, 0, 0])), t)
        );
    }

    #[test]
    fn a_state_over_null_is_null() {
        assert_eq!(
            aggregate("sumState", &["Nullable(Nothing)"], &rows(&[Value::Null])).unwrap(),
            (Value::Null, ty("Nullable(Nothing)"))
        );
        assert_eq!(
            state("count", &["Nullable(Nothing)"], &rows(&[Value::Null])),
            (
                vec![0],
                "AggregateFunction(count, Nullable(Nothing))".into()
            )
        );
    }

    #[test]
    fn merge_refuses_what_is_not_its_state() {
        let code = |name: &str, t: &str| merge(name, t, &[]).unwrap_err().error_code();
        assert_eq!(code("sumMerge", "UInt8"), ErrorCode::IllegalTypeOfArgument);
        assert_eq!(
            code("sumMerge", "AggregateFunction(max, UInt8)"),
            ErrorCode::IllegalTypeOfArgument
        );
        assert_eq!(
            code("sumMerge", "AggregateFunction(sum(1), UInt8)"),
            ErrorCode::IllegalTypeOfArgument
        );
        assert_eq!(
            code("sumMerge", "AggregateFunction(sum, String)"),
            ErrorCode::IllegalTypeOfArgument
        );
        assert_eq!(
            code("sumMerge", "AggregateFunction(sum)"),
            ErrorCode::WrongArgumentCount
        );
        // A spelling the type canonicalizes is the same aggregate.
        assert!(merge("SUMMerge", "AggregateFunction(SUM, UInt8)", &[]).is_ok());
        assert!(
            merge(
                "string_aggMerge",
                "AggregateFunction(group_concat, String)",
                &[]
            )
            .is_ok()
        );
    }

    #[test]
    fn a_malformed_state_is_a_format_error() {
        let code = |name: &str, t: &str, s: &[u8]| merge(name, t, &[s]).unwrap_err().error_code();
        assert_eq!(
            code("sumMerge", "AggregateFunction(sum, UInt64)", &[5]),
            ErrorCode::FormatError
        );
        assert_eq!(
            code(
                "sumMerge",
                "AggregateFunction(sum, UInt64)",
                &[5, 0, 0, 0, 0, 0, 0, 0, 0]
            ),
            ErrorCode::FormatError
        );
        assert_eq!(
            code("sumMerge", "AggregateFunction(sum, Nullable(UInt64))", &[2]),
            ErrorCode::FormatError
        );
        assert_eq!(
            code(
                "maxMerge",
                "AggregateFunction(max, String)",
                &[2, 0, 0, 0, b'a', b'b']
            ),
            ErrorCode::FormatError
        );
        assert_eq!(
            code(
                "maxMerge",
                "AggregateFunction(max, String)",
                &[9, 0, 0, 0, b'a']
            ),
            ErrorCode::FormatError
        );
        assert_eq!(
            code("maxMerge", "AggregateFunction(max, Bool)", &[1, 7]),
            ErrorCode::FormatError
        );
        assert_eq!(
            code("countMerge", "AggregateFunction(count)", &[0x80]),
            ErrorCode::FormatError
        );
        assert_eq!(
            code(
                "group_concatMerge",
                "AggregateFunction(groupConcat, String, String)",
                &[1, b'a', 0]
            ),
            ErrorCode::FormatError
        );
    }

    #[test]
    fn combinator_names_resolve_or_are_refused() {
        let reg = FunctionRegistry::builtins();
        for name in [
            "sumState",
            "SUMState",
            "sumMerge",
            "sumMergeState",
            "countState",
            "group_concatState",
            "groupConcatMerge",
        ] {
            assert!(reg.is_aggregate(name), "{name}");
        }
        for name in [
            "sumStateState",
            "sumMergeMerge",
            "sumStateMerge",
            "fooState",
            "State",
            "upperState",
        ] {
            assert!(reg.resolve_aggregate(name, 1).is_err(), "{name}");
        }
        assert_eq!(
            reg.resolve_aggregate("sumStateState", 1)
                .unwrap_err()
                .error_code(),
            ErrorCode::FunctionMisuse
        );
        assert_eq!(
            reg.resolve_aggregate("sumStateMerge", 1)
                .unwrap_err()
                .error_code(),
            ErrorCode::FunctionMisuse
        );
        assert_eq!(
            reg.resolve_aggregate("fooState", 1)
                .unwrap_err()
                .error_code(),
            ErrorCode::UnknownFunction
        );
        assert_eq!(
            reg.resolve_aggregate("sumState", 2)
                .unwrap_err()
                .error_code(),
            ErrorCode::WrongArgumentCount
        );
        assert_eq!(
            reg.resolve_aggregate("sumMerge", 2)
                .unwrap_err()
                .error_code(),
            ErrorCode::WrongArgumentCount
        );
        assert!(
            reg.resolve_aggregate("sumState", 1)
                .unwrap()
                .returns_state()
        );
        assert!(
            reg.resolve_aggregate("sumMergeState", 1)
                .unwrap()
                .returns_state()
        );
        assert!(
            !reg.resolve_aggregate("sumMerge", 1)
                .unwrap()
                .returns_state()
        );
        assert!(
            !reg.resolve_aggregate("countState", 0)
                .unwrap()
                .is_row_count()
        );
    }

    /** `finalize_aggregation` over one state, typed by the state's aggregate. */
    #[test]
    fn finalize_aggregation_finishes_one_state() {
        let reg = FunctionRegistry::builtins();
        let finalize = |t: &str, s: &[u8]| {
            let t = ty(t);
            let f = reg.resolve_scalar("finalize_aggregation", 1)?;
            let bound = f.bind(
                "finalize_aggregation",
                &[ArgType::column(&t)],
                Collation::Binary,
            )?;
            let v = bound
                .kernel
                .call(&[Value::AggState(s.into())], &mut Ctx::default())?;
            Ok::<_, coordinator_types::Error>((v, bound.return_type.to_string()))
        };
        assert_eq!(
            finalize("AggregateFunction(sum, UInt8)", &[5, 0, 0, 0, 0, 0, 0, 0]).unwrap(),
            (Value::UInt64(5), "UInt64".into())
        );
        assert_eq!(
            finalize("AggregateFunction(avg, Nullable(Int8))", &[]).unwrap(),
            (Value::Null, "Nullable(Float64)".into())
        );
        assert_eq!(
            finalize("AggregateFunction(max, String)", &[2, 0, 0, 0, b'x', 0])
                .unwrap()
                .0,
            Value::string("x")
        );
        assert_eq!(
            finalize("AggregateFunction(sum, UInt64)", &[5])
                .unwrap_err()
                .error_code(),
            ErrorCode::FormatError
        );
        assert_eq!(
            finalize("UInt8", &[]).unwrap_err().error_code(),
            ErrorCode::IllegalTypeOfArgument
        );
        assert_eq!(
            finalize("AggregateFunction(foo, UInt8)", &[])
                .unwrap_err()
                .error_code(),
            ErrorCode::UnknownFunction
        );
        assert_eq!(
            reg.resolve_scalar("finalize_aggregation", 2)
                .unwrap_err()
                .error_code(),
            ErrorCode::WrongArgumentCount
        );
        assert!(reg.is_known("finalize_aggregation"));
    }

    #[test]
    fn split_reads_the_longest_suffix() {
        assert_eq!(
            split_combinator("sumMergeState"),
            Some(("sum", Combinator::MergeState))
        );
        assert_eq!(split_combinator("sumstate"), None);
        assert_eq!(
            split_combinator("sumMerge"),
            Some(("sum", Combinator::Merge))
        );
        assert_eq!(split_combinator("State"), None);
        assert_eq!(split_combinator("count"), None);
        assert_eq!(aggregate_base("sumStateMergeState"), "sum");
    }
}
