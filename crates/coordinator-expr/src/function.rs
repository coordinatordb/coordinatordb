/*!
 * The function-calling contract: the traits a built-in function implements, plus
 * the aggregate-call vocabulary the planner/executor build on.
 *
 * A function is bound once per call site, at planning time, for the call's argument
 * types: binding gives the result type and a kernel specialized to those types, which
 * the IR stores, so a row runs a vtable call over values and never a name lookup or a
 * type check. The library that implements these traits is `coordinator-functions`;
 * this crate only defines the contract and exercises it with tiny stub functions in
 * the evaluator tests.
 */

use std::sync::Arc;

use coordinator_columns::{Column, ColumnBuffer, RowSelection};
use coordinator_types::{
    AggregateParam, ArgType, Collation, DataType, Error, ErrorCode, Result, SortOrder, Value,
};

use crate::context::{EvalContext, FnContext};
use crate::ir::{BoundLambda, EvalExpr};

/** One argument of a higher-order call: an ordinary value or a deferred lambda. */
#[derive(Debug, Clone, Copy)]
pub enum HigherOrderArg<'a> {
    Value(ArgType<'a>),
    Lambda { index: usize, parameters: usize },
}

/** The planner's callback that compiles one lambda after its parameter types are known. */
pub trait LambdaBinder {
    fn bind_lambda(&mut self, index: usize, parameter_types: &[DataType]) -> Result<BoundLambda>;
}

/** A higher-order call bound to its value and lambda argument types. */
#[derive(Debug, Clone)]
pub struct BoundHigherOrder {
    pub return_type: DataType,
    pub kernel: Arc<dyn HigherOrderKernel>,
}

/** A scalar kernel that evaluates bound lambda bodies over elements of its input values. */
pub trait HigherOrderKernel: std::fmt::Debug + Send + Sync {
    /** Argument types and collation governing element-wise comparisons; None denotes a lambda argument. */
    fn signature(&self) -> Option<(&str, &[Option<DataType>], Collation)> {
        None
    }

    fn call(
        &self,
        args: &[Value],
        lambdas: &[BoundLambda],
        regs: &[Value],
        ctx: &mut dyn EvalContext,
    ) -> Result<Value>;
}

/**
 * A scalar (row-at-a-time) SQL function: binds a call to its argument types.
 *
 * `Send + Sync` so a resolved handle can be shared across threads (query workers);
 * `Debug` so the IR can derive `Debug`.
 *
 * # Examples
 *
 * A function that doubles an `Int64`, NULL-propagating, called through the IR:
 *
 * ```
 * use std::sync::Arc;
 *
 * use coordinator_expr::{BoundScalar, EvalExpr, FnContext, ScalarFunction, ScalarKernel};
 * use coordinator_types::{ArgType, Collation, DataType, FunctionDefaults, Result, Value};
 *
 * #[derive(Debug)]
 * struct Double;
 *
 * #[derive(Debug)]
 * struct DoubleKernel;
 *
 * impl ScalarKernel for DoubleKernel {
 *     fn call(&self, args: &[Value], _ctx: &mut dyn FnContext) -> Result<Value> {
 *         Ok(match &args[0] {
 *             Value::Int64(i) => Value::Int64(i.wrapping_mul(2)),
 *             _ => Value::Null,
 *         })
 *     }
 * }
 *
 * impl ScalarFunction for Double {
 *     fn bind(&self, name: &str, args: &[ArgType<'_>], _collation: Collation) -> Result<BoundScalar> {
 *         let return_type = FunctionDefaults::fixed(DataType::Int64).resolve(name, args, &|_| Ok(DataType::Int64))?;
 *         Ok(BoundScalar { return_type, kernel: Arc::new(DoubleKernel) })
 *     }
 * }
 *
 * let t = DataType::from_name("Nullable(Int64)").unwrap();
 * let bound = Double.bind("double", &[ArgType::column(&t)], Collation::Binary).unwrap();
 * assert_eq!(bound.return_type.to_string(), "Nullable(Int64)");
 * // The binder stores the function and its bound kernel in the expression tree.
 * let call = EvalExpr::Func { func: Arc::new(Double), kernel: bound.kernel, args: vec![EvalExpr::Column(0)] };
 * assert!(matches!(call, EvalExpr::Func { .. }));
 * assert!(Double.deterministic()); // the default: a pure function of its arguments
 * ```
 */
pub trait ScalarFunction: std::fmt::Debug + Send + Sync {
    /**
     * Bind the call `name(args)`: its result type and the kernel every row of the call
     * runs, decided from the argument types and constness. `name` is the name the call
     * spells, for messages. The registry has already checked the argument count, so a
     * fixed-arity function may index `args` directly. `collation` is the collation the
     * binder resolved for the call (the first argument's, left to right, that defines
     * one, else `BINARY`); only a function that compares strings reads it.
     *
     * A function states its rule over plain types and lets
     * [`FunctionDefaults`](coordinator_types::FunctionDefaults) and
     * [`Dispatch`](coordinator_types::Dispatch) apply what `Nullable`,
     * `LowCardinality`, `Dynamic`, and `Variant` arguments do, unless it handles a
     * wrapper itself (`coalesce` sees `Nullable`, `quote` takes NULL).
     *
     * # Errors
     *
     * `ILLEGAL_TYPE_OF_ARGUMENT` for an argument type the function does not take, under
     * the message of the function's own rule; any other code the rule names for its
     * cause (`NO_COMMON_TYPE` when comparison arguments share no type).
     */
    fn bind(&self, name: &str, args: &[ArgType<'_>], collation: Collation) -> Result<BoundScalar>;

    /** Bind a call containing lambdas; ordinary scalar functions reject them here. */
    fn bind_higher_order(
        &self,
        name: &str,
        _args: &[HigherOrderArg<'_>],
        _collation: Collation,
        _binder: &mut dyn LambdaBinder,
    ) -> Result<BoundHigherOrder> {
        Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!("function {name} does not accept a lambda argument"),
        ))
    }

    /**
     * Whether this function is DETERMINISTIC: two calls with identical arguments within
     * one statement always yield the same result. `true` by default (the vast majority of
     * built-ins are pure functions of their arguments); override to `false` for a function
     * whose result can vary across calls with the same arguments, such as
     * current_database(), which depends on the session selecting the query.
     *
     * Used to decide whether a correlated subquery containing the function is safe to
     * memoize (see `SubPlan::deterministic` in `coordinator-plan`): a non-deterministic
     * function makes the subquery non-deterministic, so the evaluator re-runs it rather
     * than reusing a cached result. Reporting `false` only forgoes an optimization;
     * reporting a non-deterministic function as `true` would be a wrong answer.
     *
     * SAFETY-CRITICAL CONVENTION (hand-maintained): the default is `true`, so a NEW
     * non-pure built-in that forgets to override this, or a new impurity source that is
     * neither a `ScalarFunction` nor an `EvalExpr::Now`, silently reports deterministic and
     * becomes a wrong answer once such a subquery is memoized. Every current built-in that
     * is NOT pure overrides it, and a standing enumeration test in `coordinator-functions`
     * `scalar/misc.rs` guards the known non-pure set.
     */
    fn deterministic(&self) -> bool {
        true
    }

    /** The element type when this call expands one input row into multiple output rows. */
    fn set_returning_element(&self, _result: &DataType) -> Option<DataType> {
        None
    }

    /**
     * Whether the planner may fold a call of constant arguments to one literal.
     * Functions such as `identity`, `materialize`, `ignore`, and `throw_if` disable
     * folding to preserve their evaluation-time contract without being misreported
     * as nondeterministic.
     */
    fn allow_constant_folding(&self) -> bool {
        true
    }

    /**
     * A value determined entirely by the arguments' static types and constness,
     * even when their values are not known. Returns `None` for ordinary functions.
     */
    fn constant_value(&self, args: &[ArgType<'_>]) -> Option<Value> {
        let _ = args;
        None
    }
}

/** A scalar call bound to its argument types: the result type and the kernel. */
#[derive(Debug, Clone)]
pub struct BoundScalar {
    /** The type of the call's result. */
    pub return_type: DataType,
    /** The computation every row of the call runs. */
    pub kernel: Arc<dyn ScalarKernel>,
}

/** Direct byte length of a bound slice, using the slice's own offset and error rules. */
pub trait SliceLength {
    fn row_length(&self, args: &[Value]) -> Result<Value>;
    fn block_lengths(&self, args: &[Column]) -> Result<Column>;
}

/**
 * The per-row computation of a bound scalar call: one value of each argument type
 * in, one value of the result type out.
 */
pub trait ScalarKernel: std::fmt::Debug + Send + Sync {
    /** The bound SQL function, argument types and collation, when available for expression matching. */
    fn signature(&self) -> Option<(&str, &[DataType], Collation)> {
        None
    }

    /** Whether this bound kernel reads the byte length of one plain string. */
    fn is_string_length(&self) -> bool {
        self.signature().is_some_and(|(name, types, _)| {
            types == [DataType::String] && name.eq_ignore_ascii_case("length")
        })
    }

    fn slice_length(&self) -> Option<&dyn SliceLength> {
        None
    }

    /** Sum a numeric byte-string operation, or the lengths of its string results,
     * when all arguments after the source are bound constants. */
    fn byte_sum(&self, _source: &Column, _lengths: bool) -> Result<Option<u64>> {
        Ok(None)
    }

    /** The exact result type chosen when the call was bound. */
    fn result_type(&self) -> Option<&DataType> {
        None
    }

    /**
     * Compute the result for one row from the already-evaluated `args` (in call
     * order, NULLs included). The evaluator does not pre-check NULL arguments: the
     * kernel decides what they give.
     *
     * # Errors
     *
     * Whatever the function rejects at run time, under the code of the cause (for
     * example `INCORRECT_DATA` for `"malformed JSON"`); the evaluator propagates it
     * unchanged and the statement fails.
     */
    fn call(&self, args: &[Value], ctx: &mut dyn FnContext) -> Result<Value>;

    /** Compute a bound call over equally sized argument columns. */
    fn call_block(
        &self,
        args: &[Column],
        rows: usize,
        ty: &DataType,
        ctx: &mut dyn FnContext,
    ) -> Result<Column> {
        if args.is_empty() {
            return Ok(Column::constant(ty.clone(), self.call(&[], ctx)?, rows));
        }
        let mut output = ColumnBuffer::new(ty);
        output.reserve(rows);
        let mut values = vec![Value::Null; args.len()];
        for row in 0..rows {
            for (value, column) in values.iter_mut().zip(args) {
                *value = column.value(row)?;
            }
            output.push(self.call(&values, ctx)?)?;
        }
        Ok(Column::new(Arc::new(output)))
    }
}

/**
 * An aggregate SQL function: binds a call to its argument types.
 *
 * `DISTINCT`, `FILTER`, and `ORDER BY` are applied by the aggregation operator (see
 * [`AggregateCall`]) before the values reach [`AggregateAccumulator::step`], so an
 * accumulator only sees the values it must fold.
 */
pub trait AggregateFunction: std::fmt::Debug + Send + Sync {
    /**
     * Bind the aggregate `name(args)`: its result type and the factory of its per-group
     * accumulators, decided from the argument types. `name` is the name the call
     * spells, for messages. The registry has already checked the argument count.
     * `collation` is the first argument's collation, which only an order-sensitive
     * aggregate (`min`, `max`) reads.
     *
     * The result follows the engine's empty-group rule: an aggregate over non-`Nullable`
     * arguments returns a non-`Nullable` type (its value over no rows is the type's
     * default), and one over `Nullable` arguments returns `Nullable` (NULL when every
     * value is NULL), except `count`, which is always `UInt64`.
     *
     * # Errors
     *
     * `ILLEGAL_TYPE_OF_ARGUMENT` for an argument type the aggregate does not take.
     */
    fn bind(&self, name: &str, args: &[DataType], collation: Collation) -> Result<BoundAggregate>;

    /**
     * Bind a call with literal aggregate parameters. Nonparametric aggregates reject
     * parameters here, so SQL parsing and execution remain name-independent.
     *
     * # Errors
     *
     * `INVALID_ARGUMENT` when a nonparametric aggregate receives parameters; otherwise
     * the errors of [`bind`](Self::bind) or the aggregate's own parameter validation.
     */
    fn bind_with_params(
        &self,
        name: &str,
        params: &[AggregateParam],
        args: &[DataType],
        collation: Collation,
    ) -> Result<BoundAggregate> {
        if params.is_empty() {
            return self.bind(name, args, collation);
        }
        Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::InvalidArgument,
            format!("aggregate function {name} does not take parameters"),
        ))
    }

    /** The explicit version carried by a freshly produced aggregate state, if versioned. */
    fn state_version(&self) -> Option<u32> {
        None
    }

    /**
     * Bind deserialization of a state whose `AggregateFunction` type declares `version`.
     * Unversioned types pass `None`; aggregates keep their legacy layout for that case.
     */
    fn bind_state_with_params(
        &self,
        name: &str,
        params: &[AggregateParam],
        args: &[DataType],
        collation: Collation,
        version: Option<u32>,
    ) -> Result<BoundAggregate> {
        let _ = version;
        self.bind_with_params(name, params, args, collation)
    }

    /**
     * Whether this aggregate's result is a pure function of how many rows are stepped,
     * independent of the argument values AND of any per-step context — i.e. `count`.
     *
     * The aggregate operator's `count(*)` row-count fast path (in `coordinator-exec`,
     * `AggregateCursor::build_row_count_only`) uses this to replay a bare row COUNT
     * instead of folding every input row. It defaults to `false`, so the gate is
     * FAIL-CLOSED: a newly-added aggregate — even a zero-argument one — is never
     * mis-classified into that fast path until it explicitly opts in here. Return `true`
     * only if `finalize` after `n` steps depends on `n` alone (the caller still requires
     * the *bare* `count(*)` form — no argument, `FILTER`, `DISTINCT`, or `ORDER BY`).
     */
    fn is_row_count(&self) -> bool {
        false
    }

    /**
     * Whether repeating identical input rows cannot change the finalized result
     * (idempotent under row multiplicity: `min`, `max`, `uniqExact`, etc.).
     *
     * Defaults to `false` (fail-closed) so only aggregates whose mathematical
     * semantics are provably invariant to duplicate rows opt in. The planner uses
     * this to eliminate redundant `Distinct` or key-only `Aggregate` inputs.
     */
    fn is_duplicate_insensitive(&self) -> bool {
        false
    }

    /**
     * Whether the result of this aggregate is a group state, a value of an
     * `AggregateFunction` type that a later `-Merge` folds with other states: the `-State`
     * combinator (`sumState`, `sumMergeState`). Such a call cannot have an aggregate
     * `ORDER BY`, which the aggregation operator applies before the accumulator and so
     * would not survive into the state; the binder refuses it (`FUNCTION_MISUSE`). A
     * `DISTINCT` call's state is the aggregate's over the group's distinct rows.
     * The default is `false`.
     */
    fn returns_state(&self) -> bool {
        false
    }

    fn merges_in_any_order(&self, args: &[DataType], collation: Collation) -> bool {
        let _ = (args, collation);
        false
    }

    /** Whether partial states of this parameterized call may merge in any order. */
    fn merges_in_any_order_with_params(
        &self,
        params: &[AggregateParam],
        args: &[DataType],
        collation: Collation,
    ) -> bool {
        let _ = params;
        self.merges_in_any_order(args, collation)
    }

    /**
     * Whether merging partial states in ascending input-partition order (`left` before
     * `right`) produces the exact same result as folding every row sequentially.
     *
     * Defaults to [`Self::merges_in_any_order`]. Associative order-sensitive aggregates
     * (such as `argMin` and `argMax`) override this so local parallel scan workers can
     * fold contiguous morsel ranges and merge in worker order.
     */
    fn merges_in_order(&self, args: &[DataType], collation: Collation) -> bool {
        self.merges_in_any_order(args, collation)
    }

    /** Whether partial states of this parameterized call may merge in ascending scan order. */
    fn merges_in_order_with_params(
        &self,
        params: &[AggregateParam],
        args: &[DataType],
        collation: Collation,
    ) -> bool {
        self.merges_in_any_order_with_params(params, args, collation)
            || (params.is_empty() && self.merges_in_order(args, collation))
    }
}

/** An aggregate call bound to its argument types: the result type and the accumulator factory. */
#[derive(Debug, Clone)]
pub struct BoundAggregate {
    /** The type of the aggregate's result. */
    pub return_type: DataType,
    /** The factory of the call's per-group accumulators. */
    pub kernel: Arc<dyn AggregateKernel>,
}

/** A grouped extremum that can compare tuple fields before materializing the winning key. */
pub trait TupleExtremum {
    fn step_fields(&mut self, group_ids: &[u32], values: &Column, fields: &[Column]) -> Result<()>;
}

/** Running float sums, optional mean denominators, and optional non-null seen flags. */
pub type FloatTotals<'a> = (&'a mut [f64], Option<&'a mut [u64]>, Option<&'a mut [bool]>);

/** State of all groups for one aggregate call, allocated independently of individual groups. */
pub trait GroupAggregate: Send + Sync {
    fn as_any(&self) -> &dyn std::any::Any;
    /** Optional mutable downcast for zero-copy owned partial merges. */
    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        None
    }
    /** True when this aggregate slot is satisfied by a shared leader state in the same query. */
    fn is_noop_follower(&self) -> bool {
        false
    }
    fn tuple_extremum(&mut self) -> Option<&mut dyn TupleExtremum> {
        None
    }
    /**
     * Native running sums, optional mean denominators, and optional non-null seen flags
     * for `Nullable` wrappers. A caller updating these totals must preserve argument order
     * within each group and set `seen[g] = true` whenever at least one non-null value is added.
     */
    fn float_totals(&mut self) -> Option<FloatTotals<'_>> {
        None
    }
    /** Native per-group row counters for unfiltered `count()` calls that count every row. */
    fn row_counts(&mut self) -> Option<&mut [u64]> {
        None
    }
    fn add_groups(&mut self, count: usize);
    fn groups(&self) -> usize;
    fn step_groups_block(
        &mut self,
        group_ids: &[u32],
        args: &[Column],
        ctx: &mut dyn FnContext,
    ) -> Result<()>;
    /** Fold contiguous runs into their destination groups. Boundaries include the end
     * of the final run. Kernels opt in through AggregateKernel::supports_ordered_runs. */
    fn step_runs(
        &mut self,
        ids: &[u32],
        bounds: &[u32],
        args: &[Column],
        ctx: &mut dyn FnContext,
    ) -> Result<()> {
        let mut rows = Vec::with_capacity(bounds.last().copied().unwrap_or(0) as usize);
        for (&id, range) in ids.iter().zip(bounds.windows(2)) {
            rows.resize(range[1] as usize, id);
        }
        self.step_groups_block(&rows, args, ctx)
    }
    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()>;
    /** Merge from an owned partial that may transfer large buffers without copying. */
    fn merge_from_mut(
        &mut self,
        other: &mut dyn GroupAggregate,
        pairs: &[(u32, u32)],
    ) -> Result<()> {
        self.merge_from(other, pairs)
    }
    fn finalize(&mut self, group: usize, ctx: &mut dyn FnContext) -> Result<Value>;
    /**
     * Evaluate multiple exact `Float64` quantile levels for `group` in one pass when supported.
     * Returns `None` for aggregates that do not store exact float samples.
     */
    fn finalize_exact_float_quantiles(
        &mut self,
        _group: usize,
        _levels: &[f64],
    ) -> Option<Vec<Value>> {
        None
    }
    /** Return consecutive finalized groups when their results already have a native column representation. */
    fn numeric_results(&self, _range: std::ops::Range<usize>) -> Option<ColumnBuffer> {
        None
    }
    fn heap_bytes(&self) -> usize;
}

/** The compatibility multi-group state for aggregates without a dense representation. */
pub struct GenericGroupAggregate {
    kernel: Arc<dyn AggregateKernel>,
    states: Vec<Box<dyn AggregateAccumulator>>,
}

impl GenericGroupAggregate {
    pub fn new(kernel: Arc<dyn AggregateKernel>) -> Self {
        Self {
            kernel,
            states: Vec::new(),
        }
    }
}

impl GroupAggregate for GenericGroupAggregate {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn add_groups(&mut self, count: usize) {
        self.states
            .extend(std::iter::repeat_with(|| self.kernel.new_accumulator()).take(count));
    }

    fn groups(&self) -> usize {
        self.states.len()
    }

    fn step_groups_block(
        &mut self,
        group_ids: &[u32],
        args: &[Column],
        ctx: &mut dyn FnContext,
    ) -> Result<()> {
        let mut states = self.states.iter_mut().collect::<Vec<_>>();
        self.kernel
            .step_groups_block(&mut states, group_ids, args, ctx)
    }

    fn step_runs(
        &mut self,
        ids: &[u32],
        bounds: &[u32],
        args: &[Column],
        ctx: &mut dyn FnContext,
    ) -> Result<()> {
        if args.is_empty() {
            for (&id, range) in ids.iter().zip(bounds.windows(2)) {
                let count = range[1].saturating_sub(range[0]) as usize;
                if count != 0 {
                    self.states[id as usize].step_many(count, &[], ctx)?;
                }
            }
            return Ok(());
        }
        let mut rows = Vec::with_capacity(bounds.last().copied().unwrap_or(0) as usize);
        for (&id, range) in ids.iter().zip(bounds.windows(2)) {
            rows.resize(range[1] as usize, id);
        }
        self.step_groups_block(&rows, args, ctx)
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<GenericGroupAggregate>()
            .ok_or_else(|| Error::internal("aggregate group state types differ"))?;
        let mut bytes = Vec::new();
        for &(from, target) in pairs {
            bytes.clear();
            other.states[from as usize].write_state(&mut bytes)?;
            let mut input = &bytes[..];
            self.states[target as usize].merge_state(&mut input)?;
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, ctx: &mut dyn FnContext) -> Result<Value> {
        self.states[group].finalize(ctx)
    }

    fn heap_bytes(&self) -> usize {
        self.states.capacity() * std::mem::size_of::<Box<dyn AggregateAccumulator>>()
            + self
                .states
                .iter()
                .map(|state| std::mem::size_of_val(&**state) + state.heap_bytes())
                .sum::<usize>()
    }
}

/** Construct the dense state when available and the generic state otherwise. */
pub fn new_group_aggregate(kernel: Arc<dyn AggregateKernel>) -> Box<dyn GroupAggregate> {
    match kernel.dense_group_aggregate() {
        Some(state) => state,
        None => Box::new(GenericGroupAggregate::new(kernel)),
    }
}

/** The factory of a bound aggregate's per-group accumulators. */
pub trait AggregateKernel: std::fmt::Debug + Send + Sync {
    /** Whether merging and finalizing an unobserved group can safely be skipped. */
    fn can_skip_group(&self) -> bool {
        false
    }

    /** A fresh accumulator for one group. */
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator>;

    /** Whether scalar Float64 steps are an ordered sum divided by the non-NULL count. */
    fn supports_float64_window_mean(&self) -> bool {
        false
    }

    /** Whether an unfiltered call accepts a stored maximum (true) or minimum; a two-argument call returns the first argument at that key. */
    fn stored_extremum(&self) -> Option<bool> {
        None
    }

    /** Partial UInt64 sums may enter as one wrapping UInt64 value. */
    fn is_unsigned_sum(&self) -> bool {
        false
    }

    /** Accumulates Float64 values in input order, starting at positive zero. */
    fn supports_float64_window_sum(&self) -> bool {
        false
    }

    /** Selects the first (false) or last (true) non-null argument. */
    fn window_endpoint(&self) -> Option<bool> {
        None
    }

    /** If this kernel is a single-level exact `Float64` quantile, return its level in `[0, 1]`. */
    fn exact_float_quantile_level(&self) -> Option<f64> {
        None
    }

    /** Whether adjacent equal keys can be reduced before merging across storage parts. */
    fn supports_ordered_runs(&self) -> bool {
        false
    }

    /** Fold a block addressed by group ids, preserving input order within every group. */
    fn step_groups_block(
        &self,
        accumulators: &mut [&mut Box<dyn AggregateAccumulator>],
        group_ids: &[u32],
        args: &[Column],
        ctx: &mut dyn FnContext,
    ) -> Result<()> {
        // Zero-argument aggregates (such as `countState()`) have no input column whose
        // length `step_block` can inspect, so replay each group's row count via `step_many`.
        if args.is_empty() {
            let mut counts = vec![0usize; accumulators.len()];
            for &group in group_ids {
                counts[group as usize] += 1;
            }
            for (group, count) in counts.into_iter().enumerate() {
                if count != 0 {
                    accumulators[group].step_many(count, &[], ctx)?;
                }
            }
            return Ok(());
        }
        let mut rows = vec![Vec::new(); accumulators.len()];
        for (row, &group) in group_ids.iter().enumerate() {
            rows[group as usize].push(row as u32);
        }
        for (group, rows) in rows
            .into_iter()
            .enumerate()
            .filter(|(_, rows)| !rows.is_empty())
        {
            let selection = RowSelection::indices(rows);
            let selected = args
                .iter()
                .map(|column| column.selected(selection.clone()))
                .collect::<Vec<_>>();
            accumulators[group].step_block(&selected, ctx)?;
        }
        Ok(())
    }

    /** A dense multi-group state when the aggregate has one. */
    fn dense_group_aggregate(&self) -> Option<Box<dyn GroupAggregate>> {
        None
    }

    /** A dense aggregate whose result for each group is its serialized state. */
    fn dense_state_groups(&self) -> Option<Box<dyn GroupAggregate>> {
        None
    }

    /** A group state which owns the exact DISTINCT history of its arguments. */
    fn dense_distinct_groups(&self, _types: &[DataType]) -> Option<Box<dyn GroupAggregate>> {
        None
    }
}

/**
 * The mutable per-group state of an aggregate: fold each row's arguments in with
 * [`step`](AggregateAccumulator::step), then produce the group result with
 * [`finalize`](AggregateAccumulator::finalize).
 *
 * `finalize` takes `&mut self` (not `self`) so window functions can read a running
 * aggregate without consuming it.
 *
 * The state can also leave the group as bytes and come back:
 * [`write_state`](AggregateAccumulator::write_state) writes it in the aggregate's state
 * format, which [`merge_state`](AggregateAccumulator::merge_state) folds into another
 * group's state. That is the value of an `AggregateFunction(f, T...)` column: the
 * `-State` combinator writes it, `-Merge` and `finalize_aggregation` merge it. A state
 * format is a contract of the aggregate and its argument types, never the layout of a
 * Rust value: each aggregate documents the exact bytes of its state.
 *
 * An accumulator is `Send`: the groups a thread of a parallel aggregation folds move to
 * the thread that merges them.
 */
pub trait AggregateAccumulator: Send + Sync + std::any::Any {
    /** Merge a compatible in-memory state, returning false to use its serialized form. */
    fn merge_local(&mut self, _other: &mut dyn AggregateAccumulator) -> bool {
        false
    }

    /**
     * Merge a batch of compatible in-memory states from parallel scan workers using up to
     * `workers` threads. Returns `false` (leaving all states untouched) to fall back to
     * sequential [`merge_local`](Self::merge_local) or state merging.
     */
    fn merge_parallel(
        &mut self,
        _others: &mut [Box<dyn AggregateAccumulator>],
        _workers: usize,
    ) -> bool {
        false
    }

    /**
     * Fold one row's (post-FILTER, post-DISTINCT) arguments into the group state.
     *
     * # Errors
     *
     * Errors from the aggregate's type-specific computation retain their cause code.
     */
    fn step(&mut self, args: &[Value], ctx: &mut dyn FnContext) -> Result<()>;

    /** Fold a single argument under a row mask without constructing selected
     * addresses. Return false with the state untouched for unsupported inputs. */
    fn step_masked(&mut self, _value: &Column, _mask: &Column) -> bool {
        false
    }

    /**
     * Fold a pre-reduced non-null `Float64` `(sum, count)` batch directly into the
     * accumulator without materializing an intermediate `Float64` column.
     * Return `false` with state untouched for unsupported accumulators.
     */
    fn step_f64_sum_count(&mut self, _sum: f64, _count: u64) -> bool {
        false
    }

    /** Fold equally sized argument columns, using one reusable value buffer on the generic path. */
    fn step_block(&mut self, args: &[Column], ctx: &mut dyn FnContext) -> Result<()> {
        self.step_rows(args, ctx)
    }

    /** Replay an argument block in logical row order using the scalar step contract. */
    fn step_rows(&mut self, args: &[Column], ctx: &mut dyn FnContext) -> Result<()> {
        let rows = args.first().map_or(0, Column::len);
        let mut values = vec![Value::Null; args.len()];
        for row in 0..rows {
            for (value, column) in values.iter_mut().zip(args) {
                *value = column.value(row)?;
            }
            self.step(&values, ctx)?;
        }
        Ok(())
    }

    /**
     * Fold the SAME argument row `n` times. The default replays `step` `n` times, so
     * every accumulator is correct unchanged; an accumulator whose repeated fold has a
     * closed form (e.g. `count`, which adds `n`) MAY override this to do it in O(1).
     *
     * This is an OPTIMIZATION HOOK, not a new fold rule: it MUST leave the accumulator in
     * exactly the state `n` `step` calls with the same `args`/`ctx` would. The `count(*)`
     * row-count fast path uses it to apply one identical (empty-argument) step a large
     * number of times without a per-row virtual call.
     *
     * # Errors
     *
     * The first error [`step`](AggregateAccumulator::step) would return.
     */
    fn step_many(&mut self, n: usize, args: &[Value], ctx: &mut dyn FnContext) -> Result<()> {
        for _ in 0..n {
            self.step(args, ctx)?;
        }
        Ok(())
    }
    /**
     * Produce the current group result, a value of the bound result type. It may be
     * called again after more steps (window functions read a running aggregate this
     * way).
     *
     * # Errors
     *
     * Whatever the aggregate rejects when producing its result, under the code of the
     * cause.
     */
    fn finalize(&mut self, ctx: &mut dyn FnContext) -> Result<Value>;

    /**
     * Write the group state in the aggregate's state format, appending to `out`. It
     * leaves the state unchanged, so the group can still step and finalize.
     *
     * # Errors
     *
     * Whatever the aggregate cannot write, under the code of the cause; the aggregates
     * of this engine write every state they hold.
     */
    fn write_state(&self, out: &mut Vec<u8>) -> Result<()>;

    /**
     * Read one state in the aggregate's state format from the front of `input`, and fold
     * it into the group: afterwards the group is as if it had also stepped the rows that
     * state was built from. `input` is advanced past the state, so a caller that expects
     * nothing after it checks that `input` is empty.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when `input` does not start with a state of this aggregate and
     * argument types (it ends too soon, or holds a value no state has); the group may
     * then be left partly merged, and the statement fails.
     */
    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()>;

    fn heap_bytes(&self) -> usize;
}

#[derive(Debug, Clone)]
pub struct SortKey {
    /** The key expression, evaluated per row. */
    pub expr: EvalExpr,
    /** The key's type, whose order the values sort in. */
    pub ty: DataType,
    /** `true` for `DESC`. */
    pub desc: bool,
    /** `Some(true)` for `NULLS FIRST`, `Some(false)` for `NULLS LAST`, `None` if unspecified. */
    pub nulls_first: Option<bool>,
    /** Collation for string keys. */
    pub collation: Collation,
}

impl SortKey {
    /** The comparison order shared by row, column and storage readers. */
    pub fn order(&self) -> SortOrder {
        SortOrder {
            descending: self.desc,
            nulls_first: self.nulls_sort_first(),
            collation: self.collation,
        }
    }

    /** Whether NULLs sort before the other values: `NULLS FIRST`, else last (the default). */
    pub fn nulls_sort_first(&self) -> bool {
        self.nulls_first.unwrap_or(false)
    }
}

#[derive(Debug, Clone)]
/** A bound aggregate call with typed arguments, optional filtering and distinct tuples. */
pub struct AggregateCall {
    /** The resolved aggregate. */
    pub func: Arc<dyn AggregateFunction>,
    /** The aggregate bound to the argument types: its result type and accumulator factory. */
    pub bound: BoundAggregate,
    /** `true` for `agg(DISTINCT …)`: duplicate argument tuples are folded once. */
    pub distinct: bool,
    /** Argument expressions, evaluated per input row; empty for `count(*)`. */
    pub args: Vec<EvalExpr>,
    /** Literal parameters before the argument list. */
    pub params: Vec<AggregateParam>,
    /** The type of each argument, aligned with `args`. */
    pub arg_types: Vec<DataType>,
    /** The `FILTER (WHERE …)` condition; rows where it is not true are skipped. */
    pub filter: Option<EvalExpr>,

    /**
     * The collation of each argument (aligned with `args`): an explicit postfix
     * `COLLATE`, else the argument column's declared collation, else BINARY. `DISTINCT`
     * folds equal argument tuples under them; the aggregate was bound under the first.
     */
    pub arg_collations: Vec<Collation>,
    /**
     * Optional per-group ordering (`agg(x ORDER BY y)` or `agg(...) WITHIN GROUP (ORDER BY y)`).
     * When non-empty, surviving post-`FILTER` rows within each group are sorted by these
     * keys before `DISTINCT` deduplication and accumulator stepping.
     */
    pub order_by: Vec<SortKey>,
}

// Compile-time contract: the aggregate/sort vocabulary shares the IR's `Send + Sync`
// requirement (see the matching guard in `ir.rs`) so a prepared plan holding these can
// cross query worker threads. A non-`Sync` field breaks this arm at compile time rather
// than silently downstream.
const _: fn() = || {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<AggregateCall>();
    assert_send_sync::<SortKey>();
    assert_send_sync::<BoundScalar>();
};

#[cfg(test)]
mod tests {
    use super::*;

    struct TestFnContext;

    impl FnContext for TestFnContext {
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

    #[derive(Debug)]
    struct ZeroArgCountKernel;

    struct ZeroArgCountAcc {
        count: u64,
    }

    impl AggregateKernel for ZeroArgCountKernel {
        fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
            Box::new(ZeroArgCountAcc { count: 0 })
        }
    }

    impl AggregateAccumulator for ZeroArgCountAcc {
        fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
            debug_assert!(args.is_empty());
            self.count += 1;
            Ok(())
        }

        fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
            Ok(Value::UInt64(self.count))
        }

        fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
            out.extend_from_slice(&self.count.to_le_bytes());
            Ok(())
        }

        fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
            let (head, rest) = input
                .split_first_chunk::<8>()
                .ok_or_else(|| Error::format("truncated count state"))?;
            self.count += u64::from_le_bytes(*head);
            *input = rest;
            Ok(())
        }

        fn heap_bytes(&self) -> usize {
            0
        }
    }

    #[test]
    fn zero_arg_generic_group_aggregate_steps_blocks_and_runs() {
        let mut ctx = TestFnContext;
        let mut grouped = GenericGroupAggregate::new(Arc::new(ZeroArgCountKernel));
        grouped.add_groups(3);

        grouped
            .step_groups_block(&[0, 1, 0, 2, 0], &[], &mut ctx)
            .unwrap();
        assert_eq!(grouped.finalize(0, &mut ctx).unwrap(), Value::UInt64(3));
        assert_eq!(grouped.finalize(1, &mut ctx).unwrap(), Value::UInt64(1));
        assert_eq!(grouped.finalize(2, &mut ctx).unwrap(), Value::UInt64(1));

        grouped
            .step_runs(&[0, 1, 0], &[0, 4, 6, 9], &[], &mut ctx)
            .unwrap();
        assert_eq!(grouped.finalize(0, &mut ctx).unwrap(), Value::UInt64(10));
        assert_eq!(grouped.finalize(1, &mut ctx).unwrap(), Value::UInt64(3));
        assert_eq!(grouped.finalize(2, &mut ctx).unwrap(), Value::UInt64(1));
    }
}
