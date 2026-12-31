/*!
 * Compiled expression IR, three-valued-logic evaluator, and the function-calling
 * contract for the query engine.
 *
 * This crate is deliberately **AST-free**: it depends only on `coordinator-types`
 * and knows nothing about SQL syntax. A separate *binder* (in `coordinator-plan`)
 * lowers the SQL AST into [`EvalExpr`], resolving column names to integer register
 * slots ([`EvalExpr::Column`]), function names to the kernels their functions bind
 * for the argument types ([`ScalarFunction::bind`], [`AggregateFunction::bind`]), and
 * every operator to the kernel planned for its operand types. Because the binder
 * resolves everything up front, an unresolved name is *unrepresentable* here and the
 * per-row evaluator does no string lookups, hashmap probes, or type dispatch beyond
 * what the planned kernels do.
 *
 * It is the highest fan-in seam of the query layer: the binder, the executor
 * (`coordinator-exec`), and the built-in function library (`coordinator-functions`)
 * all build on the types and traits re-exported below. Real code lives in the
 * submodule files; this root is only a re-export hub:
 *
 * - `ir` — [`EvalExpr`] and its node types.
 * - `eval` — [`eval()`], the per-row evaluator.
 * - `context` — [`EvalContext`] / [`FnContext`], what the evaluator and functions
 *   ask of the executor.
 * - `function` — the [`ScalarFunction`] / [`AggregateFunction`] contracts, their bound
 *   kernels, and [`AggregateCall`] / [`SortKey`].
 * - `pattern` — the [`like_matches`] matcher.
 * - `datetime` — [`civil_from_unix`] and the `CURRENT_*` values.
 *
 * See [`eval()`] for an evaluation example.
 */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod block_eval;
mod context;
mod datetime;
mod eval;
mod function;
mod ir;
mod pattern;

pub use ir::{
    BoundLambda, CaseWhen, EvalExpr, InSet, LikeKind, NowKind, SubqueryId, column_refs,
    replace_columns, replace_expr, same_expression, scalar_subquery_refs, shift_columns,
    subquery_refs, visit_column_refs,
};

pub use block_eval::{
    constant_string_prefix, count_block_true, eval_block, eval_block_auto, eval_block_prewhere,
    eval_block_prewhere_selection, eval_column_prewhere_selection, eval_simple_filter_selection,
    expression_type, float_range, reduce_dense_f64_sum_count,
};
pub use context::{EvalContext, FnContext};

pub use function::{
    AggregateAccumulator, AggregateCall, AggregateFunction, AggregateKernel, BoundAggregate,
    BoundHigherOrder, BoundScalar, GenericGroupAggregate, GroupAggregate, HigherOrderArg,
    HigherOrderKernel, LambdaBinder, ScalarFunction, ScalarKernel, SliceLength, SortKey,
    TupleExtremum, new_group_aggregate,
};

pub use pattern::{LikePattern, like_matches, like_prefix};

pub use datetime::civil_from_unix;

pub use eval::{LambdaScratch, eval};
