/*!
 * The SELECT output layer: the projection, and — when the query aggregates — the
 * GROUP BY / HAVING / aggregate machinery beneath it.
 *
 * [`compile_result`] decides whether the query is an aggregate query (a GROUP BY,
 * a HAVING, or any aggregate call in the select list) and produces a [`Compiled`]:
 * the node that feeds the final projection, the projection expressions, the output
 * names, and (for ORDER BY resolution) the source AST of each output column. The
 * orchestrator ([`crate::compile::select`]) assembles the Project / DISTINCT /
 * ORDER BY / LIMIT around it.
 *
 * In an aggregate query the projection and HAVING bind against the post-aggregate
 * `[group_keys.., agg_results..]` layout via a [`Grouping`] context on the scope;
 * aggregate calls are collected as they are bound and become the operator's
 * [`AggregateCall`] list. When the projection carries a window function, a
 * post-aggregate windowing stage (`Aggregate → Window`) is added so the window
 * runs once per group row over that same layout — see [`compile_aggregate`].
 */

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::sync::Arc;

use coordinator_expr::{AggregateCall, EvalExpr};
use coordinator_functions::FunctionRegistry;
use coordinator_sql::{
    Expr, FrameBound as AstFrameBound, FunctionArgs, GroupByModifiers, GroupingElement, InRhs,
    OrderingTerm, OverClause, ResultColumn, StarModifiers, WindowSpec,
};
use coordinator_types::{CastMode, Caster, DataType, Error, ErrorCode, Result};

use crate::bind::{
    Bound, Grouping, Scope, Windowing, bind_condition, bind_typed,
    function_is_aggregate_in_catalog, ordinal_literal,
};
use crate::colname::output_column_name;
use crate::plan::{Aggregate, GroupingSet, PlanNode, Window, WindowFunc};
use crate::plan_ctx::PlanCtx;

/**
 * Maximum number of expanded grouping sets permitted in a single `GROUP BY` clause
 * (`GROUPING SETS`, `ROLLUP`, `CUBE`, and `WITH TOTALS`). Expanding past this bound
 * fails with [`ErrorCode::TooManyGroupingSets`].
 */
pub const MAX_GROUPING_SETS: usize = 64;

/**
 * The output layer of a SELECT core, minus the DISTINCT/ORDER BY/LIMIT the
 * orchestrator wraps on top. Produced by [`compile_result`].
 *
 * `projections`, `names`, `types`, and `result_asts` have one entry per output column,
 * in SELECT-list order with every `*` / `table.*` expanded in place.
 */
pub struct Compiled {
    /**
     * The node feeding the final projection: the base access/filter for a plain
     * query; for an aggregate query the [`PlanNode::Aggregate`] (or the MIN/MAX seek
     * that replaces it), or a [`PlanNode::Window`] when the projection has a window call.
     */
    pub input: PlanNode,
    /** The projection expressions, bound against `input`'s row layout. */
    pub projections: Vec<EvalExpr>,
    /** Output column names, one per projection. */
    pub names: Vec<String>,
    /** The static type of each output column, one per projection. */
    pub types: Vec<DataType>,
    /**
     * The source AST of each output column: an explicit expression's own AST, or a
     * synthesized bare-column AST for a `*`-expanded column. Used to match an ORDER
     * BY term to a result column by structural equality AND to inherit the
     * referenced column's collation (an ORDER BY ordinal/name that resolves to this
     * column takes its collation from this AST). A star column carries a synthesized
     * `Column { name }` so it, too, contributes its collation to ORDER BY. Every
     * producer emits `Some`; consumers treat a `None` as BINARY with no structural match.
     */
    pub result_asts: Vec<Option<Expr>>,
    /**
     * Whether this is an aggregate query: it has a GROUP BY, a HAVING, or an aggregate
     * call in the SELECT list.
     */
    pub is_agg: bool,
    /**
     * For an AGGREGATE query, each ORDER BY term pre-resolved against the post-aggregate
     * grouping context (one entry per ORDER BY term of the core, in order); `None` for a plain
     * query (whose ORDER BY the orchestrator resolves against the FROM scope). This is
     * what lets an aggregate query ORDER BY a grouping key or aggregate the SELECT list
     * does not project — the term is bound HERE, where the grouping context is live, so a
     * bare group key / aggregate resolves instead of hitting the "does not match any
     * column" error. Each entry is an `OrderResolved`: an output-column index or a bound
     * hidden expression.
     */
    pub order_pre: Option<Vec<OrderResolved>>,
    /** Bound post-window `QUALIFY` predicate, if any. */
    pub qualify: Option<EvalExpr>,
    /** For an aggregate query, pre-resolved `DISTINCT ON` expressions. */
    pub distinct_on_pre: Option<Vec<OrderResolved>>,
    /** For an aggregate query, pre-resolved `LIMIT ... BY` expressions. */
    pub limit_by_pre: Option<Vec<OrderResolved>>,
    /** The pre-expansion window width and provisional result registers to relocate at assembly. */
    pub window_results: Option<(usize, Vec<usize>)>,
}

/** One aggregate-query ORDER BY term, pre-resolved against the post-aggregate relation. */
pub enum OrderResolved {
    /**
     * The term is an existing output column (a 1-based ordinal, an output name/alias, or
     * a structural match to a result-column source AST): sort by output column `idx`, no
     * hidden column added. Its collation is inherited from that output column.
     */
    Output(usize),
    /**
     * The term is an expression over the post-aggregate row that is NOT a projected
     * output — a group key, an aggregate, or an expression thereof that the SELECT list
     * omits. It is bound here (against the grouping context) and the orchestrator appends
     * it as a HIDDEN projection column to sort by, then drops it.
     */
    Hidden(Bound),
}

/**
 * Try to resolve an ORDER BY term to an EXISTING output column — the three
 * aggregate-safe cases that need no post-aggregate binding: (1) a 1-based integer
 * ordinal, (2) a bare name matching an output alias/column, (3) a structural match to a
 * result column's source AST. Returns the output column index, or `None` when the term
 * is some other expression (which the caller binds in the appropriate scope). An
 * out-of-range ordinal is an error. Shared by the plain-query
 * resolver ([`crate::compile::select`]) and the aggregate ORDER BY binding below so both
 * classify the three cases identically.
 *
 * # Errors
 *
 * * `UNKNOWN_COLUMN` `ORDER BY term out of range - should be between 1 and N` - the term
 *   is an integer literal outside `1..=num_out`.
 */
pub(crate) fn match_output_column(
    term: &OrderingTerm,
    result_asts: &[Option<Expr>],
    names: &[String],
    num_out: usize,
) -> Result<Option<usize>> {
    // 1. A bare positive integer is a 1-based output-column ordinal.
    if let Some(k) = ordinal_literal(&term.expr) {
        if k >= 1 && (k as usize) <= num_out {
            return Ok(Some((k - 1) as usize));
        }
        return Err(Error::new(
            ErrorCode::UnknownColumn,
            format!("ORDER BY term out of range - should be between 1 and {num_out}"),
        ));
    }
    // 2. A bare unqualified name matching an output column (alias or column name).
    if let Expr::Column {
        schema: None,
        table: None,
        name,
        ..
    } = &term.expr
        && let Some(idx) = names.iter().position(|n| n.eq_ignore_ascii_case(name))
    {
        return Ok(Some(idx));
    }
    // 3. A structural match to one of the result-column source expressions.
    for (idx, ast) in result_asts.iter().enumerate() {
        if let Some(a) = ast
            && a == &term.expr
        {
            return Ok(Some(idx));
        }
    }
    Ok(None)
}

/**
 * Try to match an expression (such as a `DISTINCT ON` or `LIMIT BY` key) to an existing
 * output column by bare alias/name or structural AST equality, without treating integer
 * literals as ordinals.
 */
pub(crate) fn match_output_expr(
    expr: &Expr,
    result_asts: &[Option<Expr>],
    names: &[String],
) -> Option<usize> {
    if let Expr::Column {
        schema: None,
        table: None,
        name,
        ..
    } = expr
        && let Some(idx) = names.iter().position(|n| n.eq_ignore_ascii_case(name))
    {
        return Some(idx);
    }
    for (idx, ast) in result_asts.iter().enumerate() {
        if let Some(a) = ast
            && a == expr
        {
            return Some(idx);
        }
    }
    None
}

/** Validate `EXCLUDE (...)` and `REPLACE (...)` modifiers against the expanded star names. */
pub(crate) fn validate_star_modifiers(
    col_names: &[String],
    modifiers: &StarModifiers,
) -> Result<()> {
    if modifiers.is_empty() {
        return Ok(());
    }
    for (i, name) in modifiers.exclude.iter().enumerate() {
        if modifiers.exclude[..i]
            .iter()
            .any(|prev| prev.eq_ignore_ascii_case(name))
        {
            return Err(Error::new(
                ErrorCode::DuplicateColumn,
                format!("duplicate column '{name}' in EXCLUDE"),
            ));
        }
        if !col_names.iter().any(|c| c.eq_ignore_ascii_case(name)) {
            return Err(Error::new(
                ErrorCode::UnknownColumn,
                format!("unknown column '{name}' in EXCLUDE"),
            ));
        }
    }
    for (i, (_, target)) in modifiers.replace.iter().enumerate() {
        if modifiers.replace[..i]
            .iter()
            .any(|(_, prev)| prev.eq_ignore_ascii_case(target))
        {
            return Err(Error::new(
                ErrorCode::DuplicateColumn,
                format!("duplicate column '{target}' in REPLACE"),
            ));
        }
        if !col_names.iter().any(|c| c.eq_ignore_ascii_case(target)) {
            return Err(Error::new(
                ErrorCode::UnknownColumn,
                format!("unknown column '{target}' in REPLACE"),
            ));
        }
        if modifiers
            .exclude
            .iter()
            .any(|ex| ex.eq_ignore_ascii_case(target))
        {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("column '{target}' cannot appear in both EXCLUDE and REPLACE"),
            ));
        }
    }
    if !col_names.is_empty()
        && col_names.iter().all(|c| {
            modifiers
                .exclude
                .iter()
                .any(|ex| ex.eq_ignore_ascii_case(c))
        })
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "SELECT * EXCLUDE removed all columns",
        ));
    }
    Ok(())
}

/** Bind a SELECT projection, collecting aggregates when GROUP BY, HAVING or an aggregate call requires them. Ungrouped columns return NOT_AN_AGGREGATE.
 *
 * # Examples
 *
 * ```
 * use coordinator_catalog::CatalogSnapshot;
 * use coordinator_functions::FunctionRegistry;
 * use coordinator_plan::{compile_result, PlanCtx, PlanNode, Scope};
 * use coordinator_sql::{parse, SelectBody, SelectCore, Statement};
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let registry = FunctionRegistry::builtins();
 * let catalog = CatalogSnapshot::single(coordinator_types::DatabaseId::DEFAULT, vec![]);
 * let mut ctx = PlanCtx::new(&registry, &catalog);
 *
 * let ast = parse("SELECT count(*) AS n")?;
 * let Statement::Select(sel) = &ast.statements[0] else { unreachable!() };
 * let SelectBody::Select(SelectCore::Query { columns, group_by, group_by_modifiers, having, qualify, order_by, .. }) = &sel.body
 * else {
 *     unreachable!()
 * };
 *
 * let out = compile_result(
 *     &mut ctx, &Scope::empty(), columns, group_by, *group_by_modifiers, having, qualify, &[], &[], order_by, PlanNode::SingleRow,
 * )?;
 * assert!(out.is_agg);
 * assert_eq!(out.names, ["n"]);
 * assert!(matches!(out.input, PlanNode::Aggregate(_)));
 * # Ok(())
 * # }
 * ```
 */
#[allow(clippy::too_many_arguments)]
pub fn compile_result(
    ctx: &mut PlanCtx,
    scope: &Scope,
    columns: &[ResultColumn],
    group_by: &[GroupingElement],
    group_by_modifiers: GroupByModifiers,
    having: &Option<Expr>,
    qualify: &Option<Expr>,
    distinct_on: &[Expr],
    limit_by: &[Expr],
    order_by: &[OrderingTerm],
    input: PlanNode,
) -> Result<Compiled> {
    let named: &[(String, WindowSpec)] = scope.windowing.map_or(&[], |w| w.named);
    let is_agg = !group_by.is_empty()
        || having.is_some()
        || columns_contain_aggregate(ctx.registry, ctx.catalog, columns, named)
        || qualify
            .as_ref()
            .is_some_and(|q| expr_contains_aggregate(ctx.registry, ctx.catalog, q, named))
        || distinct_on
            .iter()
            .any(|e| expr_contains_aggregate(ctx.registry, ctx.catalog, e, named))
        || limit_by
            .iter()
            .any(|e| expr_contains_aggregate(ctx.registry, ctx.catalog, e, named))
        || order_by
            .iter()
            .any(|term| expr_contains_aggregate(ctx.registry, ctx.catalog, &term.expr, named));
    if is_agg {
        compile_aggregate(
            ctx,
            scope,
            columns,
            group_by,
            group_by_modifiers,
            having,
            qualify,
            distinct_on,
            limit_by,
            order_by,
            input,
        )
    } else {
        // A plain query resolves ORDER BY, DISTINCT ON, and LIMIT BY later against the FROM
        // scope; bind QUALIFY right here under `scope` so its window calls are collected.
        compile_projection(ctx, scope, columns, qualify, input)
    }
}

/**
 * The plain (non-aggregate) projection: bind each result column against the FROM
 * scope, expanding `*` / `table.*` (with optional `EXCLUDE`/`REPLACE`) in place, and
 * binding any `QUALIFY` predicate in the same windowing scope.
 *
 * # Errors
 *
 * Propagates binder and star-expansion errors (see [`expand_star_into`]).
 */
fn compile_projection(
    ctx: &mut PlanCtx,
    scope: &Scope,
    columns: &[ResultColumn],
    qualify: &Option<Expr>,
    input: PlanNode,
) -> Result<Compiled> {
    let mut out = OutputColumns::default();
    for col in columns {
        match col {
            ResultColumn::Expr { expr, alias } => {
                let resolved = resolve_output_aliases(
                    expr,
                    scope,
                    scope
                        .windowing
                        .map_or(&[], |windowing| windowing.output_names),
                    scope
                        .windowing
                        .map_or(&[], |windowing| windowing.output_asts),
                )?;
                let bound = bind_typed(scope, ctx, &resolved)?;
                out.push(
                    bound.expr,
                    bound.ty,
                    alias
                        .clone()
                        .unwrap_or_else(|| output_column_name(scope, expr)),
                    expr.clone(),
                );
            }
            ResultColumn::Star(mods) => expand_star_into(ctx, scope, None, mods, &mut out)?,
            ResultColumn::TableStar(t, mods) => {
                expand_star_into(ctx, scope, Some(t), mods, &mut out)?
            }
        }
    }
    let OutputColumns {
        projections,
        names,
        types,
        result_asts,
    } = out;
    let bound_qualify = match qualify {
        Some(q) => {
            let resolved = resolve_output_aliases(q, scope, &names, &result_asts)?;
            Some(bind_condition(scope, ctx, &resolved, "QUALIFY")?)
        }
        None => None,
    };
    Ok(Compiled {
        input,
        projections,
        names,
        types,
        result_asts,
        is_agg: false,
        order_pre: None,
        qualify: bound_qualify,
        distinct_on_pre: None,
        limit_by_pre: None,
        window_results: None,
    })
}

/**
 * The output columns a projection pass builds, in lockstep: each column's bound
 * expression, name, static type, and source AST (see [`Compiled`]).
 */
#[derive(Default)]
struct OutputColumns {
    projections: Vec<EvalExpr>,
    names: Vec<String>,
    types: Vec<DataType>,
    result_asts: Vec<Option<Expr>>,
}

impl OutputColumns {
    /** Append one output column. */
    fn push(&mut self, expr: EvalExpr, ty: DataType, name: String, source: Expr) {
        self.projections.push(expr);
        self.types.push(ty);
        self.names.push(name);
        self.result_asts.push(Some(source));
    }
}

/**
 * Push every column of `*` / `table.*` as a projection with its name and a
 * synthesized bare-column source AST (so an ORDER BY term that resolves to a star
 * column inherits that column's collation, not BINARY). Ordinary columns project
 * `Column(reg)`; a USING/NATURAL shared column projects `COALESCE(left, right)` via
 * [`Scope::expand_star_exprs`], so `*` yields the same value a bare reference to that
 * column does (correct on a RIGHT/FULL outer join's unmatched-right row).
 *
 * # Errors
 *
 * * `UNKNOWN_TABLE` `Unknown table t` - `table` names no source in scope.
 * * `SYNTAX_ERROR` `no tables specified` - `*` is used with no FROM sources.
 */
fn expand_star_into(
    ctx: &mut PlanCtx,
    scope: &Scope,
    table: Option<&str>,
    modifiers: &StarModifiers,
    out: &mut OutputColumns,
) -> Result<()> {
    let expanded = scope.expand_star_typed(table)?;
    let col_names: Vec<String> = expanded.iter().map(|(_, n)| n.clone()).collect();
    validate_star_modifiers(&col_names, modifiers)?;
    for (bound, name) in expanded {
        if modifiers
            .exclude
            .iter()
            .any(|ex| ex.eq_ignore_ascii_case(&name))
        {
            continue;
        }
        if let Some((rep_expr, _)) = modifiers
            .replace
            .iter()
            .find(|(_, target)| target.eq_ignore_ascii_case(&name))
        {
            let resolved = resolve_output_aliases(
                rep_expr,
                scope,
                scope
                    .windowing
                    .map_or(&[], |windowing| windowing.output_names),
                scope
                    .windowing
                    .map_or(&[], |windowing| windowing.output_asts),
            )?;
            let rep_bound = bind_typed(scope, ctx, &resolved)?;
            out.push(rep_bound.expr, rep_bound.ty, name, rep_expr.clone());
        } else {
            let source = star_source_ast(&name);
            out.push(bound.expr, bound.ty, name, source);
        }
    }
    Ok(())
}

/**
 * The synthesized source AST for a `*`-expanded column: a bare (unqualified) column
 * reference by name. Resolving it against the FROM scope recovers the column's
 * collation for ORDER BY. A bare name is unambiguous here because a genuine duplicate
 * across sources is already an error and a USING/NATURAL shared column resolves to its
 * single coalesced value (`Scope::resolve_column_expr`).
 */
fn star_source_ast(name: &str) -> Expr {
    Expr::Column {
        schema: None,
        table: None,
        name: name.to_string(),
    }
}

/**
 * Compute the SELECT list's output column NAMES and SOURCE ASTs — expanding
 * `*` / `table.*` — WITHOUT binding the projection. This is byte-for-byte the
 * `(names, result_asts)` list [`compile_projection`] and [`bind_grouped_output`] build
 * (name = the explicit alias, else [`output_column_name`]; source AST = the expression's
 * own AST, or a star column's synthesized bare-column AST via [`star_source_ast`]), lifted
 * out so GROUP BY ordinal/alias resolution can see the output columns BEFORE the group
 * keys are bound (the keys' resolved form feeds the grouping context, so it cannot wait
 * for the projection pass). Keeping this list IDENTICAL to the projection's own is
 * load-bearing: an ordinal `K` must name the same column for GROUP BY, the projection, and
 * ORDER BY. It is a pure function of `(scope, columns)`, and this scope's grouping is off
 * (the aggregate query's pre-projection scope), so its star expansion matches the
 * `without_grouping().expand_star` [`expand_grouped_star`] uses.
 *
 * # Errors
 *
 * Same star-expansion errors as [`expand_star_into`].
 */
pub(crate) fn output_columns(
    scope: &Scope,
    columns: &[ResultColumn],
) -> Result<(Vec<String>, Vec<Option<Expr>>)> {
    let mut names = Vec::new();
    let mut result_asts = Vec::new();
    for col in columns {
        match col {
            ResultColumn::Expr { expr, alias } => {
                names.push(
                    alias
                        .clone()
                        .unwrap_or_else(|| output_column_name(scope, expr)),
                );
                result_asts.push(Some(expr.clone()));
            }
            ResultColumn::Star(mods) => {
                push_star_columns(scope, None, mods, &mut names, &mut result_asts)?
            }
            ResultColumn::TableStar(t, mods) => {
                push_star_columns(scope, Some(t), mods, &mut names, &mut result_asts)?
            }
        }
    }
    Ok((names, result_asts))
}

/** Expand SELECT-list aliases in an expression evaluated before a window's output row exists. */
pub(crate) fn resolve_output_aliases(
    expr: &Expr,
    key_scope: &Scope,
    out_names: &[String],
    out_asts: &[Option<Expr>],
) -> Result<Expr> {
    resolve_having_aliases(expr, key_scope, out_names, out_asts)
}

/**
 * Push the NAME and synthesized bare-column source AST of each `*` / `table.*` column —
 * the name/AST half of [`expand_star_into`] / [`expand_grouped_star`] without the
 * projected value — so [`output_columns`] can list the output columns without binding.
 *
 * # Errors
 *
 * Same star-expansion errors as [`expand_star_into`].
 */
fn push_star_columns(
    scope: &Scope,
    table: Option<&str>,
    modifiers: &StarModifiers,
    names: &mut Vec<String>,
    result_asts: &mut Vec<Option<Expr>>,
) -> Result<()> {
    let expanded = scope.expand_star(table)?;
    let col_names: Vec<String> = expanded.iter().map(|(_, n)| n.clone()).collect();
    validate_star_modifiers(&col_names, modifiers)?;
    for (_reg, name) in expanded {
        if modifiers
            .exclude
            .iter()
            .any(|ex| ex.eq_ignore_ascii_case(&name))
        {
            continue;
        }
        if let Some((rep_expr, _)) = modifiers
            .replace
            .iter()
            .find(|(_, target)| target.eq_ignore_ascii_case(&name))
        {
            result_asts.push(Some(rep_expr.clone()));
            names.push(name);
        } else {
            result_asts.push(Some(star_source_ast(&name)));
            names.push(name);
        }
    }
    Ok(())
}

/**
 * Resolve a GROUP BY ordinal or output alias to its SELECT-list source expression.
 * An input column takes precedence over an alias of the same name. Other expressions
 * remain unchanged and bind against the pre-aggregate input.
 *
 * Only an unsigned integer literal is an ordinal. Constants of other types and
 * negative numbers are ordinary grouping expressions. An ordinal outside the output
 * width raises an error naming the term's position.
 *
 * # Arguments
 *
 * * `key_scope` - The pre-aggregate input scope, used to tell an input column from an alias.
 * * `out_names` / `out_asts` - The output columns from [`output_columns`], in lockstep.
 * * `position` - The term's 1-based position in the GROUP BY list, for the error message.
 *
 * # Errors
 *
 * * `UNKNOWN_COLUMN` - the key is an integer literal outside `1..=out_asts.len()`.
 * * `AMBIGUOUS_COLUMN` - a bare name is an ambiguous input column.
 * * `INTERNAL_ERROR` - the matched output column has no source AST.
 */
fn resolve_group_key<'a>(
    key: &'a Expr,
    key_scope: &Scope,
    out_names: &[String],
    out_asts: &'a [Option<Expr>],
    position: usize,
) -> Result<&'a Expr> {
    let num_out = out_asts.len();
    // 1. A bare positive integer is a 1-based output-column ordinal.
    if let Some(k) = ordinal_literal(key) {
        if k >= 1 && (k as usize) <= num_out {
            return output_source(out_asts, (k - 1) as usize);
        }
        return Err(Error::new(
            ErrorCode::UnknownColumn,
            format!(
                "{position}{} GROUP BY term out of range - should be between 1 and {num_out}",
                ordinal_suffix(position)
            ),
        ));
    }
    // 2. A bare unqualified name that is NOT an input column, but matches a result-column
    //    alias/name, groups by that output column's source expression. An input column of
    //    the same name wins (`try_resolve_column` -> Ok(Some)); an ambiguous input match
    //    stays the loud error it raises here rather than silently falling back to the alias.
    if let Expr::Column {
        schema: None,
        table: None,
        name,
        ..
    } = key
        && key_scope.try_resolve_column(None, name)?.is_none()
        && let Some(idx) = out_names.iter().position(|n| n.eq_ignore_ascii_case(name))
    {
        return output_source(out_asts, idx);
    }
    // 3. An ordinary expression, an input column, or a non-integer constant binds as-is.
    Ok(key)
}

/**
 * The source expression of output column `idx`, for a resolved GROUP BY ordinal/alias.
 * Every output column carries a source AST today (an explicit expression's own AST, or a
 * star column's synthesized bare-column AST), so `None` is unreachable; it is a loud error
 * rather than a silent mis-group should an output column ever lack one.
 *
 * # Errors
 *
 * * `INTERNAL_ERROR` - output column `idx` has no source AST ([`output_columns`] gives
 *   every column one).
 *
 * # Panics
 *
 * Panics if `idx >= out_asts.len()`. Callers take `idx` from the output-name list, which
 * [`output_columns`] builds in lockstep with `out_asts`.
 */
fn output_source(out_asts: &[Option<Expr>], idx: usize) -> Result<&Expr> {
    out_asts[idx].as_ref().ok_or_else(|| {
        Error::internal("GROUP BY term refers to a result column that has no source expression")
    })
}

/**
 * Expand output aliases in HAVING where a name does not resolve to an input column.
 * Rewriting the complete expression tree makes aggregate aliases visible both to
 * collection and to binding, including names nested inside scalar expressions.
 *
 * Precedence matches GROUP BY, NOT ORDER BY: an INPUT column of the same name WINS, so the alias
 * fallback fires only when `key_scope.try_resolve_column(None, name)` reports a genuine miss
 * (`Ok(None)`); an ambiguous input match stays the loud error it raises, and a qualified name
 * (`t.c`) or `*` is never rewritten.
 *
 * A subquery boundary — a scalar `Subquery`, `EXISTS (...)`, or an `IN (SELECT ...)` / `IN table`
 * RHS — is cloned WITHOUT descending: a name inside binds against that subquery's (or table
 * function's) own FROM plus correlated outer scope, never the outer query's SELECT-list aliases.
 * A window function's `OVER` spec is likewise cloned untouched — a window function is invalid in
 * HAVING (the binder raises "misuse of window function"), so its contents never reach a plan.
 *
 * The rewrite is DETERMINISTIC and a structural no-op for any HAVING that references no alias
 * (nothing matches the rewrite arm, so every node is rebuilt identically) — that is the safety
 * guarantee: a query whose HAVING uses no alias is byte-for-byte unaffected. And because the SAME
 * resolved expression is fed to both [`count_aggregates`] and the binder, a substituted
 * `count(*)` alias becomes a real aggregate call both observe, keeping aggregate and
 * window register offsets consistent (see [`compile_aggregate`]). Descending into an aggregate's own arguments is
 * safe for that count: any aggregate a substitution introduces there is a nested aggregate, which
 * the binder rejects LOUDLY before a plan is built, so it can never silently miscount.
 *
 * # Errors
 *
 * * `AMBIGUOUS_COLUMN` - a bare name is an ambiguous input column.
 * * `INTERNAL_ERROR` - the matched output column has no source AST (see
 *   [`output_source`]).
 */
fn resolve_having_aliases(
    expr: &Expr,
    key_scope: &Scope,
    out_names: &[String],
    out_asts: &[Option<Expr>],
) -> Result<Expr> {
    match expr {
        // THE rewrite: a bare unqualified name that does not resolve as an input column but
        // matches an output column name/alias -> that output column's source expression.
        Expr::Column {
            schema: None,
            table: None,
            name,
            ..
        } => {
            if key_scope.try_resolve_column(None, name)?.is_none()
                && let Some(idx) = out_names.iter().position(|n| n.eq_ignore_ascii_case(name))
            {
                return Ok(output_source(out_asts, idx)?.clone());
            }
            Ok(expr.clone())
        }
        // A qualified column and the leaves carry no rewritable child.
        Expr::Column { .. } | Expr::Literal(_) | Expr::Param(_) | Expr::Default => Ok(expr.clone()),
        // Subquery boundaries: names inside resolve against the subquery's own scope, not the
        // outer SELECT-list aliases — clone without descending.
        Expr::Exists { .. } | Expr::Subquery(_) | Expr::Lambda { .. } => Ok(expr.clone()),
        Expr::Unary { op, expr: inner } => Ok(Expr::Unary {
            op: *op,
            expr: rewrite_child(inner, key_scope, out_names, out_asts)?,
        }),
        Expr::Binary { op, left, right } => Ok(Expr::Binary {
            op: *op,
            left: rewrite_child(left, key_scope, out_names, out_asts)?,
            right: rewrite_child(right, key_scope, out_names, out_asts)?,
        }),
        Expr::Cast {
            expr: inner,
            type_name,
        } => Ok(Expr::Cast {
            expr: rewrite_child(inner, key_scope, out_names, out_asts)?,
            type_name: type_name.clone(),
        }),
        Expr::Like {
            negated,
            kind,
            lhs,
            rhs,
            escape,
        } => Ok(Expr::Like {
            negated: *negated,
            kind: *kind,
            lhs: rewrite_child(lhs, key_scope, out_names, out_asts)?,
            rhs: rewrite_child(rhs, key_scope, out_names, out_asts)?,
            escape: rewrite_child_opt(escape, key_scope, out_names, out_asts)?,
        }),
        Expr::Between {
            negated,
            expr: inner,
            low,
            high,
        } => Ok(Expr::Between {
            negated: *negated,
            expr: rewrite_child(inner, key_scope, out_names, out_asts)?,
            low: rewrite_child(low, key_scope, out_names, out_asts)?,
            high: rewrite_child(high, key_scope, out_names, out_asts)?,
        }),
        Expr::In {
            negated,
            expr: inner,
            rhs,
        } => Ok(Expr::In {
            negated: *negated,
            expr: rewrite_child(inner, key_scope, out_names, out_asts)?,
            rhs: rewrite_in_rhs(rhs, key_scope, out_names, out_asts)?,
        }),
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            let operand = rewrite_child_opt(operand, key_scope, out_names, out_asts)?;
            let mut new_whens = Vec::with_capacity(whens.len());
            for (w, t) in whens {
                new_whens.push((
                    resolve_having_aliases(w, key_scope, out_names, out_asts)?,
                    resolve_having_aliases(t, key_scope, out_names, out_asts)?,
                ));
            }
            let else_expr = rewrite_child_opt(else_expr, key_scope, out_names, out_asts)?;
            Ok(Expr::Case {
                operand,
                whens: new_whens,
                else_expr,
            })
        }
        Expr::IsNull(inner) => Ok(Expr::IsNull(rewrite_child(
            inner, key_scope, out_names, out_asts,
        )?)),
        Expr::NotNull(inner) => Ok(Expr::NotNull(rewrite_child(
            inner, key_scope, out_names, out_asts,
        )?)),
        Expr::Parenthesized(list) => Ok(Expr::Parenthesized(rewrite_exprs(
            list, key_scope, out_names, out_asts,
        )?)),
        Expr::Array(list) => Ok(Expr::Array(rewrite_exprs(
            list, key_scope, out_names, out_asts,
        )?)),
        Expr::Subscript { expr: inner, index } => Ok(Expr::Subscript {
            expr: rewrite_child(inner, key_scope, out_names, out_asts)?,
            index: rewrite_child(index, key_scope, out_names, out_asts)?,
        }),
        Expr::Element { expr: inner, step } => Ok(Expr::Element {
            expr: rewrite_child(inner, key_scope, out_names, out_asts)?,
            step: step.clone(),
        }),
        Expr::Interval { expr: inner, unit } => Ok(Expr::Interval {
            expr: rewrite_child(inner, key_scope, out_names, out_asts)?,
            unit: *unit,
        }),
        Expr::Function {
            name,
            params,
            distinct,
            args,
            order_by,
            within_group,
            null_treatment,
            filter,
            over,
        } => {
            let args = match args {
                FunctionArgs::List(list) => {
                    FunctionArgs::List(rewrite_exprs(list, key_scope, out_names, out_asts)?)
                }
                FunctionArgs::Star => FunctionArgs::Star,
                FunctionArgs::Empty => FunctionArgs::Empty,
            };
            let order_by = order_by
                .iter()
                .map(|term| {
                    Ok(OrderingTerm {
                        expr: resolve_having_aliases(&term.expr, key_scope, out_names, out_asts)?,
                        order: term.order,
                        nulls: term.nulls,
                        locale: term.locale.clone(),
                        with_fill: None,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let filter = rewrite_child_opt(filter, key_scope, out_names, out_asts)?;
            Ok(Expr::Function {
                name: name.clone(),
                params: params.clone(),
                distinct: *distinct,
                args,
                order_by,
                within_group: *within_group,
                null_treatment: *null_treatment,
                filter,
                // A window function is invalid in HAVING and errors regardless of its OVER
                // spec's contents, so the spec is cloned untouched (no alias resolution inside a
                // PARTITION BY / ORDER BY / frame that never reaches a plan).
                over: over.clone(),
            })
        }
    }
}

/**
 * Rewrite a boxed child expression, preserving the `Box` ([`resolve_having_aliases`]).
 *
 * # Errors
 *
 * Same as [`resolve_having_aliases`].
 */
fn rewrite_child(
    e: &Expr,
    key_scope: &Scope,
    out_names: &[String],
    out_asts: &[Option<Expr>],
) -> Result<Box<Expr>> {
    Ok(Box::new(resolve_having_aliases(
        e, key_scope, out_names, out_asts,
    )?))
}

/**
 * Rewrite an optional boxed child expression; a `None` stays `None`.
 *
 * # Errors
 *
 * Same as [`resolve_having_aliases`].
 */
fn rewrite_child_opt(
    e: &Option<Box<Expr>>,
    key_scope: &Scope,
    out_names: &[String],
    out_asts: &[Option<Expr>],
) -> Result<Option<Box<Expr>>> {
    match e {
        Some(inner) => Ok(Some(rewrite_child(inner, key_scope, out_names, out_asts)?)),
        None => Ok(None),
    }
}

/**
 * Rewrite each expression in a list (a `Parenthesized` row / an IN value-list / a function
 * argument list).
 *
 * # Errors
 *
 * Same as [`resolve_having_aliases`]; the first failing element stops the rewrite.
 */
fn rewrite_exprs(
    list: &[Expr],
    key_scope: &Scope,
    out_names: &[String],
    out_asts: &[Option<Expr>],
) -> Result<Vec<Expr>> {
    list.iter()
        .map(|e| resolve_having_aliases(e, key_scope, out_names, out_asts))
        .collect()
}

/**
 * Rewrite the scalar operands of an IN right-hand side. A bare value LIST (`x IN (c, 2)`) has its
 * operands rewritten — it is not a subquery — while an `IN (SELECT ...)` and an `IN table(args)`
 * table/table-function reference are cloned untouched: a name inside binds against the subquery's
 * or table function's own scope, never the outer query's SELECT-list aliases.
 *
 * # Errors
 *
 * Same as [`resolve_having_aliases`], for a value list only.
 */
fn rewrite_in_rhs(
    rhs: &InRhs,
    key_scope: &Scope,
    out_names: &[String],
    out_asts: &[Option<Expr>],
) -> Result<InRhs> {
    match rhs {
        InRhs::List(items) => Ok(InRhs::List(rewrite_exprs(
            items, key_scope, out_names, out_asts,
        )?)),
        InRhs::Select(_) | InRhs::Table { .. } => Ok(rhs.clone()),
    }
}

/**
 * The English ordinal suffix for a 1-based position (`1`->"st", `2`->"nd", `3`->"rd",
 * `4`->"th", and `11`/`12`/`13`->"th"), for the GROUP BY out-of-range message.
 */
fn ordinal_suffix(n: usize) -> &'static str {
    if (11..=13).contains(&(n % 100)) {
        "th"
    } else {
        match n % 10 {
            1 => "st",
            2 => "nd",
            3 => "rd",
            _ => "th",
        }
    }
}

/**
 * Expand `GROUP BY` elements (`GROUPING SETS`, `ROLLUP`, `CUBE`, `()`, plain keys) and
 * `WITH ROLLUP` / `WITH CUBE` / `WITH TOTALS` modifiers into concrete grouping sets.
 *
 * # Returns
 *
 * `(sets, totals_set_id)` where `sets` is non-empty and every entry is one grouping set's
 * raw AST key list. `totals_set_id` is `Some(idx)` when `WITH TOTALS` is active.
 *
 * # Errors
 *
 * * `TOO_MANY_GROUPING_SETS` - the expansion produces more than [`MAX_GROUPING_SETS`] sets.
 * * `INVALID_DEFINITION` - `WITH ROLLUP` / `WITH CUBE` is combined with explicit
 *   `ROLLUP(...)` / `CUBE(...)` / `GROUPING SETS(...)`.
 */
fn expand_grouping_elements(
    elements: &[GroupingElement],
    modifiers: GroupByModifiers,
) -> Result<(Vec<Vec<Expr>>, Option<usize>)> {
    let mut sets = if modifiers.with_rollup || modifiers.with_cube {
        let mut items = Vec::with_capacity(elements.len());
        for elem in elements {
            match elem {
                GroupingElement::Expr(expr) => items.push(vec![expr.clone()]),
                _ => {
                    return Err(Error::new(
                        ErrorCode::InvalidDefinition,
                        "cannot combine WITH ROLLUP / WITH CUBE with ROLLUP, CUBE, or GROUPING SETS",
                    ));
                }
            }
        }
        if modifiers.with_rollup {
            expand_rollup(&items)?
        } else {
            expand_cube(&items)?
        }
    } else {
        let mut sets = vec![Vec::new()];
        for elem in elements {
            let elem_sets = expand_element(elem)?;
            sets = cartesian_sets(sets, elem_sets)?;
        }
        sets
    };

    let totals_set_id = if modifiers.with_totals {
        if sets.last().is_some_and(Vec::is_empty) {
            Some(sets.len() - 1)
        } else {
            check_grouping_set_limit(sets.len().saturating_add(1))?;
            sets.push(Vec::new());
            Some(sets.len() - 1)
        }
    } else {
        None
    };

    Ok((sets, totals_set_id))
}

fn check_grouping_set_limit(count: usize) -> Result<()> {
    if count > MAX_GROUPING_SETS {
        return Err(Error::new(
            ErrorCode::TooManyGroupingSets,
            format!(
                "GROUP BY expands to {count} grouping sets, exceeding the limit of {MAX_GROUPING_SETS}"
            ),
        ));
    }
    Ok(())
}

fn expand_element(elem: &GroupingElement) -> Result<Vec<Vec<Expr>>> {
    match elem {
        GroupingElement::Expr(expr) => Ok(vec![vec![expr.clone()]]),
        GroupingElement::Set(exprs) => Ok(vec![exprs.clone()]),
        GroupingElement::Rollup(items) => expand_rollup(items),
        GroupingElement::Cube(items) => expand_cube(items),
        GroupingElement::GroupingSets(children) => {
            let mut out = Vec::new();
            for child in children {
                let expanded = expand_element(child)?;
                check_grouping_set_limit(out.len().saturating_add(expanded.len()))?;
                out.extend(expanded);
            }
            Ok(out)
        }
    }
}

fn expand_rollup(items: &[Vec<Expr>]) -> Result<Vec<Vec<Expr>>> {
    let count = items.len().saturating_add(1);
    check_grouping_set_limit(count)?;
    let mut out = Vec::with_capacity(count);
    for prefix_len in (0..=items.len()).rev() {
        let mut set = Vec::new();
        for item in &items[..prefix_len] {
            set.extend(item.iter().cloned());
        }
        out.push(set);
    }
    Ok(out)
}

fn expand_cube(items: &[Vec<Expr>]) -> Result<Vec<Vec<Expr>>> {
    let n = items.len();
    let count = if n >= usize::BITS as usize {
        usize::MAX
    } else {
        1usize << n
    };
    check_grouping_set_limit(count)?;
    let mut out = Vec::with_capacity(count);
    for mask in (0..count).rev() {
        let mut set = Vec::new();
        for (i, item) in items.iter().enumerate() {
            if (mask & (1usize << (n - 1 - i))) != 0 {
                set.extend(item.iter().cloned());
            }
        }
        out.push(set);
    }
    Ok(out)
}

fn cartesian_sets(left: Vec<Vec<Expr>>, right: Vec<Vec<Expr>>) -> Result<Vec<Vec<Expr>>> {
    let total = left.len().saturating_mul(right.len());
    check_grouping_set_limit(total)?;
    let mut out = Vec::with_capacity(total);
    for l in &left {
        for r in &right {
            let mut combined = Vec::with_capacity(l.len() + r.len());
            combined.extend(l.iter().cloned());
            combined.extend(r.iter().cloned());
            out.push(combined);
        }
    }
    Ok(out)
}

/** Bind aggregate output and HAVING, then add any window stage. A trial pass determines the row width used by correlated subqueries; only a changed width requires rebinding.*/
#[allow(clippy::too_many_arguments)]
fn compile_aggregate(
    ctx: &mut PlanCtx,
    scope: &Scope,
    columns: &[ResultColumn],
    group_by: &[GroupingElement],
    group_by_modifiers: GroupByModifiers,
    having: &Option<Expr>,
    qualify: &Option<Expr>,
    distinct_on: &[Expr],
    limit_by: &[Expr],
    order_by: &[OrderingTerm],
    input: PlanNode,
) -> Result<Compiled> {
    // Group keys bind against the pre-aggregate input row (no grouping context) and no
    // windowing context: a window function in GROUP BY is a loud "misuse of window
    // function" error (mirroring WHERE/HAVING), never a collected WindowFunc that would
    // resolve to an out-of-range group-key register.
    let key_scope = scope.without_windowing();
    // GROUP BY ordinal/alias resolution (a GROUP BY term is evaluated
    // "according to the processing rules stated below for ORDER BY expressions") needs the
    // STAR-EXPANDED output column list — the SAME (names, source-ASTs) the projection and
    // ORDER BY use — so `GROUP BY 1` names the first output column and `GROUP BY <alias>`
    // its aliased column. It is computed HERE, before the keys are bound, because a resolved
    // key's expression feeds the grouping context below (`resolved_keys`).
    let (out_names, out_asts) = output_columns(scope, columns)?;
    // `output_columns` pushes to both vectors in lockstep, and both alias consumers below
    // (`resolve_group_key`, `resolve_having_aliases`) index `out_asts` with an index taken from
    // `out_names.position(..)` — so a length skew would index past `out_asts` (see
    // `output_source`). Pin that invariant here, once, at the point both are produced.
    debug_assert_eq!(
        out_names.len(),
        out_asts.len(),
        "output name/source lists must stay in lockstep"
    );
    // The RESOLVED HAVING expression: each bare unqualified name that is NOT an input column but
    // matches a SELECT-list output alias/name is replaced by that column's source expression —
    // the HAVING analog of the GROUP BY
    // ordinal/alias resolution below. Computed HERE, right after the output columns are known, and
    // threaded (as `&having_resolved`) into EVERY aggregate pre-scan and bind site below, so a
    // substituted aggregate alias (`HAVING c > 1` with `c` = `count(*)`) is a real aggregate that
    // BOTH the pre-scan count and the binder observe — keeping their aggregate register offsets in
    // lockstep. It is a structural no-op for a HAVING that references no alias, so such a query is
    // byte-for-byte unaffected.
    let having_resolved: Option<Expr> = match having {
        Some(h) => Some(resolve_having_aliases(
            h, &key_scope, &out_names, &out_asts,
        )?),
        None => None,
    };
    let qualify_resolved: Option<Expr> = match qualify {
        Some(q) => Some(resolve_having_aliases(
            q, &key_scope, &out_names, &out_asts,
        )?),
        None => None,
    };

    let (expanded_sets, totals_set_id) = if group_by.is_empty() {
        (vec![Vec::new()], None)
    } else {
        expand_grouping_elements(group_by, group_by_modifiers)?
    };
    let is_multi_set = expanded_sets.len() > 1 || totals_set_id.is_some();

    // The RESOLVED group-key expressions (an ordinal/alias replaced by its output column's
    // source expression, every other key unchanged). This — not the raw ordinal/alias AST —
    // is what the grouping context matches projection sub-expressions against
    // (`bind::bind_grouped_node` step 1: `e == key`), so `SELECT a%2 AS p ... GROUP BY 1`
    // has its projected `a%2` recognized as the group key.
    let mut resolved_keys = Vec::new();
    let mut group_by_bound = Vec::new();
    let mut raw_key_types = Vec::new();
    let mut group_collations = Vec::new();
    let mut col_to_group = HashMap::new();
    let mut set_key_indices: Vec<Vec<usize>> = Vec::with_capacity(expanded_sets.len());

    if !is_multi_set {
        let keys = &expanded_sets[0];
        for (i, key) in keys.iter().enumerate() {
            let resolved = resolve_group_key(key, &key_scope, &out_names, &out_asts, i + 1)?;
            let coll = crate::bind::scope::expr_collation(&key_scope, resolved)?;
            let bound = bind_typed(&key_scope, ctx, resolved)?;
            group_collations.push(coll);
            if let EvalExpr::Column(r) = &bound.expr {
                col_to_group.entry(*r).or_insert(i);
            }
            resolved_keys.push(resolved.clone());
            raw_key_types.push(bound.ty);
            group_by_bound.push(bound.expr);
        }
    } else {
        let mut position = 0usize;
        for set in &expanded_sets {
            let mut active = Vec::with_capacity(set.len());
            for key in set {
                position += 1;
                let resolved = resolve_group_key(key, &key_scope, &out_names, &out_asts, position)?;
                let existing = resolved_keys.iter().position(|k| k == resolved);
                let idx = if let Some(idx) = existing {
                    idx
                } else {
                    let bound = bind_typed(&key_scope, ctx, resolved)?;
                    if let EvalExpr::Column(r) = &bound.expr
                        && let Some(&idx) = col_to_group.get(r)
                    {
                        idx
                    } else {
                        let idx = resolved_keys.len();
                        let coll = crate::bind::scope::expr_collation(&key_scope, resolved)?;
                        group_collations.push(coll);
                        if let EvalExpr::Column(r) = &bound.expr {
                            col_to_group.entry(*r).or_insert(idx);
                        }
                        resolved_keys.push(resolved.clone());
                        raw_key_types.push(bound.ty);
                        group_by_bound.push(bound.expr);
                        idx
                    }
                };
                if !active.contains(&idx) {
                    active.push(idx);
                }
            }
            active.sort_unstable();
            set_key_indices.push(active);
        }
    }

    // Any grouping key omitted in at least one grouping set may become NULL on rolled-up rows:
    // promote its post-aggregate type with `make_nullable()` and cast its evaluated key column
    // so BlockSchema, GroupState, spill encoding, and downstream projections agree on types.
    let mut key_types = Vec::with_capacity(raw_key_types.len());
    if is_multi_set {
        for (i, raw_ty) in raw_key_types.into_iter().enumerate() {
            let omitted = set_key_indices.iter().any(|active| !active.contains(&i));
            if omitted {
                let out_ty = raw_ty.make_nullable();
                if out_ty != raw_ty {
                    let caster = Arc::new(Caster::new(&raw_ty, &out_ty, CastMode::Cast)?);
                    let prev = std::mem::replace(
                        &mut group_by_bound[i],
                        EvalExpr::Literal(coordinator_types::Value::Null),
                    );
                    group_by_bound[i] = EvalExpr::Cast {
                        caster,
                        operand: Box::new(prev),
                    };
                }
                key_types.push(out_ty);
            } else {
                key_types.push(raw_ty);
            }
        }
    } else {
        key_types = raw_key_types;
    }

    // A post-aggregate `OVER window-name` resolves against the query's `WINDOW` clause,
    // carried on the FROM-scope's windowing context (built in `compile::select`).
    let named: &[(String, WindowSpec)] = scope.windowing.map_or(&[], |w| w.named);

    let num_keys = resolved_keys.len();
    let agg_base = num_keys + usize::from(is_multi_set);
    let grouping_id_reg = is_multi_set.then_some(num_keys);
    let grouping_sets_slice: &[Vec<usize>] = if is_multi_set { &set_key_indices } else { &[] };
    // Count projection and HAVING aggregates before binding correlated subqueries.
    // ORDER BY and window expressions may widen this provisional output row.
    let subplan_outer_width = agg_base
        + count_aggregates(
            ctx.registry,
            ctx.catalog,
            columns,
            &having_resolved,
            &qualify_resolved,
            distinct_on,
            limit_by,
            named,
        );

    // PASS 1 (trial): bind the projection + HAVING + QUALIFY, collecting aggregates and
    // post-aggregate window calls. The window input width is provisional
    // (`agg_base`) — it only sets a window call's OWN result register, which pass 2
    // re-derives with the true post-aggregate width; pass 1's job is to COUNT. Its
    // subquery side-table changes are rolled back before pass 2 via the
    // savepoint, exactly as the correlated-subquery re-bind does.
    let sp = ctx.savepoint();
    let pass1 = bind_grouped_output(
        ctx,
        scope,
        columns,
        &having_resolved,
        &qualify_resolved,
        distinct_on,
        limit_by,
        order_by,
        &resolved_keys,
        &key_types,
        &col_to_group,
        num_keys,
        agg_base,
        grouping_id_reg,
        grouping_sets_slice,
        &out_names,
        &out_asts,
        agg_base,
        subplan_outer_width,
        subplan_outer_width,
        named,
    )?;

    // The output-column `(names, source-ASTs)` that GROUP BY ordinal/alias resolution used
    // (`output_columns`, above) MUST be byte-for-byte the list the projection itself just
    // built in `bind_grouped_output`: an ordinal `K` has to name the SAME column for GROUP BY
    // as for the projection and ORDER BY. They are two independent loops that agree only
    // because both derive names from the same `expand_star` / `output_column_name` / alias
    // primitives; this pins that coupling so a future divergence at one site fails LOUDLY here
    // (debug/test) instead of silently mis-grouping an ordinal. (Pass 2 is a pure re-bind of
    // the same columns, already backstopped to match pass 1's shape below, so asserting pass 1
    // covers both paths.)
    debug_assert_eq!(
        out_names, pass1.names,
        "GROUP BY output-column names diverged from the projection's own names"
    );
    debug_assert_eq!(
        out_asts, pass1.result_asts,
        "GROUP BY output-column source ASTs diverged from the projection's own"
    );

    // Pass 1 bound any CORRELATED subquery in the projection / HAVING / ORDER BY against the
    // PROVISIONAL post-aggregate width `subplan_outer_width = agg_base + num_aggregates`. That
    // width is exact only when nothing widens the row the executor prepends as the subquery's
    // outer; a post-aggregate window call or an ORDER BY-introduced aggregate can widen
    // it. When such a subquery is present and
    // the real row is wider, we RE-BIND with the true width so the subquery's own FROM sources
    // sit at a non-overlapping base and its outer references still read the prepended row.
    let saw_corr = pass1.saw_correlated_subplan;
    let has_window = !pass1.window_funcs.is_empty();
    let total_aggs = pass1.aggregates.len();
    let num_window = pass1.window_funcs.len();

    let having_outer_width = agg_base + total_aggs;
    let projection_outer_width = having_outer_width + num_window;

    let need_rebind = has_window
        || (saw_corr
            && (having_outer_width != subplan_outer_width
                || projection_outer_width != subplan_outer_width));

    let window_input_width = if has_window {
        agg_base + total_aggs
    } else {
        agg_base
    };

    let final_pass = if need_rebind {
        ctx.restore(sp);
        let pass2 = bind_grouped_output(
            ctx,
            scope,
            columns,
            &having_resolved,
            &qualify_resolved,
            distinct_on,
            limit_by,
            order_by,
            &resolved_keys,
            &key_types,
            &col_to_group,
            num_keys,
            agg_base,
            grouping_id_reg,
            grouping_sets_slice,
            &out_names,
            &out_asts,
            window_input_width,
            having_outer_width,
            projection_outer_width,
            named,
        )?;
        debug_assert_eq!(
            pass2.aggregates.len(),
            total_aggs,
            "aggregate count changed between the trial and final binding passes"
        );
        debug_assert_eq!(
            pass2.window_funcs.len(),
            num_window,
            "window-call count changed between the trial and final binding passes"
        );
        pass2
    } else {
        pass1
    };

    let mut aggregate = Aggregate {
        phase: crate::AggregatePhase::Single,
        key_limit: None,
        input: Box::new(input),
        group_by: group_by_bound,
        group_types: key_types,
        group_collations,
        grouping_sets: if is_multi_set {
            set_key_indices
                .into_iter()
                .map(|keys| GroupingSet { keys })
                .collect()
        } else {
            Vec::new()
        },
        totals_set_id,
        aggregates: final_pass.aggregates,
        having: final_pass.having_bound,
    };
    rewrite_duplicate_insensitive_over_distinct(&mut aggregate);
    rewrite_count_over_distinct(&mut aggregate, ctx.registry);
    fold_project_into_aggregate(&mut aggregate);
    if let [crate::bind::Source::BaseTable { table, base: 0, .. }] = scope.sources
        && !table.projections().is_empty()
        && let PlanNode::SortingKeyScan(scan) = &*aggregate.input
        && let Some(projection) = super::projection::groups(table, ctx.registry, &aggregate, scan)
        && let PlanNode::SortingKeyScan(scan) = &mut *aggregate.input
    {
        scan.aggregate_projection = Some(Box::new(projection));
    }
    let agg_node = PlanNode::Aggregate(aggregate);
    if !has_window {
        return Ok(Compiled {
            input: agg_node,
            projections: final_pass.projections,
            names: final_pass.names,
            types: final_pass.types,
            result_asts: final_pass.result_asts,
            is_agg: true,
            order_pre: Some(final_pass.order_resolved),
            qualify: final_pass.qualify_bound,
            distinct_on_pre: Some(final_pass.distinct_on_resolved),
            limit_by_pre: Some(final_pass.limit_by_resolved),
            window_results: None,
        });
    }

    // Window functions run over the completed aggregate rows.
    // The window runs over the aggregate's output rows, appending one column per call at
    // `Column(num_keys + total_aggs + k)` — the register the projection read for each call.
    let windowed = PlanNode::Window(Window {
        input: Box::new(agg_node),
        functions: final_pass.window_funcs,
    });
    Ok(Compiled {
        input: windowed,
        projections: final_pass.projections,
        names: final_pass.names,
        types: final_pass.types,
        result_asts: final_pass.result_asts,
        is_agg: true,
        order_pre: Some(final_pass.order_resolved),
        qualify: final_pass.qualify_bound,
        distinct_on_pre: Some(final_pass.distinct_on_resolved),
        limit_by_pre: Some(final_pass.limit_by_resolved),
        window_results: Some((
            window_input_width,
            (0..num_window)
                .map(|index| Windowing::RESULT_BASE + index)
                .collect(),
        )),
    })
}

/**
 * Inline a single-use pure, infallible `Project` directly into its parent `Aggregate`.
 *
 * Eliminates intermediate projected blocks (such as derived-table `concat(...)` / `if(...)`
 * wrappers) and lets block-level expression fusions (`constructed_json_extract_int`,
 * `constructed_json_has_path`, `split_element`, etc.) see the full expression tree.
 */
pub(crate) fn fold_project_into_aggregate(aggregate: &mut Aggregate) {
    fn is_plain_number(ty: &DataType) -> bool {
        let base = ty.remove_low_cardinality().remove_nullable();
        base.is_number() || *base == DataType::Bool || *base == DataType::Nothing
    }

    fn is_infallible_compare_operand(ty: &DataType) -> bool {
        let base = ty.remove_low_cardinality().remove_nullable();
        base.is_number()
            || base.is_string_or_fixed_string()
            || base.is_enum()
            || matches!(
                base,
                DataType::Bool
                    | DataType::Date
                    | DataType::Date32
                    | DataType::DateTime(_)
                    | DataType::DateTime64(..)
                    | DataType::Time
                    | DataType::Time64(_)
                    | DataType::Uuid
                    | DataType::IPv4
                    | DataType::IPv6
                    | DataType::Nothing
            )
    }

    fn is_temporal_date_input(ty: &DataType) -> bool {
        matches!(
            ty.remove_low_cardinality().remove_nullable(),
            DataType::Date | DataType::Date32 | DataType::DateTime(_) | DataType::DateTime64(..)
        )
    }

    fn infallible_project_expr(expr: &EvalExpr) -> bool {
        match expr {
            EvalExpr::Column(_) | EvalExpr::Literal(_) => true,
            EvalExpr::Concat { left, right } => {
                infallible_project_expr(left) && infallible_project_expr(right)
            }
            EvalExpr::Compare {
                call, left, right, ..
            } => {
                call.arg_types().iter().all(is_infallible_compare_operand)
                    && infallible_project_expr(left)
                    && infallible_project_expr(right)
            }
            EvalExpr::Arith {
                op:
                    coordinator_types::ArithmeticOp::Plus
                    | coordinator_types::ArithmeticOp::Minus
                    | coordinator_types::ArithmeticOp::Multiply,
                call,
                left,
                right,
            } => {
                is_plain_number(call.result_type())
                    && call.arg_types().iter().all(is_plain_number)
                    && infallible_project_expr(left)
                    && infallible_project_expr(right)
            }
            EvalExpr::Arith {
                op: coordinator_types::ArithmeticOp::Modulo,
                call,
                left,
                right,
            } => {
                // Signed `MIN % -1` raises `IllegalDivision`; `Decimal` raises `DecimalOverflow`.
                let safe_divisor = match right.as_ref() {
                    EvalExpr::Literal(coordinator_types::Value::UInt64(v)) => *v != 0,
                    EvalExpr::Literal(coordinator_types::Value::Int64(v)) => *v != 0 && *v != -1,
                    _ => false,
                };
                safe_divisor
                    && is_plain_number(call.result_type())
                    && call.arg_types().iter().all(is_plain_number)
                    && infallible_project_expr(left)
            }
            EvalExpr::Case {
                operand: None,
                whens,
                else_expr: Some(otherwise),
                ..
            } => {
                whens.iter().all(|w| {
                    w.cmp.is_none()
                        && infallible_project_expr(&w.when)
                        && infallible_project_expr(&w.then)
                }) && infallible_project_expr(otherwise)
            }
            EvalExpr::Func { func, kernel, args } if func.deterministic() => {
                let safe = match kernel.signature() {
                    Some((
                        "concat" | "to_string" | "lower" | "upper" | "length" | "char_length"
                        | "hour" | "minute" | "second",
                        _,
                        _,
                    )) => true,
                    Some(("abs" | "floor" | "ceil" | "ceiling", arg_types, _)) => {
                        arg_types.first().is_some_and(is_plain_number)
                    }
                    Some(("to_date", arg_types, _)) => {
                        (1..=2).contains(&arg_types.len()) && is_temporal_date_input(&arg_types[0])
                    }
                    Some(("day_of_week", _, _)) => {
                        args.len() <= 2 || matches!(args.get(2), Some(EvalExpr::Literal(_)))
                    }
                    Some(("left_pad" | "right_pad", _, _)) if (2..=3).contains(&args.len()) => {
                        match &args[1] {
                            EvalExpr::Literal(coordinator_types::Value::UInt64(w)) => *w <= 4096,
                            EvalExpr::Literal(coordinator_types::Value::Int64(w)) => {
                                (0..=4096).contains(w)
                            }
                            _ => false,
                        }
                    }
                    Some((
                        "to_uint8" | "to_uint16" | "to_uint32" | "to_uint64" | "to_int8"
                        | "to_int16" | "to_int32" | "to_int64",
                        [ty],
                        _,
                    )) => {
                        // Float -> integer casts fail on NaN/Inf (`CannotConvertType`).
                        let base = ty.remove_low_cardinality().remove_nullable();
                        base.is_integer() || *base == DataType::Bool
                    }
                    Some(("to_float32" | "to_float64", [ty], _)) => is_plain_number(ty),
                    _ => false,
                };
                safe && args.iter().all(infallible_project_expr)
            }
            _ => false,
        }
    }

    if !aggregate.grouping_sets.is_empty() {
        return;
    }
    let PlanNode::Project { exprs, .. } = aggregate.input.as_ref() else {
        return;
    };
    if !exprs.iter().all(infallible_project_expr) {
        return;
    }
    let mut ref_counts = vec![0usize; exprs.len()];
    let mut count_expr = |e: &EvalExpr| -> bool {
        if crate::cbo::join_order::expr_blocks_permutation_fold(e) {
            return false;
        }
        for r in coordinator_expr::column_refs(e) {
            if r >= ref_counts.len() {
                return false;
            }
            ref_counts[r] += 1;
        }
        true
    };
    for g in &aggregate.group_by {
        if !count_expr(g) {
            return;
        }
    }
    for call in &aggregate.aggregates {
        for arg in &call.args {
            if !count_expr(arg) {
                return;
            }
        }
        if let Some(f) = &call.filter
            && !count_expr(f)
        {
            return;
        }
        for key in &call.order_by {
            if !count_expr(&key.expr) {
                return;
            }
        }
    }
    // Never duplicate non-trivial computed expressions across multiple aggregate consumers.
    if exprs
        .iter()
        .enumerate()
        .any(|(i, e)| ref_counts[i] > 1 && !matches!(e, EvalExpr::Column(_) | EvalExpr::Literal(_)))
    {
        return;
    }
    let PlanNode::Project { input, exprs, .. } =
        std::mem::replace(&mut *aggregate.input, PlanNode::SingleRow)
    else {
        unreachable!();
    };
    let subst = |e: &mut EvalExpr| {
        coordinator_expr::replace_columns(e, &mut |r| exprs.get(r).cloned());
    };
    for g in &mut aggregate.group_by {
        subst(g);
    }
    for call in &mut aggregate.aggregates {
        for arg in &mut call.args {
            subst(arg);
        }
        if let Some(f) = &mut call.filter {
            subst(f);
        }
        for key in &mut call.order_by {
            subst(&mut key.expr);
        }
    }
    aggregate.input = input;
}

/**
 * Eliminate a redundant `Distinct` or key-only `Aggregate` directly beneath an `Aggregate`
 * whose aggregate calls are all duplicate-insensitive (`min`, `max`, `uniqExact`, or any
 * order-independent `DISTINCT` aggregate) and deterministic.
 *
 * Dropping the deduplication lets parallel aggregation run directly over the underlying scan
 * instead of materializing every unique intermediate tuple (e.g. `min(day), max(day)` over
 * `SELECT DISTINCT user_id, to_date(ts) AS day FROM events`).
 */
pub(crate) fn rewrite_duplicate_insensitive_over_distinct(aggregate: &mut Aggregate) {
    if aggregate.phase != crate::AggregatePhase::Single
        || !aggregate.grouping_sets.is_empty()
        || aggregate.totals_set_id.is_some()
        || !aggregate.group_collations.iter().all(|c| c.is_binary())
        || !aggregate.group_by.iter().all(crate::runs_anywhere)
    {
        return;
    }
    let duplicate_insensitive = aggregate.aggregates.iter().all(|call| {
        let first_collation = call
            .arg_collations
            .first()
            .copied()
            .unwrap_or(coordinator_types::Collation::Binary);
        call.order_by.is_empty()
            && call.arg_collations.iter().all(|c| c.is_binary())
            && call.args.iter().all(crate::runs_anywhere)
            && call.filter.as_ref().is_none_or(crate::runs_anywhere)
            && (call.func.is_duplicate_insensitive()
                || (call.distinct
                    && call.func.merges_in_any_order_with_params(
                        &call.params,
                        &call.arg_types,
                        first_collation,
                    )))
    });
    if !duplicate_insensitive {
        return;
    }
    let is_key_only_agg = |inner: &Aggregate| {
        inner.phase == crate::AggregatePhase::Single
            && !inner.group_by.is_empty()
            && inner.aggregates.is_empty()
            && inner.having.is_none()
            && inner.grouping_sets.is_empty()
            && inner.totals_set_id.is_none()
            && inner.key_limit.is_none()
            && inner.group_collations.iter().all(|c| c.is_binary())
            && inner.group_by.iter().all(crate::runs_anywhere)
    };
    let can_rewrite = match aggregate.input.as_ref() {
        PlanNode::Distinct {
            column_collations, ..
        } => column_collations.iter().all(|c| c.is_binary()),
        PlanNode::Aggregate(inner) => is_key_only_agg(inner),
        PlanNode::Project {
            input,
            exprs,
            types,
        } => match input.as_ref() {
            PlanNode::Distinct {
                column_collations, ..
            } => {
                column_collations.iter().all(|c| c.is_binary())
                    && exprs.iter().all(crate::runs_anywhere)
            }
            PlanNode::Aggregate(inner) => {
                is_key_only_agg(inner)
                    && types.len() == exprs.len()
                    && exprs.len() == inner.group_by.len()
                    && exprs
                        .iter()
                        .enumerate()
                        .all(|(i, e)| matches!(e, EvalExpr::Column(c) if *c == i))
            }
            _ => false,
        },
        _ => false,
    };
    if !can_rewrite {
        return;
    }
    let old_input = std::mem::replace(&mut aggregate.input, Box::new(PlanNode::SingleRow));
    aggregate.input = match *old_input {
        PlanNode::Distinct { input, .. } => input,
        PlanNode::Aggregate(inner) => Box::new(PlanNode::Project {
            input: inner.input,
            exprs: inner.group_by,
            types: inner.group_types,
        }),
        PlanNode::Project {
            input,
            exprs,
            types,
        } => match *input {
            PlanNode::Distinct {
                input: distinct_in, ..
            } => Box::new(PlanNode::Project {
                input: distinct_in,
                exprs,
                types,
            }),
            PlanNode::Aggregate(inner) => Box::new(PlanNode::Project {
                input: inner.input,
                exprs: inner.group_by,
                types: inner.group_types,
            }),
            other => Box::new(PlanNode::Project {
                input: Box::new(other),
                exprs,
                types,
            }),
        },
        other => Box::new(other),
    };
}

/**
 * Rewrite `SELECT g..., count() FROM (SELECT DISTINCT g..., v... FROM src) GROUP BY g...`
 * (and the equivalent `GROUP BY g..., v...` subquery with no aggregates or HAVING) into
 * `SELECT g..., uniqExact(v...) FROM src GROUP BY g...` when every extra distinct column
 * is non-nullable and binary-collated.
 *
 * Removing the intermediate `Distinct` or key-only `Aggregate` lets parallel aggregate
 * execution run directly over the scan with specialized distinct accumulators
 * (`FloatDistinct`, integer bitmaps, etc.) instead of materializing every unique key tuple.
 */
pub(crate) fn rewrite_count_over_distinct(
    aggregate: &mut Aggregate,
    registry: &coordinator_functions::FunctionRegistry,
) {
    if aggregate.phase != crate::AggregatePhase::Single
        || !aggregate.grouping_sets.is_empty()
        || aggregate.totals_set_id.is_some()
        || aggregate.aggregates.is_empty()
        || !aggregate.group_collations.iter().all(|c| c.is_binary())
    {
        return;
    }
    let all_bare_count = aggregate.aggregates.iter().all(|call| {
        call.func.is_row_count()
            && call.args.is_empty()
            && call.filter.is_none()
            && call.order_by.is_empty()
            && !call.distinct
    });
    if !all_bare_count {
        return;
    }
    enum InnerKind {
        Distinct,
        KeyOnlyAggregate { group_by: Vec<EvalExpr> },
    }
    let (column_types, column_collations, kind) = match aggregate.input.as_ref() {
        PlanNode::Distinct {
            column_types,
            column_collations,
            ..
        } => (
            column_types.clone(),
            column_collations.clone(),
            InnerKind::Distinct,
        ),
        PlanNode::Project {
            input: proj_in,
            exprs: proj_exprs,
            types: proj_types,
        } if proj_types.len() == proj_exprs.len()
            && matches!(
                proj_in.as_ref(),
                PlanNode::Aggregate(inner)
                    if inner.phase == crate::AggregatePhase::Single
                        && !inner.group_by.is_empty()
                        && inner.aggregates.is_empty()
                        && inner.having.is_none()
                        && inner.grouping_sets.is_empty()
                        && inner.totals_set_id.is_none()
                        && inner.key_limit.is_none()
                        && inner.group_collations.iter().all(|c| c.is_binary())
                        && inner.group_by.iter().all(crate::runs_anywhere)
            ) =>
        {
            let PlanNode::Aggregate(inner) = proj_in.as_ref() else {
                unreachable!()
            };
            // Ensure the projection forwards each inner group key 1-to-1 without dropping keys.
            if proj_exprs.len() != inner.group_by.len()
                || !proj_exprs
                    .iter()
                    .enumerate()
                    .all(|(i, e)| matches!(e, EvalExpr::Column(c) if *c == i))
            {
                return;
            }
            (
                inner.group_types.clone(),
                inner.group_collations.clone(),
                InnerKind::KeyOnlyAggregate {
                    group_by: inner.group_by.clone(),
                },
            )
        }
        PlanNode::Aggregate(inner)
            if inner.phase == crate::AggregatePhase::Single
                && !inner.group_by.is_empty()
                && inner.aggregates.is_empty()
                && inner.having.is_none()
                && inner.grouping_sets.is_empty()
                && inner.totals_set_id.is_none()
                && inner.key_limit.is_none()
                && inner.group_collations.iter().all(|c| c.is_binary())
                && inner.group_by.iter().all(crate::runs_anywhere) =>
        {
            (
                inner.group_types.clone(),
                inner.group_collations.clone(),
                InnerKind::KeyOnlyAggregate {
                    group_by: inner.group_by.clone(),
                },
            )
        }
        _ => return,
    };
    if !column_collations.iter().all(|c| c.is_binary()) {
        return;
    }
    let mut group_cols = Vec::with_capacity(aggregate.group_by.len());
    for expr in &aggregate.group_by {
        let EvalExpr::Column(c) = *expr else {
            return;
        };
        if c >= column_types.len() {
            return;
        }
        group_cols.push(c);
    }
    let extra_cols: Vec<usize> = (0..column_types.len())
        .filter(|c| !group_cols.contains(c))
        .collect();
    if extra_cols.is_empty() {
        return;
    }
    let safe_extra = extra_cols.iter().all(|&c| {
        let ty = &column_types[c];
        !ty.holds_null()
            && matches!(
                ty.remove_low_cardinality(),
                DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Float32
                    | DataType::Float64
                    | DataType::Date
                    | DataType::DateTime(_)
                    | DataType::String
                    | DataType::FixedString(_)
                    | DataType::Uuid
                    | DataType::IPv4
                    | DataType::IPv6
            )
    });
    if !safe_extra {
        return;
    }
    let arg_types: Vec<DataType> = extra_cols
        .iter()
        .map(|&c| column_types[c].clone())
        .collect();
    let Ok(func) = registry.resolve_aggregate("uniqExact", extra_cols.len()) else {
        return;
    };
    let Ok(bound) = func.bind_with_params(
        "uniqExact",
        &[],
        &arg_types,
        coordinator_types::Collation::Binary,
    ) else {
        return;
    };
    if bound.return_type != DataType::UInt64 {
        return;
    }
    let args: Vec<EvalExpr> = match &kind {
        InnerKind::Distinct => extra_cols.iter().map(|&c| EvalExpr::Column(c)).collect(),
        InnerKind::KeyOnlyAggregate { group_by } => {
            extra_cols.iter().map(|&c| group_by[c].clone()).collect()
        }
    };
    if let InnerKind::KeyOnlyAggregate { group_by } = &kind {
        aggregate.group_by = group_cols.iter().map(|&c| group_by[c].clone()).collect();
    }
    let arg_collations = vec![coordinator_types::Collation::Binary; extra_cols.len()];
    for call in &mut aggregate.aggregates {
        *call = coordinator_expr::AggregateCall {
            func: Arc::clone(&func),
            bound: bound.clone(),
            params: Vec::new(),
            distinct: false,
            args: args.clone(),
            arg_types: arg_types.clone(),
            filter: None,
            arg_collations: arg_collations.clone(),
            order_by: Vec::new(),
        };
    }
    if matches!(
        *aggregate.input,
        PlanNode::Distinct { .. } | PlanNode::Aggregate(_) | PlanNode::Project { .. }
    ) {
        let old_input = std::mem::replace(&mut aggregate.input, Box::new(PlanNode::SingleRow));
        match *old_input {
            PlanNode::Distinct { input, .. } => {
                aggregate.input = input;
            }
            PlanNode::Aggregate(inner) => {
                aggregate.input = inner.input;
            }
            PlanNode::Project { input, .. } => {
                if let PlanNode::Aggregate(inner) = *input {
                    aggregate.input = inner.input;
                }
            }
            _ => unreachable!(),
        }
    }
}

/** The expressions and operators collected by one grouped binding pass. */
struct GroupedOutput {
    /** The projection expressions, bound over the post-aggregate (or post-window) row. */
    projections: Vec<EvalExpr>,
    /** Output column names, one per projection. */
    names: Vec<String>,
    /** The static type of each output column, one per projection. */
    types: Vec<DataType>,
    /** Source AST of each output column; see [`Compiled::result_asts`]. */
    result_asts: Vec<Option<Expr>>,
    /** The bound HAVING predicate, evaluated by the aggregate operator per group row. */
    having_bound: Option<EvalExpr>,
    /** The bound QUALIFY predicate, evaluated after the post-aggregate window stage. */
    qualify_bound: Option<EvalExpr>,
    /** Every aggregate call collected, in first-seen order (projection, HAVING, QUALIFY, ORDER BY). */
    aggregates: Vec<AggregateCall>,
    /** The post-aggregate window calls collected from the projection, QUALIFY, and ORDER BY. */
    window_funcs: Vec<WindowFunc>,
    /** Pre-resolved `DISTINCT ON` expressions against this post-aggregate relation. */
    distinct_on_resolved: Vec<OrderResolved>,
    /** Pre-resolved `LIMIT BY` expressions against this post-aggregate relation. */
    limit_by_resolved: Vec<OrderResolved>,
    /**
     * Each ORDER BY term resolved against this post-aggregate relation (same length and
     * order as the query's ORDER BY), an output-column reference or a bound hidden
     * expression — see [`OrderResolved`]. Empty when the query has no ORDER BY.
     */
    order_resolved: Vec<OrderResolved>,
    /**
     * Whether this pass compiled a CORRELATED subquery ANYWHERE in the projection / HAVING /
     * ORDER BY against the post-aggregate grouping context (read from
     * `Grouping::saw_correlated_subplan`). `compile_aggregate` uses it to decide whether the
     * provisional `subplan_outer_width` must be corrected by a re-bind (the subquery's outer
     * row is wider than `num_keys + num_aggregates` under a window call /
     * ORDER BY-introduced aggregate), and to keep the MIN/MAX seek off a correlated query.
     */
    saw_correlated_subplan: bool,
}

/** Bind one grouped projection and HAVING pass. Group keys and aggregate results form the input row; window results follow it. HAVING subqueries use the pre-window width.*/
#[allow(clippy::too_many_arguments)]
fn bind_grouped_output(
    ctx: &mut PlanCtx,
    scope: &Scope,
    columns: &[ResultColumn],
    having: &Option<Expr>,
    qualify: &Option<Expr>,
    distinct_on: &[Expr],
    limit_by: &[Expr],
    order_by: &[OrderingTerm],
    resolved_keys: &[Expr],
    key_types: &[DataType],
    col_to_group: &HashMap<usize, usize>,
    num_keys: usize,
    agg_base: usize,
    grouping_id_reg: Option<usize>,
    grouping_sets: &[Vec<usize>],
    out_names: &[String],
    out_asts: &[Option<Expr>],
    window_input_width: usize,
    having_outer_width: usize,
    projection_outer_width: usize,
    named: &[(String, WindowSpec)],
) -> Result<GroupedOutput> {
    let grouping = Grouping {
        // The RESOLVED group-key expressions (an ordinal/alias already replaced by its
        // output column's source expression in `compile_aggregate`), so `bind_grouped_node`
        // structurally matches a projection sub-expression against the expression actually
        // grouped by — `GROUP BY 1` behaves exactly like `GROUP BY <that source expr>`.
        key_asts: resolved_keys,
        key_types,
        // A fresh map per pass (cheap — one entry per plain-column group key); the caller
        // computes it once and both passes share the same shape.
        col_to_group: col_to_group.clone(),
        num_keys,
        agg_base,
        grouping_id_reg,
        grouping_sets,
        out_names,
        out_asts,
        aggregates: RefCell::new(Vec::new()),
        // The post-aggregate width a correlated subquery uses as its outer_width. Starts at the
        // projection/ORDER BY width; the HAVING bind below re-points it to the pre-window
        // `having_outer_width` and restores it. Provisional in pass 1; `compile_aggregate`
        // re-binds with the true per-clause widths when a window call / ORDER BY
        // aggregate widens the real row.
        subplan_outer_width: Cell::new(projection_outer_width),
        saw_correlated_subplan: Cell::new(false),
    };
    let windowing = Windowing::new(
        window_input_width,
        named,
        scope.windowing.map_or(&[], |w| w.output_names),
        scope.windowing.map_or(&[], |w| w.output_asts),
    );
    // Build the grouped scope by struct literal: it lives only for this binding pass (a
    // lifetime shorter than the catalog `'a`), so it cannot go through a `&'a` method on
    // `Scope`. Carry `saw_correlated` / `correlated_cols` / `nondeterministic` through so an
    // outer reference or non-deterministic function inside a projection/HAVING (or an
    // aggregate ARGUMENT, bound via `without_grouping`) of a correlated aggregate subquery
    // is still recorded, and the FROM's NATURAL/USING coalesced columns so a shared join
    // column resolves the same way it does before aggregation.
    //
    // INVARIANT `grouping: Some` here is load-bearing for correlated-subquery handling in
    // another file: `compile::select::compile_subplan` uses `parent.grouping` as the exact
    // discriminator for a POST-aggregate correlated subquery — its runtime `outer` is the
    // post-aggregate `[keys.., results..]` row, so it takes `outer_width` from
    // `Grouping::subplan_outer_width` (not `total_width()`) and its outer references remap
    // through `Scope::remap_post_aggregate` to their post-aggregate key registers. The ONLY
    // post-aggregate bind sites — this projection and the HAVING below — must stay on a
    // `grouping: Some` scope, and every pre-aggregate site (group keys, and aggregate
    // ARGUMENTS via `without_grouping()`) must stay `grouping: None`. Bind a
    // projection/HAVING subexpression through a `None` scope and a correlated subquery there
    // would silently mis-bind (FROM-row width/registers instead of post-aggregate).
    // `correlated_aggregate_subquery_under_a_nonaggregate_parent_is_correlated` and the
    // aggregate correlated-subquery tests in `compile::select` pin this coupling.
    let gscope = Scope {
        sources: scope.sources,
        coalesced: scope.coalesced,
        parent: scope.parent,
        grouping: Some(&grouping),
        saw_correlated: scope.saw_correlated,
        correlated_cols: scope.correlated_cols,
        nondeterministic: scope.nondeterministic,
        // The projection is a windowing site: a window call here binds against the
        // post-aggregate row (grouping still `Some`, so its args / PARTITION BY / ORDER BY
        // resolve group keys and aggregate results) and appends its result column.
        windowing: Some(&windowing),
        set_returning: None,
        udf_frame: None,
    };

    let mut out = OutputColumns::default();
    for col in columns {
        match col {
            ResultColumn::Expr { expr, alias } => {
                let bound = bind_typed(&gscope, ctx, expr)?;
                out.push(
                    bound.expr,
                    bound.ty,
                    alias
                        .clone()
                        .unwrap_or_else(|| output_column_name(&gscope, expr)),
                    expr.clone(),
                );
            }
            ResultColumn::Star(mods) => {
                expand_grouped_star(ctx, &gscope, &grouping, None, mods, &mut out)?
            }
            ResultColumn::TableStar(t, mods) => {
                expand_grouped_star(ctx, &gscope, &grouping, Some(t), mods, &mut out)?
            }
        }
    }
    let OutputColumns {
        projections,
        names,
        types,
        result_asts,
    } = out;

    // HAVING binds WITHOUT windowing (see the fn doc): it runs before the window stage, so
    // a window function in HAVING is the loud "misuse of window function" error, not a
    // collected call. Grouping stays on, so aggregates / group keys in HAVING resolve.
    //
    // HAVING runs INSIDE the aggregate operator, over its emitted `[keys.., aggs..]`
    // row (exec `ops/aggregate.rs`) — BEFORE the window stage — so a correlated subquery in
    // HAVING is prepended a NARROWER outer row than one in the projection / ORDER BY (which run
    // post-Window over `[keys.., aggs.., window..]`). Re-point the shared outer-width
    // Cell to the pre-window `having_outer_width` for the HAVING bind, then restore the
    // projection width for ORDER BY. Off the window path the two widths coincide, so the
    // re-point is a no-op there. `saw_correlated_subplan` keeps accumulating across projection +
    // HAVING + ORDER BY (a correlated HAVING subquery still marks the pass for the re-bind).
    let having_scope = gscope.without_windowing();
    grouping.subplan_outer_width.set(having_outer_width);
    let having_bound = match having {
        Some(h) => Some(bind_condition(&having_scope, ctx, h, "HAVING")?),
        None => None,
    };
    grouping.subplan_outer_width.set(projection_outer_width);

    // QUALIFY runs after post-aggregate window evaluation, so it binds against `gscope`
    // (with both `grouping` and `windowing` enabled).
    let qualify_bound = match qualify {
        Some(q) => Some(bind_condition(&gscope, ctx, q, "QUALIFY")?),
        None => None,
    };

    let mut distinct_on_resolved = Vec::with_capacity(distinct_on.len());
    for expr in distinct_on {
        match match_output_expr(expr, &result_asts, &names) {
            Some(idx) => distinct_on_resolved.push(OrderResolved::Output(idx)),
            None => {
                let bound = bind_typed(&gscope, ctx, expr)?;
                distinct_on_resolved.push(OrderResolved::Hidden(bound));
            }
        }
    }
    let mut limit_by_resolved = Vec::with_capacity(limit_by.len());
    for expr in limit_by {
        match match_output_expr(expr, &result_asts, &names) {
            Some(idx) => limit_by_resolved.push(OrderResolved::Output(idx)),
            None => {
                let bound = bind_typed(&gscope, ctx, expr)?;
                limit_by_resolved.push(OrderResolved::Hidden(bound));
            }
        }
    }

    // ORDER BY: in an aggregate query, an ORDER BY term is
    // evaluated over the post-aggregate relation just like the projection — it may name a
    // group key, an aggregate, or an expression thereof that the SELECT list does NOT
    // project (`SELECT count(*) ... GROUP BY cat ORDER BY cat`, `... ORDER BY count(*)`).
    // A term that matches an output column (ordinal / name / structural) reuses it; any
    // other term binds HERE, in the same `gscope`, so it can resolve those post-aggregate
    // names (and collect any new aggregate / window call, counted in BOTH window passes).
    // The `num_out` for the output-column match is the projection width BEFORE any hidden
    // column — hidden ORDER BY columns are appended by the orchestrator, past the outputs.
    let num_out = projections.len();
    let mut order_resolved = Vec::with_capacity(order_by.len());
    for term in order_by {
        match match_output_column(term, &result_asts, &names, num_out)? {
            Some(idx) => order_resolved.push(OrderResolved::Output(idx)),
            None => {
                // Not an output column: bind against the grouping scope. A group key /
                // aggregate resolves; an ungrouped column returns NOT_AN_AGGREGATE.
                let bound = bind_typed(&gscope, ctx, &term.expr)?;
                order_resolved.push(OrderResolved::Hidden(bound));
            }
        }
    }

    // Drain the collectors (interior mutation, so the shared borrows of `grouping` /
    // `windowing` may still be live).
    let aggregates = std::mem::take(&mut *grouping.aggregates.borrow_mut());
    let window_funcs = std::mem::take(&mut *windowing.functions.borrow_mut());

    // Whether a correlated projection/HAVING/ORDER BY subquery was compiled under this
    // grouping (`compile::select::compile_subplan` set it via the shared `&grouping`). Read
    // after binding so the caller can size the correlated subquery's outer row correctly
    // (re-binding when a window call / ORDER BY aggregate widened the row).
    let saw_correlated_subplan = grouping.saw_correlated_subplan.get();

    Ok(GroupedOutput {
        projections,
        names,
        types,
        result_asts,
        having_bound,
        qualify_bound,
        aggregates,
        window_funcs,
        distinct_on_resolved,
        limit_by_resolved,
        order_resolved,
        saw_correlated_subplan,
    })
}

/** Count projection, HAVING, QUALIFY, DISTINCT ON, and LIMIT BY aggregates in traversal order. */
#[allow(clippy::too_many_arguments)]
fn count_aggregates(
    reg: &FunctionRegistry,
    catalog: &dyn coordinator_catalog::Catalog,
    columns: &[ResultColumn],
    having: &Option<Expr>,
    qualify: &Option<Expr>,
    distinct_on: &[Expr],
    limit_by: &[Expr],
    named: &[(String, WindowSpec)],
) -> usize {
    let mut n = 0usize;
    for col in columns {
        match col {
            ResultColumn::Expr { expr, .. } => {
                walk_agg_calls(reg, catalog, named, expr, &mut |_| n += 1);
            }
            ResultColumn::Star(mods) | ResultColumn::TableStar(_, mods) => {
                for (expr, _) in &mods.replace {
                    walk_agg_calls(reg, catalog, named, expr, &mut |_| n += 1);
                }
            }
        }
    }
    if let Some(h) = having {
        walk_agg_calls(reg, catalog, named, h, &mut |_| n += 1);
    }
    if let Some(q) = qualify {
        walk_agg_calls(reg, catalog, named, q, &mut |_| n += 1);
    }
    for expr in distinct_on.iter().chain(limit_by) {
        walk_agg_calls(reg, catalog, named, expr, &mut |_| n += 1);
    }
    n
}

/** Expand visible columns, requiring each kept unreplaced column to be a GROUP BY key. */
fn expand_grouped_star(
    ctx: &mut PlanCtx,
    scope: &Scope,
    grouping: &Grouping,
    table: Option<&str>,
    modifiers: &StarModifiers,
    out: &mut OutputColumns,
) -> Result<()> {
    let plain = scope.without_grouping();
    let cols = plain.expand_star(table)?;
    let col_names: Vec<String> = cols.iter().map(|(_, n)| n.clone()).collect();
    validate_star_modifiers(&col_names, modifiers)?;
    // The type a bare reference to each star column has, in the same column order.
    let col_types = plain.expand_star_cols(table)?;
    debug_assert_eq!(
        cols.len(),
        col_types.len(),
        "the two star expansions keep one column set"
    );
    for ((reg, name), _) in cols.into_iter().zip(col_types) {
        if modifiers
            .exclude
            .iter()
            .any(|ex| ex.eq_ignore_ascii_case(&name))
        {
            continue;
        }
        if let Some((rep_expr, _)) = modifiers
            .replace
            .iter()
            .find(|(_, target)| target.eq_ignore_ascii_case(&name))
        {
            let bound = bind_typed(scope, ctx, rep_expr)?;
            out.push(bound.expr, bound.ty, name, rep_expr.clone());
            continue;
        }
        let source = star_source_ast(&name);
        // A star column that is a plain-column group key reads that key's register.
        if let Some(&gk) = grouping.col_to_group.get(&reg) {
            out.push(
                EvalExpr::Column(gk),
                grouping.key_types[gk].clone(),
                name,
                source,
            );
            continue;
        }
        // A USING/NATURAL COALESCED group key binds to `COALESCE(...)`, never a single
        // register, so it is absent from `col_to_group` above; an unqualified `*` copy of
        // it is matched by NAME against the GROUP BY keys — the `*` analogue of the
        // binder's bare-`k`-vs-key match (`bind_grouped_node` step 1). Star-path-local: a
        // qualified `a.k` binds through `bind_expr`, where it must stay the raw left copy
        // (NULL-extended on an outer-join group), so this never runs for it.
        if table.is_none()
            && let Some(gk) = coalesced_star_group_key(scope, grouping, reg, &name)
        {
            out.push(
                EvalExpr::Column(gk),
                grouping.key_types[gk].clone(),
                name,
                source,
            );
            continue;
        }
        return Err(Error::new(
            ErrorCode::NotAnAggregate,
            format!(
                "column \"{name}\" must appear in the GROUP BY clause or be used in an aggregate function"
            ),
        ));
    }
    Ok(())
}

/**
 * If an unqualified `*` column named `name` at surviving register `reg` is BOTH a
 * USING/NATURAL coalesced column AND a GROUP BY key, return that key's group index.
 *
 * A coalesced group key binds to `EvalExpr::Coalesce(...)` (never a single register), so
 * it never enters [`Grouping::col_to_group`]; [`expand_grouped_star`]'s register lookup
 * thus misses it, and this recovers it the way the binder recovers a bare `k` — by
 * matching the column NAME against a whole GROUP BY key (step 1 of the binder's
 * `bind_grouped_node`, reached through [`bind_expr`]).
 * Scoped two ways so it can only affect the intended case: `reg` must be a coalesced left
 * copy (so a non-coalesced star column is never mistaken for a group key), and the key
 * must be a bare unqualified column of the same name (case-insensitive, matching column
 * resolution). The caller restricts this to an unqualified `*`; a qualified `a.k` binds
 * through `bind_expr`, where it must remain the raw left copy and never coalesce.
 */
fn coalesced_star_group_key(
    scope: &Scope,
    grouping: &Grouping,
    reg: usize,
    name: &str,
) -> Option<usize> {
    scope.coalesced_regs_by_left(reg)?;
    let gk = grouping
        .key_asts
        .iter()
        .position(|key| is_bare_column_named(key, name))?;
    // Group key `i` lives at post-aggregate register `i` — the load-bearing key_asts↔
    // register convention `bind_grouped_node` step 1 and `col_to_group` also rely on. A
    // `position` into `key_asts` (whose length is `num_keys`) is that register by
    // construction; pin it locally so a divergence fails loud at this site.
    debug_assert!(
        gk < grouping.num_keys,
        "group-key index must be a valid group-key register"
    );
    Some(gk)
}

/**
 * Whether `e` is a bare (schema- and table-unqualified) column reference named `name`
 * (case-insensitive) — the AST shape a bare `GROUP BY k` key has, which resolves to a
 * coalesced shared column when one exists.
 */
fn is_bare_column_named(e: &Expr, name: &str) -> bool {
    matches!(e, Expr::Column { schema: None, table: None, name: n, .. } if n.eq_ignore_ascii_case(name))
}

/** Visit aggregate calls in source order, without descending into their arguments or into subqueries. This is shared by aggregate detection and provisional row sizing.*/
fn walk_agg_calls(
    reg: &FunctionRegistry,
    catalog: &dyn coordinator_catalog::Catalog,
    named: &[(String, WindowSpec)],
    e: &Expr,
    f: &mut impl FnMut(&str),
) {
    match e {
        Expr::Function {
            name,
            args,
            order_by,
            filter,
            over,
            ..
        } => {
            if function_is_aggregate_in_catalog(reg, catalog, name, args, over.is_some()) {
                f(name);
                return;
            }
            if let FunctionArgs::List(list) = args {
                for a in list {
                    walk_agg_calls(reg, catalog, named, a, f);
                }
            }
            for term in order_by {
                walk_agg_calls(reg, catalog, named, &term.expr, f);
            }
            if let Some(filter) = filter.as_deref() {
                walk_agg_calls(reg, catalog, named, filter, f);
            }
            if let Some(over) = over {
                match over {
                    OverClause::Spec(spec) => {
                        walk_window_spec(reg, catalog, named, spec, &mut Vec::new(), f);
                    }
                    OverClause::WindowName(window_name) => {
                        walk_named_window(reg, catalog, named, window_name, &mut Vec::new(), f);
                    }
                }
            }
        }
        Expr::Unary { expr, .. } | Expr::Lambda { body: expr, .. } | Expr::Cast { expr, .. } => {
            walk_agg_calls(reg, catalog, named, expr, f)
        }
        Expr::Binary { left, right, .. } => {
            walk_agg_calls(reg, catalog, named, left, f);
            walk_agg_calls(reg, catalog, named, right, f);
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            walk_agg_calls(reg, catalog, named, lhs, f);
            walk_agg_calls(reg, catalog, named, rhs, f);
            if let Some(x) = escape.as_deref() {
                walk_agg_calls(reg, catalog, named, x, f);
            }
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            walk_agg_calls(reg, catalog, named, expr, f);
            walk_agg_calls(reg, catalog, named, low, f);
            walk_agg_calls(reg, catalog, named, high, f);
        }
        Expr::In { expr, rhs, .. } => {
            walk_agg_calls(reg, catalog, named, expr, f);
            if let InRhs::List(items) = rhs {
                for x in items {
                    walk_agg_calls(reg, catalog, named, x, f);
                }
            }
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(o) = operand.as_deref() {
                walk_agg_calls(reg, catalog, named, o, f);
            }
            for (w, t) in whens {
                walk_agg_calls(reg, catalog, named, w, f);
                walk_agg_calls(reg, catalog, named, t, f);
            }
            if let Some(e) = else_expr.as_deref() {
                walk_agg_calls(reg, catalog, named, e, f);
            }
        }
        Expr::IsNull(x) | Expr::NotNull(x) => walk_agg_calls(reg, catalog, named, x, f),
        Expr::Parenthesized(list) | Expr::Array(list) => {
            for x in list {
                walk_agg_calls(reg, catalog, named, x, f);
            }
        }
        Expr::Element { expr, .. } | Expr::Interval { expr, .. } => {
            walk_agg_calls(reg, catalog, named, expr, f)
        }
        Expr::Subscript { expr, index } => {
            walk_agg_calls(reg, catalog, named, expr, f);
            walk_agg_calls(reg, catalog, named, index, f);
        }
        Expr::Literal(_)
        | Expr::Param(_)
        | Expr::Default
        | Expr::Column { .. }
        | Expr::Exists { .. }
        | Expr::Subquery(_) => {}
    }
}

/** Visit aggregate calls inside a window specification's base chain, PARTITION BY, ORDER BY, and frame bounds. */
fn walk_window_spec(
    reg: &FunctionRegistry,
    catalog: &dyn coordinator_catalog::Catalog,
    named: &[(String, WindowSpec)],
    spec: &WindowSpec,
    visited: &mut Vec<usize>,
    f: &mut impl FnMut(&str),
) {
    if let Some(base) = &spec.base {
        walk_named_window(reg, catalog, named, base, visited, f);
    }
    for p in &spec.partition_by {
        walk_agg_calls(reg, catalog, named, p, f);
    }
    for term in &spec.order_by {
        walk_agg_calls(reg, catalog, named, &term.expr, f);
    }
    if let Some(frame) = &spec.frame {
        walk_frame_bound(reg, catalog, named, &frame.start, f);
        if let Some(end) = &frame.end {
            walk_frame_bound(reg, catalog, named, end, f);
        }
    }
}

/** Visit aggregate calls inside a named window while guarding against cyclic base references. */
fn walk_named_window(
    reg: &FunctionRegistry,
    catalog: &dyn coordinator_catalog::Catalog,
    named: &[(String, WindowSpec)],
    window_name: &str,
    visited: &mut Vec<usize>,
    f: &mut impl FnMut(&str),
) {
    if let Some((idx, (_, spec))) = named
        .iter()
        .enumerate()
        .find(|(_, (k, _))| k.eq_ignore_ascii_case(window_name))
        && !visited.contains(&idx)
    {
        visited.push(idx);
        walk_window_spec(reg, catalog, named, spec, visited, f);
        visited.pop();
    }
}

/** Visit aggregate calls inside a window frame boundary offset expression. */
fn walk_frame_bound(
    reg: &FunctionRegistry,
    catalog: &dyn coordinator_catalog::Catalog,
    named: &[(String, WindowSpec)],
    bound: &AstFrameBound,
    f: &mut impl FnMut(&str),
) {
    if let AstFrameBound::Preceding(expr) | AstFrameBound::Following(expr) = bound {
        walk_agg_calls(reg, catalog, named, expr, f);
    }
}

/**
 * Whether any result column contains an aggregate call (not descending into
 * subqueries, whose aggregation is their own).
 */
fn columns_contain_aggregate(
    reg: &FunctionRegistry,
    catalog: &dyn coordinator_catalog::Catalog,
    columns: &[ResultColumn],
    named: &[(String, WindowSpec)],
) -> bool {
    columns.iter().any(|c| match c {
        ResultColumn::Expr { expr, .. } => expr_contains_aggregate(reg, catalog, expr, named),
        ResultColumn::Star(mods) | ResultColumn::TableStar(_, mods) => mods
            .replace
            .iter()
            .any(|(expr, _)| expr_contains_aggregate(reg, catalog, expr, named)),
    })
}

/**
 * Whether `e` contains an aggregate call, stopping at subquery boundaries (a subquery
 * aggregates within itself). A thin wrapper over [`walk_agg_calls`] — the ONE
 * aggregate-reachability traversal in this file — so it can never disagree with the
 * pre-scan (or, transitively, the binder) about which calls are aggregates.
 */
pub(crate) fn expr_contains_aggregate(
    reg: &FunctionRegistry,
    catalog: &dyn coordinator_catalog::Catalog,
    e: &Expr,
    named: &[(String, WindowSpec)],
) -> bool {
    let mut found = false;
    walk_agg_calls(reg, catalog, named, e, &mut |_| found = true);
    found
}

#[cfg(test)]
mod tests {
    // `super::*` re-exports this module's own imports, so `EvalExpr`, `Collation`,
    // `PlanNode`, `Aggregate`, and `ordinal_suffix` are already in scope; only the
    // catalog fixtures and the top-level planner entrypoints are new.
    use super::*;

    use coordinator_catalog::{Catalog, ColumnDef, StorageBinding, TableDef};
    use coordinator_sql::parse;

    use crate::plan::Plan;
    use crate::{Planner, QueryPlanner};

    // -----------------------------------------------------------------------
    // Local static test catalog (a copy of the `src/tests.rs` fixture pattern;
    // that file lives in another module and is not edited here — the same
    // reason `compile::compound`'s test module keeps its own copy).
    // -----------------------------------------------------------------------

    /** A static, in-memory catalog of table definitions; every write method panics. */
    use coordinator_catalog::CatalogSnapshot as TestCatalog;

    /** The nullable 64-bit integer the tests use for an untyped-number column. */
    const INT: &str = "Nullable(Int64)";
    /** The nullable string the tests use for a text column. */
    const TEXT: &str = "Nullable(String)";

    /** A column `name` of the type named `ty`. */
    fn col(name: &str, ty: &str) -> ColumnDef {
        ColumnDef::new(name, coordinator_types::DataType::from_name(ty).unwrap())
    }

    /** A native table definition over the supplied columns. */
    fn tdef(name: &str, columns: Vec<ColumnDef>) -> TableDef {
        TableDef {
            name: name.to_string(),
            columns,

            checks: Vec::new(),
            constraints: Default::default(),
            storage: StorageBinding::default(),
        }
    }

    /**
     * `t(a INTEGER, b TEXT, c TEXT)` — `a`->Column(0), `b`->Column(1),
     * `c`->Column(2). No indexes, so the MIN/MAX seek fast path never fires here.
     */
    fn cat_t() -> TestCatalog {
        TestCatalog::single(
            coordinator_types::DatabaseId::DEFAULT,
            vec![tdef(
                "t",
                vec![col("a", INT), col("b", TEXT), col("c", TEXT)],
            )],
        )
    }

    /** Parse `sql` and plan its first statement against `cat` with the real planner. */
    fn plan_sql(sql: &str, cat: &dyn Catalog) -> Result<Plan> {
        let ast = parse(sql)?;
        let stmt = ast.statements.first().expect("expected one statement");
        QueryPlanner::new().plan(stmt, cat)
    }

    /**
     * Peel the top `Project` and return its input node (the projection's source). Every
     * aggregate query ends in a `Project`; explicit sorting may sit directly under it.
     */
    fn project_input(n: &PlanNode) -> &PlanNode {
        match n {
            PlanNode::Project { input, .. } => input,
            other => panic!("expected a Project at the plan root, got {other:?}"),
        }
    }

    /** The `Aggregate` payload of `n`; panics on any other node. */
    fn expect_aggregate(n: &PlanNode) -> &Aggregate {
        match n {
            PlanNode::Aggregate(a) => a,
            other => panic!("expected an Aggregate, got {other:?}"),
        }
    }

    // -----------------------------------------------------------------------
    // GROUP BY emits aggregate rows without an implicit sort.

    #[test]
    fn group_by_never_inserts_an_implicit_sort() {
        let cat = cat_t();
        for sql in [
            "SELECT a, count(*) FROM t GROUP BY a",
            "SELECT a, b, count(*) FROM t GROUP BY a, b",
            "SELECT count(*) FROM t GROUP BY a",
        ] {
            let plan = plan_sql(sql, &cat).unwrap();
            expect_aggregate(project_input(&plan.root));
        }
    }

    #[test]
    fn every_ungrouped_column_has_the_native_error() {
        let cat = cat_t();
        for sql in [
            "SELECT b, min(a) FROM t",
            "SELECT b, max(a) FROM t",
            "SELECT b, count(*) FROM t",
            "SELECT * FROM t GROUP BY a",
        ] {
            assert_eq!(
                plan_sql(sql, &cat).unwrap_err().error_code(),
                ErrorCode::NotAnAggregate,
                "{sql}"
            );
        }
    }

    #[test]
    fn no_implicit_sort_for_empty_group_by() {
        // A whole-table aggregate (`num_keys == 0`) yields a single row: nothing to order, so
        // NO Sort is inserted — the projection reads the Aggregate directly. `expect_aggregate`
        // panics if a Sort (or anything else) sits between the Project and the Aggregate.
        let cat = cat_t();
        let plan = plan_sql("SELECT count(*) FROM t", &cat).unwrap();
        let agg = expect_aggregate(project_input(&plan.root));
        assert!(agg.group_by.is_empty(), "no group keys");
    }

    #[test]
    fn explicit_order_by_adds_no_implicit_group_sort() {
        // With an explicit ORDER BY, the implicit group sort must NOT fire: the existing
        // ORDER BY Sort sits OVER the Project (sorting the projected output), and the
        // Project's input is the Aggregate directly — no second (implicit) Sort under it.
        let cat = cat_t();
        let plan = plan_sql("SELECT a, count(*) FROM t GROUP BY a ORDER BY a", &cat).unwrap();
        match &plan.root {
            PlanNode::Sort { input, keys, .. } => {
                assert_eq!(keys.len(), 1, "the explicit ORDER BY key");
                // The explicit Sort wraps the Project; under the Project is the bare Aggregate.
                let under_project = project_input(input);
                expect_aggregate(under_project);
            }
            other => panic!("expected the explicit ORDER BY Sort at the root, got {other:?}"),
        }
    }

    #[test]
    fn window_path_has_no_implicit_group_sort() {
        // RESIDUAL GUARD: on the post-aggregate WINDOW path (`Aggregate -> Window -> Project`)
        // the implicit group-key sort is deliberately NOT inserted — the window's own ordering
        // governs output order there (see the residual comment in `compile_aggregate`). Pin the
        // shape `Project { Window { Aggregate } }` (no interposed Sort) so a future edit cannot
        // silently start (mis)ordering this path without failing here. This locks in the
        // documented limitation as an executable invariant, not just prose.
        let cat = cat_t();
        let plan = plan_sql("SELECT a, row_number() OVER () FROM t GROUP BY a", &cat).unwrap();
        match project_input(&plan.root) {
            PlanNode::Window(w) => {
                // The Window reads the Aggregate directly — no implicit Sort between them.
                expect_aggregate(w.input.as_ref());
            }
            other => {
                panic!(
                    "expected a Window under the Project (no implicit group Sort), got {other:?}"
                )
            }
        }
    }

    /**
     * `ordinal_suffix` feeds the GROUP BY out-of-range message ("<N>th GROUP BY term ...").
     * Real SQL rarely reaches a position past 2, so the higher branches are otherwise
     * unexercised; pin the whole rule (unit digit, minus the 11/12/13 teens exception) here.
     */
    #[test]
    fn ordinal_suffix_covers_units_and_the_teens() {
        // Unit digit 1/2/3 -> st/nd/rd; every other unit -> th.
        assert_eq!(ordinal_suffix(1), "st");
        assert_eq!(ordinal_suffix(2), "nd");
        assert_eq!(ordinal_suffix(3), "rd");
        for n in [4usize, 5, 6, 7, 8, 9, 10] {
            assert_eq!(ordinal_suffix(n), "th", "{n} takes th");
        }
        // The teens 11/12/13 are the exception: all th, never st/nd/rd.
        assert_eq!(ordinal_suffix(11), "th");
        assert_eq!(ordinal_suffix(12), "th");
        assert_eq!(ordinal_suffix(13), "th");
        // Past the teens the unit rule resumes; the hundreds teens (111/112/113) are th again.
        assert_eq!(ordinal_suffix(21), "st");
        assert_eq!(ordinal_suffix(22), "nd");
        assert_eq!(ordinal_suffix(23), "rd");
        assert_eq!(ordinal_suffix(101), "st");
        assert_eq!(ordinal_suffix(111), "th");
        assert_eq!(ordinal_suffix(112), "th");
        assert_eq!(ordinal_suffix(113), "th");
    }

    #[test]
    fn aggregate_only_in_window_over_filter_named_window_or_order_by_plans_as_aggregate() {
        let cat = cat_t();
        for sql in [
            "SELECT row_number() OVER (ORDER BY count(*)) FROM t",
            "SELECT row_number() OVER (PARTITION BY sum(a)) FROM t",
            "SELECT sum(1) FILTER (WHERE count(*) > 0) OVER () FROM t",
            "SELECT row_number() OVER w FROM t WINDOW w AS (ORDER BY count(*))",
            "SELECT 1 FROM t ORDER BY count(*)",
        ] {
            let plan = plan_sql(sql, &cat)
                .unwrap_or_else(|err| panic!("expected aggregate plan for `{sql}`, got {err}"));
            fn has_aggregate(node: &PlanNode) -> bool {
                match node {
                    PlanNode::Aggregate(_) => true,
                    PlanNode::Project { input, .. }
                    | PlanNode::Filter { input, .. }
                    | PlanNode::Sort { input, .. }
                    | PlanNode::Limit { input, .. }
                    | PlanNode::Distinct { input, .. } => has_aggregate(input),
                    PlanNode::DistinctOn(d) => has_aggregate(&d.input),
                    PlanNode::LimitBy(lb) => has_aggregate(&lb.input),
                    PlanNode::Fill(fill) => has_aggregate(&fill.input),
                    PlanNode::Unpivot(u) => has_aggregate(&u.input),
                    PlanNode::Window(window) => has_aggregate(&window.input),
                    _ => false,
                }
            }
            assert!(has_aggregate(&plan.root), "missing Aggregate in `{sql}`");
        }
    }

    #[test]
    fn grouping_sets_plan_layout_limit_and_ordered_agg() {
        let cat = cat_t();
        let plan = plan_sql(
            "SELECT a, b, grouping(a, b), group_concat(a ORDER BY b DESC) FROM t GROUP BY ROLLUP(a, b) WITH TOTALS",
            &cat,
        )
        .expect("plan rollup with totals and ordered agg");
        let PlanNode::Project { input, .. } = &plan.root else {
            panic!("expected Project");
        };
        let PlanNode::Aggregate(agg) = input.as_ref() else {
            panic!("expected Aggregate");
        };
        assert_eq!(agg.group_by.len(), 2);
        assert_eq!(agg.grouping_sets.len(), 3);
        assert_eq!(agg.totals_set_id, Some(2));
        assert!(agg.has_grouping_id());
        assert_eq!(agg.output_key_count(), 3);
        assert!(agg.group_types[0].is_nullable());
        assert!(agg.group_types[1].is_nullable());
        assert_eq!(agg.aggregates.len(), 1);
        assert_eq!(agg.aggregates[0].order_by.len(), 1);
        assert!(agg.aggregates[0].order_by[0].desc);

        // EXPLAIN prints grouping sets and with totals.
        let explain = plan_sql(
            "EXPLAIN SELECT a, b, grouping(a, b), group_concat(a ORDER BY b DESC) FROM t GROUP BY ROLLUP(a, b) WITH TOTALS",
            &cat,
        )
        .expect("explain rollup");
        let PlanNode::Explain { text, .. } = explain.root else {
            panic!("expected Explain");
        };
        assert!(text.contains("grouping sets: 3"), "{text}");
        assert!(text.contains("with totals"), "{text}");

        // 7-column CUBE expands to 128 > MAX_GROUPING_SETS (64) -> TooManyGroupingSets (1118).
        let err = plan_sql(
            "SELECT count(*) FROM (SELECT 1 c1, 2 c2, 3 c3, 4 c4, 5 c5, 6 c6, 7 c7) GROUP BY CUBE(c1, c2, c3, c4, c5, c6, c7)",
            &cat,
        )
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::TooManyGroupingSets);
    }

    #[test]
    fn fold_project_into_aggregate_preserves_fallible_projections() {
        let cat = TestCatalog::single(
            coordinator_types::DatabaseId::DEFAULT,
            vec![tdef(
                "m",
                vec![
                    col("i", "Int64"),
                    col("f", "Float64"),
                    col("s", "String"),
                    col("d", "Decimal(9, 2)"),
                    col("ts", "DateTime"),
                ],
            )],
        );

        let keeps_project = |sql: &str| {
            let plan = plan_sql(sql, &cat).unwrap_or_else(|e| panic!("plan `{sql}` failed: {e}"));
            let agg = expect_aggregate(project_input(&plan.root));
            matches!(agg.input.as_ref(), PlanNode::Project { .. })
        };

        // Fallible expressions must keep the inner Project so unused/filtered rows still fail.
        for sql in [
            "SELECT count() FROM (SELECT to_date(s) AS d FROM m)",
            "SELECT count() FROM (SELECT to_int64(f) AS n FROM m)",
            "SELECT count() FROM (SELECT i % -1 AS r FROM m)",
            "SELECT count() FROM (SELECT d + d AS sum_d FROM m)",
            "SELECT count() FROM (SELECT d = d AS eq_d FROM m)",
            "SELECT count() FROM (SELECT day_of_week(ts, 0, s) AS dow FROM m)",
        ] {
            assert!(
                keeps_project(sql),
                "fallible projection must not be folded away for `{sql}`"
            );
        }

        // Truly infallible expressions continue to fold into Aggregate.
        for sql in [
            "SELECT count() FROM (SELECT to_date(ts) AS d FROM m)",
            "SELECT count() FROM (SELECT to_int64(i) AS n FROM m)",
            "SELECT count() FROM (SELECT to_float64(i) AS n FROM m)",
            "SELECT count() FROM (SELECT i % 7 AS r FROM m)",
            "SELECT count() FROM (SELECT i + 1 AS p FROM m)",
            "SELECT count() FROM (SELECT day_of_week(ts) AS dow FROM m)",
        ] {
            assert!(
                !keeps_project(sql),
                "infallible projection should still fold for `{sql}`"
            );
        }
    }
}
