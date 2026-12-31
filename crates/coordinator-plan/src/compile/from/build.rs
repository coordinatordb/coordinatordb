/*!
 * Phase 2: lower resolved `FROM` join trees into [`PlanNode::Join`], [`PlanNode::LateralJoin`],
 * and leaf scan nodes, binding `ON` / `USING` / `NATURAL` join predicates.
 */

use std::sync::Arc;

use coordinator_catalog::Catalog;
use coordinator_expr::EvalExpr;
use coordinator_sql::{
    BinaryOp, Expr, FromClause, JoinConstraint, JoinKind, JoinOperator, JoinTree, TableOrSubquery,
};
use coordinator_types::{Error, ErrorCode, Result, Value};

use crate::bind::{Scope, Source, bind_condition, bind_expr};
use crate::plan::{Join, JoinStrategy, JoinType, LateralJoin, PlanNode};
use crate::plan_ctx::PlanCtx;

use super::join_strategy::{choose_join_strategy_for, rebase_columns};
use super::leaf::build_source_leaf;
use super::pushdown::push_where_into_join;
use super::resolve::{CorrelationOut, resolve_tree, table_width};

pub fn build_from(
    ctx: &mut PlanCtx,
    scope: &Scope,
    from: &Option<FromClause>,
    base_offset: usize,
    bound_where: Option<EvalExpr>,
) -> Result<(PlanNode, Option<EvalExpr>)> {
    let catalog = ctx.catalog;
    let Some(tree) = from else {
        return Ok((PlanNode::SingleRow, bound_where));
    };
    match tree {
        // A parenthesized whole FROM uses the full scope and its absolute registers,
        // including any correlation prefix. Only a parenthesized operand of a larger
        // join needs the local register space handled by `build_subjoin`.
        JoinTree::Table(TableOrSubquery::Join(jt)) => {
            debug_assert_eq!(
                scope.sources.first().map(|s| s.base()),
                Some(base_offset),
                "resolve_from placed the first source at base_offset"
            );
            let mut next = 0usize;
            let (mut node, _width) = build_join(ctx, scope, catalog, jt, base_offset, &mut next)?;
            debug_assert_eq!(next, scope.sources.len(), "every source is consumed once");
            // Push WHERE conjuncts into the join tree (comma/inner joins only); the
            // leftover is the residual top `Filter`. A no-op for outer / sub-join shapes.
            let residual =
                push_where_into_join(ctx, &mut node, base_offset, bound_where, scope.sources)?;
            Ok((node, residual))
        }

        // A single leaf may consume access predicates and return the residual. A
        // derived table is inlined and a pass-through projection accepts the predicate.
        JoinTree::Table(tos) => {
            let src = scope
                .sources
                .first()
                .ok_or_else(|| Error::internal("single-table FROM produced no source"))?;
            build_source_leaf(ctx, scope, catalog, tos, src, base_offset, bound_where)
        }
        // Build the join tree, then place eligible WHERE terms at the earliest
        // inner/comma join that can evaluate them.
        JoinTree::Join { .. } => {
            debug_assert_eq!(
                scope.sources.first().map(|s| s.base()),
                Some(base_offset),
                "resolve_from placed the first source at base_offset"
            );
            let mut next = 0usize;
            let (mut node, _width) = build_join(ctx, scope, catalog, tree, base_offset, &mut next)?;
            debug_assert_eq!(next, scope.sources.len(), "every source is consumed once");
            // Push WHERE conjuncts into the join tree (comma/inner joins only); the
            // leftover is the residual top `Filter`. A no-op for outer / sub-join shapes.
            let residual =
                push_where_into_join(ctx, &mut node, base_offset, bound_where, scope.sources)?;
            Ok((node, residual))
        }
    }
}

fn build_join(
    ctx: &mut PlanCtx,
    scope: &Scope,
    catalog: &dyn Catalog,
    tree: &JoinTree,
    base_offset: usize,
    next: &mut usize,
) -> Result<(PlanNode, usize)> {
    match tree {
        // The left-spine leaf. It is always at the running base (leftmost of its spine),
        // so a left-position sub-join's 0-based local space coincides with its absolute
        // base — [`build_operand`] handles both a plain table and a parenthesized join.
        JoinTree::Table(tos) => build_operand(ctx, scope, catalog, tos, base_offset, next),
        JoinTree::Join {
            left,
            op,
            right,
            constraint,
        } => {
            let left_start = *next;
            let (left_node, left_width) = build_join(ctx, scope, catalog, left, base_offset, next)?;
            let right_start = *next;
            let join_type = join_type_of(op.kind);

            // A `LATERAL` right leaf compiles to `PlanNode::LateralJoin` so the executor
            // evaluates the correlated subquery or dynamic table function per left row.
            if !matches!(right, TableOrSubquery::Join(_))
                && let Some(compiled) = source_at(scope, right_start)?.lateral_compiled()
            {
                if !matches!(
                    join_type,
                    JoinType::Cross | JoinType::Inner | JoinType::Left
                ) {
                    return Err(Error::new(
                        ErrorCode::InvalidDefinition,
                        "Correlated subquery in FROM is only supported on CROSS, INNER, LEFT, or comma joins",
                    ));
                }
                let right_src = source_at(scope, right_start)?;
                *next += 1;
                let right_width = table_width(right_src);
                let left_sources = &scope.sources[left_start..right_start];
                let right_sources = &scope.sources[right_start..=right_start];
                let on = build_on(
                    ctx,
                    scope,
                    op,
                    constraint.as_ref(),
                    left_sources,
                    right_sources,
                )?;
                let right_fill = if matches!(op.kind, JoinKind::Left) {
                    outer_fill(right_sources)
                } else {
                    Vec::new()
                };
                let node = PlanNode::LateralJoin(Box::new(LateralJoin {
                    left: left_node,
                    left_width,
                    right: compiled.right.clone(),
                    right_width,
                    right_types: compiled.right_types.clone(),
                    join_type,
                    on,
                    right_fill,
                    correlated_cols: compiled.correlated_cols.clone(),
                    deterministic: compiled.deterministic,
                }));
                return Ok((node, left_width + right_width));
            }

            // Build the RIGHT operand (a single leaf, or a whole parenthesized sub-join),
            // its bound `on`, and its physical strategy. `next` enters at the right
            // operand's first source and leaves past its last, so the running cursor —
            // and the `left_sources`/`right_sources` slices [`build_right`] cuts from the
            // full scope — stay correct.
            let (right_node, right_width, on, strategy) = build_right(
                ctx,
                scope,
                catalog,
                right,
                op,
                constraint.as_ref(),
                &join_type,
                base_offset,
                left_start,
                left_width,
                next,
            )?;
            let (fill_left, fill_right) = match op.kind {
                JoinKind::Left | JoinKind::AsofLeft => (false, true),
                JoinKind::Right | JoinKind::RightAnti => (true, false),
                JoinKind::Full => (true, true),
                JoinKind::Comma
                | JoinKind::Inner
                | JoinKind::Cross
                | JoinKind::Semi
                | JoinKind::RightSemi
                | JoinKind::Asof => (false, false),
                JoinKind::Anti => (false, true),
            };
            let left_fill = if fill_left {
                outer_fill(&scope.sources[left_start..right_start])
            } else {
                Vec::new()
            };
            let right_fill = if fill_right {
                outer_fill(&scope.sources[right_start..*next])
            } else {
                Vec::new()
            };
            debug_assert!(left_fill.is_empty() || left_fill.len() == left_width);
            debug_assert!(right_fill.is_empty() || right_fill.len() == right_width);
            let node = PlanNode::Join(Join {
                left: Box::new(left_node),
                left_width,
                right: Box::new(right_node),
                right_width,
                join_type,
                on,
                strategy,
                left_fill,
                right_fill,
                runtime_filters: Vec::new(),
            });
            Ok((node, left_width + right_width))
        }
    }
}

/**
 * The values an outer join gives the registers of `sources` (one side of the join, in
 * register order) when that side has no matching row: NULL where the register's type
 * made `Nullable` holds NULL, else that type's default (`[]` for an `Array`, a tuple of
 * defaults for a `Tuple`), as the engine fills the missing side under
 * `join_use_nulls = 1`.
 *
 * # Returns
 *
 * One value per register, `sum(source.width())` in all.
 */
fn outer_fill(sources: &[Source]) -> Vec<Value> {
    sources
        .iter()
        .flat_map(|s| s.register_types())
        .map(|ty| ty.make_nullable().default_value())
        .collect()
}

fn build_operand(
    ctx: &mut PlanCtx,
    scope: &Scope,
    catalog: &dyn Catalog,
    tos: &TableOrSubquery,
    base_offset: usize,
    next: &mut usize,
) -> Result<(PlanNode, usize)> {
    match tos {
        TableOrSubquery::Join(jt) => build_subjoin(ctx, scope, catalog, jt, base_offset, next),
        _ => {
            let src = source_at(scope, *next)?;
            *next += 1;
            let (node, residual) =
                build_source_leaf(ctx, scope, catalog, tos, src, base_offset, None)?;
            let node = match residual {
                Some(predicate) => PlanNode::Filter {
                    input: Box::new(node),
                    predicate,
                },
                None => node,
            };
            Ok((node, table_width(src)))
        }
    }
}

fn build_subjoin(
    ctx: &mut PlanCtx,
    scope: &Scope,
    catalog: &dyn Catalog,
    jt: &JoinTree,
    base_offset: usize,
    next: &mut usize,
) -> Result<(PlanNode, usize)> {
    if base_offset != 0 {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "a correlated subquery whose FROM contains a parenthesized join \
             is not yet supported",
        ));
    }
    // Phase 1 (local): RE-RESOLVE the sub-join's sources at base 0 (rather than slicing +
    // rebasing the outer scope's already-resolved copies). The re-walk is the simpler,
    // lower-risk way to get a 0-based local layout; it is cold plan-time work bounded by
    // FROM-nesting depth and never double-compiles a derived table (compilation happens
    // only at build_join leaves, each reached once — this is schema-only). The fresh scope
    // has no parent because this path accepts only base zero; correlated operands
    // are rejected above rather than resolving against incompatible outer registers.
    let mut local = PlanCtx::with_access(
        ctx.registry,
        catalog,
        Arc::clone(&ctx.input_resources),
        ctx.access,
    );
    local.insert_source = ctx.insert_source;
    local.schema_seed = ctx.schema_seed;
    local.schema_only = true;
    let mut sources = Vec::new();
    let mut coalesced = Vec::new();
    let width = resolve_tree(
        catalog,
        &mut Some(&mut local),
        jt,
        0,
        scope.parent,
        CorrelationOut::default(),
        &mut sources,
        &mut coalesced,
    )?;
    let source_count = sources.len();
    let outer = scope
        .sources
        .get(*next..*next + source_count)
        .ok_or_else(|| Error::internal("a sub-join covers more sources than its FROM resolved"))?;
    for (local, compiled) in sources.iter_mut().zip(outer) {
        local.adopt_compiled(compiled);
    }
    let local_scope = Scope {
        sources: sources.as_slice(),
        coalesced: coalesced.as_slice(),
        parent: None,
        grouping: None,
        saw_correlated: None,
        correlated_cols: None,
        nondeterministic: None,
        windowing: None,
        set_returning: None,
        udf_frame: None,
    };

    let mut local_next = 0usize;
    let (node, built) = build_join(ctx, &local_scope, catalog, jt, 0, &mut local_next)?;
    debug_assert_eq!(local_next, source_count, "sub-join sources consumed once");
    debug_assert_eq!(built, width, "sub-join Phase-1 and Phase-2 widths agree");
    *next += source_count;
    Ok((node, width))
}

#[allow(clippy::too_many_arguments)]
fn build_right(
    ctx: &mut PlanCtx,
    scope: &Scope,
    catalog: &dyn Catalog,
    right: &TableOrSubquery,
    op: &JoinOperator,
    constraint: Option<&JoinConstraint>,
    join_type: &JoinType,
    base_offset: usize,
    left_start: usize,
    left_width: usize,
    next: &mut usize,
) -> Result<(PlanNode, usize, Option<EvalExpr>, JoinStrategy)> {
    let right_start = *next;
    match right {
        TableOrSubquery::Join(jt) => {
            let (right_node, right_width) =
                build_subjoin(ctx, scope, catalog, jt, base_offset, next)?;
            // `left_sources` is everything this join node covers before its right operand;
            // `right_sources` is the whole sub-join's span. USING/NATURAL resolve names on
            // each side within these slices; the `on` binds against the absolute scope.
            let left_sources = &scope.sources[left_start..right_start];
            let right_sources = &scope.sources[right_start..*next];
            // Cross-check the two register spaces agree: the sub-join's own combined width
            // (from build_subjoin's base-0 re-resolve) MUST equal the width of the outer
            // scope span it consumed here. They can only diverge if source-schema
            // resolution ever became context-sensitive — fail loud at that cause rather
            // than letting a mis-sized right operand read off-by-`left_width` registers.
            debug_assert_eq!(
                right_sources.iter().map(|s| table_width(s)).sum::<usize>(),
                right_width,
                "parenthesized sub-join width matches the outer sources it spans",
            );
            let on = build_on(ctx, scope, op, constraint, left_sources, right_sources)?;
            // Hash joins consume exact equality keys; ASOF consumes eq keys + one inequality.
            let (strategy, on) =
                choose_join_strategy_for(join_type, on, base_offset, left_width, right_width)?;
            Ok((right_node, right_width, on, strategy))
        }
        _ => {
            let right_idx = right_start;
            let right_src = source_at(scope, right_idx)?;
            *next += 1;
            let right_width = table_width(right_src);

            // The left sources are everything this join node covers before its right leaf;
            // the right side is that single leaf. USING/NATURAL resolve names on each side
            // within these slices (an unqualified name may live in several tables of the
            // whole scope, so a side-scoped lookup disambiguates it).
            let left_sources = &scope.sources[left_start..right_idx];
            let right_sources = &scope.sources[right_idx..=right_idx];
            let on = build_on(ctx, scope, op, constraint, left_sources, right_sources)?;

            // Build the right leaf and choose its strategy. Hash joins keep only the
            // residual after exact equality keys; nested loops evaluate the full ON.
            let (right_node, strategy, on) = choose_right_and_strategy(
                ctx,
                scope,
                catalog,
                right,
                right_src,
                join_type,
                on,
                base_offset,
                left_width,
                right_width,
            )?;
            Ok((right_node, right_width, on, strategy))
        }
    }
}

// ---------------------------------------------------------------------------

// Hash join selection preserves every matching pair. Only plain equalities whose
// operands convert exactly to one key type become hash keys; other terms stay in the
// residual and are evaluated per matched pair. Without usable keys, nested loops
// evaluate the full predicate. Hash joins generate unmatched outer rows themselves.
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
fn choose_right_and_strategy(
    ctx: &mut PlanCtx,
    scope: &Scope,
    catalog: &dyn Catalog,
    tos: &TableOrSubquery,
    right_src: &Source,
    join_type: &JoinType,
    on: Option<EvalExpr>,
    base_offset: usize,
    left_width: usize,
    right_width: usize,
) -> Result<(PlanNode, JoinStrategy, Option<EvalExpr>)> {
    let (right, residual) =
        build_source_leaf(ctx, scope, catalog, tos, right_src, base_offset, None)?;
    let right = match residual {
        Some(mut predicate) => {
            if right_src.base() > 0 {
                rebase_columns(&mut predicate, right_src.base());
            }
            PlanNode::Filter {
                input: Box::new(right),
                predicate,
            }
        }
        None => right,
    };
    let (strategy, on) =
        choose_join_strategy_for(join_type, on, base_offset, left_width, right_width)?;
    Ok((right, strategy, on))
}

/**
 * The `on` predicate for one join, bound against the combined `left ++ right` row:
 *
 * * `ON expr` → the bound expression.
 * * `USING (cols)` → an `AND`-chain of `left.col = right.col` per column name.
 * * `NATURAL` (no explicit constraint) → `USING` over the column names common to both
 *   sides (empty ⇒ a plain cross product).
 * * a comma / `CROSS` / bare `JOIN` with no constraint → `None`.
 *
 * This builds ONLY the row-filtering equality. The column COALESCING a `USING`/`NATURAL`
 * join also implies — the shared column appearing once in the output, a bare reference
 * resolving to `COALESCE(left, right)`, and the right copy dropped from `*` — is a
 * separate concern handled elsewhere: [`collect_coalesced`] records the shared left/right
 * register pairs in Phase 1, and `scope.rs`'s coalesced-aware resolvers
 * (`resolve_column_expr` / `resolve_unqualified` / `expand_star`) apply them. Splitting
 * the two keeps this equality a plain table-qualified `Column = Column` (so a hash/index
 * join key is preserved) while a bare shared name still coalesces.
 *
 * # Errors
 *
 * * `SYNTAX_ERROR` - a NATURAL join also carries ON/USING.
 * * `UNKNOWN_COLUMN` - a `USING` column is missing from one side (see [`build_using`]).
 * * Binder errors on the `ON` expression propagate unchanged.
 */
fn build_on(
    ctx: &mut PlanCtx,
    scope: &Scope,
    op: &JoinOperator,
    constraint: Option<&JoinConstraint>,
    left_sources: &[Source],
    right_sources: &[Source],
) -> Result<Option<EvalExpr>> {
    if op.natural {
        // A NATURAL join may not also carry an explicit ON/USING (the grammar rejects
        // it; guard here so a malformed tree is a loud error, not a silent drop).
        if constraint.is_some() {
            return Err(Error::new(
                ErrorCode::SyntaxError,
                "a NATURAL join may not have an ON or USING clause",
            ));
        }
        let names = natural_columns(left_sources, right_sources);
        return build_using(ctx, scope, &names, left_sources, right_sources, false);
    }
    match constraint {
        Some(JoinConstraint::On(expr)) => Ok(Some(bind_condition(scope, ctx, expr, "ON")?)),
        Some(JoinConstraint::Using(cols)) => build_using(
            ctx,
            scope,
            cols,
            left_sources,
            right_sources,
            matches!(op.kind, JoinKind::Asof | JoinKind::AsofLeft),
        ),
        None => Ok(None),
    }
}

fn build_using(
    ctx: &mut PlanCtx,
    scope: &Scope,
    cols: &[String],
    left_sources: &[Source],
    right_sources: &[Source],
    asof: bool,
) -> Result<Option<EvalExpr>> {
    let mut acc: Option<EvalExpr> = None;
    for (i, name) in cols.iter().enumerate() {
        let left_tab = source_containing(left_sources, name).ok_or_else(|| missing_using(name))?;
        let right_tab =
            source_containing(right_sources, name).ok_or_else(|| missing_using(name))?;
        let bin_op = if asof && i + 1 == cols.len() {
            BinaryOp::Ge
        } else {
            BinaryOp::Eq
        };
        let eq_ast = Expr::Binary {
            op: bin_op,
            left: Box::new(column_ast(left_tab, name)),
            right: Box::new(column_ast(right_tab, name)),
        };
        let eq = bind_expr(scope, ctx, &eq_ast)?;
        acc = Some(match acc {
            Some(prev) => EvalExpr::And(Box::new(prev), Box::new(eq)),
            None => eq,
        });
    }
    Ok(acc)
}

pub(super) fn natural_columns(left_sources: &[Source], right_sources: &[Source]) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    for lsrc in left_sources {
        for lname in lsrc.column_names() {
            let already = names.iter().any(|n| n.eq_ignore_ascii_case(lname));
            if !already && source_containing(right_sources, lname).is_some() {
                names.push(lname.to_string());
            }
        }
    }
    names
}

/**
 * The exposed name of the first source in `sources` that declares a column named
 * `name` (case-insensitive), or `None` if none does.
 */
fn source_containing<'s>(sources: &'s [Source], name: &str) -> Option<&'s str> {
    sources
        .iter()
        .find(|s| s.has_column(name))
        .map(|s| s.exposed_name())
}

/**
 * A table-qualified column reference AST (`table.name`), used to build `USING`
 * equalities that bind unambiguously through the scope.
 */
fn column_ast(table: &str, name: &str) -> Expr {
    Expr::Column {
        schema: None,
        table: Some(table.to_string()),
        name: name.to_string(),
    }
}

pub(super) fn missing_using(name: &str) -> Error {
    Error::new(
        ErrorCode::UnknownColumn,
        format!("cannot join using column {name} - column not present in both tables"),
    )
}

/** Map the parsed [`JoinKind`] to the plan's [`JoinType`]. A comma join is a cross join. */
fn join_type_of(kind: JoinKind) -> JoinType {
    match kind {
        JoinKind::Inner => JoinType::Inner,
        JoinKind::Left => JoinType::Left,
        JoinKind::Right => JoinType::Right,
        JoinKind::Full => JoinType::Full,
        JoinKind::Cross => JoinType::Cross,
        JoinKind::Semi => JoinType::Semi,
        JoinKind::Anti => JoinType::Anti,
        JoinKind::RightSemi => JoinType::RightSemi,
        JoinKind::RightAnti => JoinType::RightAnti,
        JoinKind::Asof => JoinType::Asof,
        JoinKind::AsofLeft => JoinType::AsofLeft,
        JoinKind::Comma => JoinType::Cross,
    }
}

/**
 * A source by index, with a loud internal error if the tree walk and the resolved
 * source list ever disagree (they are produced from the same tree, so this cannot
 * fire in practice — it turns a would-be panic into a diagnosable error).
 *
 * # Errors
 *
 * * `INTERNAL_ERROR` - `idx` is past the end of `scope.sources`.
 */
fn source_at<'a>(scope: &Scope<'a>, idx: usize) -> Result<&'a Source<'a>> {
    scope
        .sources
        .get(idx)
        .ok_or_else(|| Error::internal("join tree references a missing source"))
}
