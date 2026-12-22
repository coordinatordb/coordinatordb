use coordinator_catalog::{
    Catalog, DictionaryDef, TableDef, UserFunctionDef, UserFunctionKind, UserFunctionParam,
};
use std::cell::{Cell, RefCell};
use std::sync::Arc;

use coordinator_expr::EvalExpr;
use coordinator_functions::{
    BoundTableFunction, TableFunctionArgument, TableFunctionArgumentKind, TableFunctionColumn,
    TableFunctionSourceSpec,
};
use coordinator_sql::{
    BinaryOp, Distinct, Expr, FromClause, FunctionArgs, GroupByModifiers, GroupingElement,
    JoinConstraint, JoinKind, JoinOperator, JoinTree, Literal, NumberLiteral, NumberValue,
    PivotSpec, QualifiedName, ResultColumn, SampleSize, Select, SelectBody, SelectCore,
    StarModifiers, TableFunctionArg, TableOrSubquery, UnpivotSpec, format_expr,
};
use coordinator_types::{
    CastMode, Caster, Collation, ComparisonOp, DataType, DatabaseId, Error, ErrorCode, Regex,
    Result, SupertypeMode, Value, least_supertype,
};

use crate::access::{SeqScan, SortingKeyScan, SystemTableScan, TableFunctionScan};
use crate::access_path::{
    add_system_keys, conjuncts_of, expand_betweens, plan_table_access, sorting_key_access,
    sorting_key_terms, takes_sorting_key_scan,
};
use crate::bind::scope::{LateralCompiled, SynthCol};
use crate::bind::{
    Coalesced, ResolvedColumn, Scope, Source, bind_condition, bind_expr, bind_typed,
};
use crate::colname::output_column_name;
use crate::plan::{
    CtePlan, Join, JoinStrategy, JoinType, LateralJoin, LateralRight, LateralTableArg, PlanNode,
    SetOp, SetOpKind, Unpivot, UnpivotItem,
};
use crate::plan_ctx::PlanCtx;

fn table_width(source: &Source) -> usize {
    source.width()
}

// ---------------------------------------------------------------------------
// Phase 1: resolve the FROM tree into the visible sources.
// ---------------------------------------------------------------------------

/** Correlation collectors threaded from an enclosing correlated or `LATERAL` query into `FROM`. */
#[derive(Clone, Copy, Default)]
pub(crate) struct CorrelationOut<'a> {
    pub saw_correlated: Option<&'a Cell<bool>>,
    pub correlated_cols: Option<&'a RefCell<Vec<usize>>>,
    pub nondet: Option<&'a Cell<bool>>,
}

pub fn resolve_from<'a>(
    catalog: &'a dyn Catalog,
    from: &Option<FromClause>,
    base_offset: usize,
    ctx: Option<&mut PlanCtx>,
) -> Result<(Vec<Source<'a>>, Vec<Coalesced>)> {
    resolve_from_scoped(
        catalog,
        from,
        base_offset,
        ctx,
        None,
        CorrelationOut::default(),
    )
}

pub(crate) fn resolve_from_scoped<'a>(
    catalog: &'a dyn Catalog,
    from: &Option<FromClause>,
    base_offset: usize,
    mut ctx: Option<&mut PlanCtx>,
    parent: Option<&Scope>,
    corr: CorrelationOut<'_>,
) -> Result<(Vec<Source<'a>>, Vec<Coalesced>)> {
    let mut sources = Vec::new();
    let mut coalesced = Vec::new();
    if let Some(tree) = from {
        resolve_tree(
            catalog,
            &mut ctx,
            tree,
            base_offset,
            parent,
            corr,
            &mut sources,
            &mut coalesced,
        )?;
    }
    Ok((sources, coalesced))
}

fn is_lateral_source(tos: &TableOrSubquery) -> bool {
    matches!(
        tos,
        TableOrSubquery::Subquery { lateral: true, .. }
            | TableOrSubquery::TableFunction { lateral: true, .. }
    )
}

/** Whether outer joins fill their non-preserved side with NULLs and type defaults. */
const JOIN_FILL_NULLS: bool = true;

#[allow(clippy::too_many_arguments)]
fn resolve_tree<'a>(
    catalog: &'a dyn Catalog,
    ctx: &mut Option<&mut PlanCtx>,
    tree: &JoinTree,
    base_offset: usize,
    parent: Option<&Scope>,
    corr: CorrelationOut<'_>,
    sources: &mut Vec<Source<'a>>,
    coalesced: &mut Vec<Coalesced>,
) -> Result<usize> {
    match tree {
        JoinTree::Table(tos) => resolve_leaf(
            catalog,
            ctx,
            tos,
            base_offset,
            parent,
            corr,
            sources,
            coalesced,
        ),

        // a parenthesized sub-join contributing MULTIPLE sources ([`resolve_leaf`]) —
        JoinTree::Join {
            left,
            op,
            right,
            constraint,
        } => {
            let left_start = sources.len();
            let left_width = resolve_tree(
                catalog,
                ctx,
                left,
                base_offset,
                parent,
                corr,
                sources,
                coalesced,
            )?;
            let right_start = sources.len();
            if is_lateral_source(right)
                && (op.natural
                    || !matches!(
                        op.kind,
                        JoinKind::Comma | JoinKind::Cross | JoinKind::Inner | JoinKind::Left
                    ))
            {
                return Err(Error::new(
                    ErrorCode::InvalidDefinition,
                    "LATERAL is only supported on CROSS, INNER, LEFT, or comma joins",
                ));
            }
            let right_width = resolve_leaf(
                catalog,
                ctx,
                right,
                base_offset + left_width,
                parent,
                corr,
                sources,
                coalesced,
            )?;
            // Record shared names for USING/NATURAL lookup and star expansion. Each
            // slice covers the complete operand, including a parenthesized sub-join.
            // Phase 2 builds the corresponding row-filtering equality.
            collect_coalesced(
                op,
                constraint.as_ref(),
                &sources[left_start..right_start],
                &sources[right_start..],
                coalesced,
            )?;
            // An outer join NULL-extends its non-preserved side under JOIN_FILL_NULLS:
            // a reference to one of its columns is `Nullable`. Marked after the USING key
            // types above, which are the copies' types before this join extends them.
            let (left_extended, right_extended) = match op.kind {
                JoinKind::Left | JoinKind::AsofLeft => (false, JOIN_FILL_NULLS),
                JoinKind::Right | JoinKind::RightAnti => (JOIN_FILL_NULLS, false),
                JoinKind::Full => (JOIN_FILL_NULLS, JOIN_FILL_NULLS),
                JoinKind::Anti => (false, JOIN_FILL_NULLS),
                JoinKind::Comma
                | JoinKind::Inner
                | JoinKind::Cross
                | JoinKind::Semi
                | JoinKind::RightSemi
                | JoinKind::Asof => (false, false),
            };
            let (left_side, right_side) =
                sources[left_start..].split_at_mut(right_start - left_start);
            for (extended, side) in [(left_extended, left_side), (right_extended, right_side)] {
                if extended {
                    side.iter_mut().for_each(Source::mark_null_extended);
                }
            }
            Ok(left_width + right_width)
        }
    }
}

/**
 * Resolve one FROM leaf (a `table-or-subquery`) at register offset `base`, appending its
 * source or sources ([`Source`]) and any USING/NATURAL [`Coalesced`] columns, and returning
 * the combined register width it contributes (so the enclosing join places later sources
 * after it):
 *
 * * a plain base/derived table (or CTE/view) → one [`Source`] (via [`resolve_table`]);
 * * a **parenthesized join** `( join-clause )` → the WHOLE sub-join, recursing into
 *   [`resolve_tree`] so each of its sources lands at the same running left-to-right base
 *   (`base +` the width so far) the flat case would give, and its own NATURAL/USING
 *   coalesced columns are collected too.
 *
 * A parenthesization only re-shapes the join tree; it never changes this flat register
 * order (see [`resolve_tree`]).
 *
 * # Errors
 *
 * Same as [`resolve_from`].
 */
#[allow(clippy::too_many_arguments)]
fn resolve_leaf<'a>(
    catalog: &'a dyn Catalog,
    ctx: &mut Option<&mut PlanCtx>,
    tos: &TableOrSubquery,
    base_offset: usize,
    parent: Option<&Scope>,
    corr: CorrelationOut<'_>,
    sources: &mut Vec<Source<'a>>,
    coalesced: &mut Vec<Coalesced>,
) -> Result<usize> {
    match tos {
        TableOrSubquery::Join(jt) => resolve_tree(
            catalog,
            ctx,
            jt,
            base_offset,
            parent,
            corr,
            sources,
            coalesced,
        ),
        TableOrSubquery::Subquery {
            select,
            alias,
            column_aliases,
            lateral: true,
        } => {
            let src = resolve_lateral_subquery(
                catalog,
                ctx,
                select,
                alias.as_deref(),
                column_aliases,
                base_offset,
                parent,
                corr,
                sources,
                coalesced,
            )?;
            let width = table_width(&src);
            sources.push(src);
            Ok(width)
        }
        TableOrSubquery::Subquery {
            select,
            alias,
            column_aliases,
            lateral: false,
        } if parent.is_some() && ctx.as_deref().is_some_and(|c| !c.schema_only) => {
            // A derived table inside a `LATERAL` or correlated subquery can reference
            // columns from `parent` (strictly outer scopes, not left siblings in the
            // same FROM). Compile against `parent` first; if no outer column is used,
            // fall back to the normal uncorrelated `CtePlan::Materialized` path.
            if let Some(src) = resolve_correlated_derived(
                ctx.as_deref_mut().expect("checked Some"),
                select,
                alias.as_deref(),
                column_aliases,
                base_offset,
                parent.expect("checked Some"),
                corr,
            )? {
                let width = table_width(&src);
                sources.push(src);
                return Ok(width);
            }
            let src = resolve_table(catalog, ctx, tos, base_offset)?;
            let width = table_width(&src);
            sources.push(src);
            Ok(width)
        }
        TableOrSubquery::TableFunction {
            name,
            args,
            alias,
            lateral: true,
        } => {
            let src = resolve_lateral_table_function(
                catalog,
                ctx,
                name,
                args,
                alias.as_deref(),
                base_offset,
                parent,
                sources,
                coalesced,
            )?;
            let width = table_width(&src);
            sources.push(src);
            Ok(width)
        }
        _ => {
            let src = resolve_table(catalog, ctx, tos, base_offset)?;
            let width = table_width(&src);
            sources.push(src);
            Ok(width)
        }
    }
}

/**
 * Record the [`Coalesced`] entries for a USING / NATURAL join: one per shared column,
 * pairing the left side's register with the right side's, with the LEFT column's
 * collation (the coalesced value is `COALESCE(left, right)`, left-preferred).
 * Its key type is the least supertype of the two copies' types (the left one being the
 * previous step's key type in a chain), and the unqualified column's type is that key
 * type, made `Nullable` for a FULL join — the engine's USING rule under
 * `join_use_nulls = 1`. No common type is a lazy `NO_COMMON_TYPE`.
 * The shared names are the explicit `USING (cols)` list, or — for NATURAL — every name
 * common to both sides ([`natural_columns`]); an explicit `ON` (or no constraint)
 * coalesces nothing. A `USING` name absent from a side is left for Phase 2's
 * [`build_using`] to report as a loud error, so a non-shared name is simply skipped.
 *
 * `right_sources` is a SLICE, not a single source: the right operand of a join can be a
 * parenthesized sub-join contributing several sources, and a shared column is matched
 * against the first one that declares it (the join-side counterpart of an unqualified
 * lookup). A plain right leaf is just a one-element slice.
 *
 * # Errors
 *
 * `NO_COMMON_TYPE` when the two copies of a shared column have incompatible types.
 */
fn collect_coalesced(
    op: &JoinOperator,
    constraint: Option<&JoinConstraint>,
    left_sources: &[Source],
    right_sources: &[Source],
    coalesced: &mut Vec<Coalesced>,
) -> Result<()> {
    let names = if op.natural {
        natural_columns(left_sources, right_sources)
    } else if let Some(JoinConstraint::Using(cols)) = constraint {
        cols.clone()
    } else {
        return Ok(());
    };
    for name in &names {
        let (Some(left), Some(right)) = (
            column_in_sources(left_sources, name)?,
            column_in_sources(right_sources, name)?,
        ) else {
            continue;
        };
        let left_type = coalesced
            .iter()
            .rev()
            .find(|c| c.left == left.reg && c.name.eq_ignore_ascii_case(name))
            .map_or(left.data_type, |c| c.key_type.clone());
        let key_type = least_supertype(&[left_type, right.data_type], SupertypeMode::Strict)?;
        let data_type = match op.kind {
            JoinKind::Full => key_type.make_nullable(),
            _ => key_type.clone(),
        };
        let collation = crate::bind::scope::combine_collations(left.collation, right.collation)?;
        coalesced.push(Coalesced {
            name: name.clone(),
            left: left.reg,
            right: right.reg,
            collation,
            data_type,
            key_type,
        });
    }
    Ok(())
}

/**
 * The first source in `sources` that resolves the real column `name`, as a
 * [`ResolvedColumn`] (register + collation + type), or `None` if none declares it.
 * The join-side counterpart of the scope's unqualified lookup, used to capture each
 * side's copy of a shared USING/NATURAL column when building [`Coalesced`] entries.
 *
 * # Errors
 *
 * Propagates source-column lookup errors.
 */
fn column_in_sources(sources: &[Source], name: &str) -> Result<Option<ResolvedColumn>> {
    for src in sources {
        if let Some(rc) = src.column(name)? {
            return Ok(Some(rc));
        }
    }
    Ok(None)
}

fn resolve_table<'a>(
    catalog: &'a dyn Catalog,
    ctx: &mut Option<&mut PlanCtx>,
    tos: &TableOrSubquery,
    base: usize,
) -> Result<Source<'a>> {
    match tos {
        TableOrSubquery::Table {
            name,
            alias,
            sample,
        } => {
            // A common table expression from an enclosing `WITH` shadows a base table of
            // the same name and is matched ONLY by an unqualified reference (a
            // schema-qualified `db.name` is always a real table). It resolves to a
            // derived source carrying the CTE's synthetic schema; its access leaf (a
            // `CteScan`, or a `RecursiveScan` inside the recursive step) is emitted in
            // Phase 2 by [`build_source_leaf`] from the SAME CTE-scope entry, so both
            // phases agree on the width and the pre-registered id.
            if name.schema.is_none()
                && let Some(cte) = crate::compile::cte::lookup_cte(&name.name)
            {
                if sample.is_some() {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "SAMPLE is only supported on base tables with SAMPLE BY",
                    ));
                }
                if let crate::compile::cte::CteLeaf::Forbidden(op) = cte.leaf {
                    return Err(crate::compile::cte::recursive_operator_error(
                        &name.name, op,
                    ));
                }
                let exposed_name = alias.clone().unwrap_or_else(|| name.name.clone());
                return Ok(Source::derived(exposed_name, cte.columns, base));
            }
            let explicit_system = name.schema.as_deref() == Some(coordinator_system::DATABASE);
            let current_system = name.schema.is_none()
                && catalog.current_database() == DatabaseId::SYSTEM
                && catalog.owner_db(&name.name)? != Some(DatabaseId::TEMPORARY);
            if (explicit_system || current_system)
                && let Some(id) = coordinator_system::lookup(&name.name)
            {
                if sample.is_some() {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "SAMPLE is only supported on base tables with SAMPLE BY",
                    ));
                }
                if let Some(ctx) = ctx.as_deref() {
                    ctx.access
                        .check_table(coordinator_system::DATABASE, &name.name)?;
                }
                let exposed_name = alias.clone().unwrap_or_else(|| name.name.clone());
                return Ok(Source::system(exposed_name, id, base));
            }
            // Resolve the database before fetching its definition. Unqualified names
            // prefer session temporary objects, then the current database. Keep the
            // resolved identity on the source so execution opens the same table.
            let Some(db) = resolve_ref_db(catalog, name)? else {
                return Err(Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {}", qualified_table_name(name)),
                ));
            };
            if let Some(table) = catalog.table_in(db, &name.name)? {
                if let Some(ctx) = ctx.as_deref() {
                    check_table(ctx, db, table)?;
                }
                let exposed_name = alias.clone().unwrap_or_else(|| name.name.clone());
                if let Some(ctx) = ctx.as_deref_mut()
                    && !ctx.schema_only
                    && let Some(ov) = ctx.inserted_batch_override.as_mut()
                    && !ov.consumed
                    && ov.table_uuid == table.storage.table_id
                {
                    ov.consumed = true;
                    let batch_id = ov.batch_id;
                    let types = ov.types.clone();
                    let columns: Vec<SynthCol> = table
                        .columns
                        .iter()
                        .map(|c| {
                            let collation = match &c.collation {
                                Some(locale) => coordinator_collation::intern(locale)?,
                                None => Collation::Binary,
                            };
                            Ok(SynthCol {
                                name: c.name.clone(),
                                collation,
                                data_type: c.data_type.clone(),
                                hidden: false,
                                register: None,
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let id = ctx.ctes.len();
                    ctx.ctes.push(CtePlan::Materialized {
                        name: exposed_name.clone(),
                        column_count: columns.len(),
                        body: PlanNode::InsertedBatch { batch_id, types },
                    });
                    return Ok(Source::materialized(exposed_name, columns, base, id));
                }
                return Ok(Source::base_table(exposed_name, table, db, base));
            }
            // Materialized view: scan its physical backing table directly (inheriting full
            // sorting-key pruning, PREWHERE, skipping/vector/text indexes, and parallel scan),
            // or substitute `PlanNode::InsertedBatch` when chaining incremental MVs.
            if let Some(mv) = catalog.materialized_view_in(db, &name.name)? {
                if let Some(ctx) = ctx.as_deref() {
                    let database = catalog.database_name(db).unwrap_or("");
                    ctx.access.check_table(database, &mv.name)?;
                }
                let target = catalog.table_by_uuid(mv.target_table_uuid).ok_or_else(|| {
                    Error::new(
                        ErrorCode::UnknownTable,
                        format!("Materialized view {} backing table is missing", mv.name),
                    )
                })?;
                let exposed_name = alias.clone().unwrap_or_else(|| name.name.clone());
                if let Some(ctx) = ctx.as_deref_mut()
                    && !ctx.schema_only
                    && let Some(ov) = ctx.inserted_batch_override.as_mut()
                    && !ov.consumed
                    && ov.table_uuid == target.storage.table_id
                {
                    ov.consumed = true;
                    let batch_id = ov.batch_id;
                    let types = ov.types.clone();
                    let columns: Vec<SynthCol> = target
                        .columns
                        .iter()
                        .map(|c| {
                            let collation = match &c.collation {
                                Some(locale) => coordinator_collation::intern(locale)?,
                                None => Collation::Binary,
                            };
                            Ok(SynthCol {
                                name: c.name.clone(),
                                collation,
                                data_type: c.data_type.clone(),
                                hidden: false,
                                register: None,
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let id = ctx.ctes.len();
                    ctx.ctes.push(CtePlan::Materialized {
                        name: exposed_name.clone(),
                        column_count: columns.len(),
                        body: PlanNode::InsertedBatch { batch_id, types },
                    });
                    return Ok(Source::materialized(exposed_name, columns, base, id));
                }
                return Ok(Source::base_table(exposed_name, target, mv.target_db, base));
            }
            // Not a CTE and not a base table or MV: a VIEW is expanded inline exactly like a
            // `FROM (SELECT …)` derived table. Its schema comes from the stored SELECT
            // (Phase 1, here); Phase 2's `build_source_leaf` compiles the SAME SELECT
            // and substitutes its plan, so both phases agree on the width. The view is
            // fetched from the SAME resolved namespace (`view_in(db, …)`), and `view_schema`
            // guards against a circular definition rather than recursing forever. `columns`
            // is owned, so the borrowed `view` does not escape into the returned `Source`.
            if let Some(view) = catalog.view_in(db, &name.name)? {
                if sample.is_some() {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "SAMPLE is only supported on base tables with SAMPLE BY",
                    ));
                }
                if db != DatabaseId::TEMPORARY
                    && let Some(ctx) = ctx.as_deref()
                {
                    let database = catalog.database_name(db).unwrap_or("");
                    ctx.access.check_table(database, &view.name)?;
                }
                let exposed_name = alias.clone().unwrap_or_else(|| name.name.clone());
                let resources = ctx.as_deref().map_or_else(
                    || Arc::new(coordinator_functions::TableFunctionBindResources::default()),
                    |ctx| Arc::clone(&ctx.input_resources),
                );
                let mut columns =
                    crate::compile::view::view_schema_with(catalog, view, &resources)?;
                return Ok(match ctx {
                    Some(ctx) if !ctx.schema_only => {
                        let id = crate::compile::view::compile_view(
                            ctx,
                            view,
                            &exposed_name,
                            &mut columns,
                        )?;
                        Source::materialized(exposed_name, columns, base, id)
                    }
                    Some(_) | None => Source::derived(exposed_name, columns, base),
                });
            }
            Err(Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown table {}", qualified_table_name(name)),
            ))
        }
        TableOrSubquery::Subquery {
            select,
            alias,
            column_aliases,
            ..
        } => {
            // An unaliased derived table has no qualifier (empty exposed name); its
            // columns are still visible unqualified.
            let exposed_name = alias.clone().unwrap_or_default();
            let mut columns = match ctx.as_deref() {
                Some(ctx) => derived_schema_with(
                    catalog,
                    select,
                    ctx.insert_source,
                    ctx.schema_seed,
                    &ctx.input_resources,
                )?,
                None => derived_schema(catalog, select)?,
            };
            if !column_aliases.is_empty() {
                if column_aliases.len() != columns.len() {
                    return Err(Error::new(
                        ErrorCode::ColumnCountMismatch,
                        "Derived-table column alias count differs from its result width",
                    ));
                }
                for (column, name) in columns.iter_mut().zip(column_aliases) {
                    column.name.clone_from(name);
                }
            }
            Ok(match ctx {
                Some(ctx) if !ctx.schema_only => {
                    let id = compile_derived(ctx, select, &exposed_name, &mut columns)?;
                    Source::materialized(exposed_name, columns, base, id)
                }
                Some(_) | None => Source::derived(exposed_name, columns, base),
            })
        }
        TableOrSubquery::TableFunction {
            name, args, alias, ..
        } => {
            if name.schema.is_none()
                && let Some(udf) = catalog.user_function(&name.name)?
            {
                return resolve_sql_udtf(catalog, ctx, udf, args, alias.as_deref(), base);
            }
            let bound = match ctx {
                Some(ctx) => bind_table_function(ctx, name, args)?,
                None => {
                    // Schema-only derived-table probes have no statement context of their
                    // own. Constant table functions still need the ordinary expression
                    // binder, so give that probe an isolated builtins context.
                    static BUILTINS: std::sync::OnceLock<coordinator_functions::FunctionRegistry> =
                        std::sync::OnceLock::new();
                    let registry =
                        BUILTINS.get_or_init(coordinator_functions::FunctionRegistry::builtins);
                    let mut local = PlanCtx::new(registry, catalog);
                    bind_table_function(&mut local, name, args)?
                }
            };
            let columns = bound
                .columns
                .iter()
                .map(|column| SynthCol {
                    name: column.name.clone(),
                    collation: Collation::Binary,
                    data_type: column.data_type.clone(),
                    hidden: column.hidden,
                    register: None,
                })
                .collect();
            let exposed_name = alias.clone().unwrap_or_else(|| name.name.clone());
            Ok(Source::table_function(exposed_name, columns, base, bound))
        }
        TableOrSubquery::Pivot {
            source,
            spec,
            alias,
        } => resolve_pivot(catalog, ctx, source, spec, alias.as_deref(), base),
        TableOrSubquery::Unpivot {
            source,
            spec,
            alias,
        } => resolve_unpivot(catalog, ctx, source, spec, alias.as_deref(), base),
        TableOrSubquery::Join(_) => Err(Error::internal(
            "a parenthesized join reached resolve_table; \
             it must be routed through resolve_leaf",
        )),
    }
}

/** Collect every column name referenced anywhere inside an AST expression (case-folded). */
fn collect_expr_column_names(expr: &Expr, out: &mut Vec<String>) {
    match expr {
        Expr::Column { name, .. } => {
            if !out
                .iter()
                .any(|existing| existing.eq_ignore_ascii_case(name))
            {
                out.push(name.clone());
            }
        }
        Expr::Unary { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr)
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. }
        | Expr::Lambda { body: expr, .. } => collect_expr_column_names(expr, out),
        Expr::Binary { left, right, .. } => {
            collect_expr_column_names(left, out);
            collect_expr_column_names(right, out);
        }
        Expr::Subscript { expr, index } => {
            collect_expr_column_names(expr, out);
            collect_expr_column_names(index, out);
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            collect_expr_column_names(lhs, out);
            collect_expr_column_names(rhs, out);
            if let Some(e) = escape {
                collect_expr_column_names(e, out);
            }
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_expr_column_names(expr, out);
            collect_expr_column_names(low, out);
            collect_expr_column_names(high, out);
        }
        Expr::In { expr, rhs, .. } => {
            collect_expr_column_names(expr, out);
            if let coordinator_sql::InRhs::List(items) = rhs {
                for item in items {
                    collect_expr_column_names(item, out);
                }
            }
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(o) = operand {
                collect_expr_column_names(o, out);
            }
            for (w, t) in whens {
                collect_expr_column_names(w, out);
                collect_expr_column_names(t, out);
            }
            if let Some(e) = else_expr {
                collect_expr_column_names(e, out);
            }
        }
        Expr::Function {
            args,
            order_by,
            filter,
            ..
        } => {
            if let FunctionArgs::List(items) = args {
                for item in items {
                    collect_expr_column_names(item, out);
                }
            }
            for term in order_by {
                collect_expr_column_names(&term.expr, out);
            }
            if let Some(f) = filter {
                collect_expr_column_names(f, out);
            }
        }
        Expr::Parenthesized(items) | Expr::Array(items) => {
            for item in items {
                collect_expr_column_names(item, out);
            }
        }
        Expr::Literal(_)
        | Expr::Param(_)
        | Expr::Default
        | Expr::Exists { .. }
        | Expr::Subquery(_) => {}
    }
}

/** Format a default output column label for one `PIVOT ... IN (...)` value tuple. */
fn pivot_value_label(values: &[Expr]) -> String {
    let single_label = |expr: &Expr| -> String {
        match expr {
            Expr::Literal(Literal::Text(s)) => s.clone(),
            Expr::Literal(Literal::Null) => "NULL".to_owned(),
            Expr::Literal(Literal::True) => "true".to_owned(),
            Expr::Literal(Literal::False) => "false".to_owned(),
            Expr::Literal(Literal::Number(n)) => n.text.clone(),
            other => format_expr(other),
        }
    };
    if let [only] = values {
        single_label(only)
    } else {
        values
            .iter()
            .map(single_label)
            .collect::<Vec<_>>()
            .join("_")
    }
}

/** Resolve the output column names of an arbitrary `TableOrSubquery` without mutating plan state. */
fn inner_source_column_names(
    catalog: &dyn Catalog,
    ctx: &mut Option<&mut PlanCtx>,
    source: &TableOrSubquery,
) -> Result<Vec<String>> {
    let mut inner_sources = Vec::new();
    let mut inner_coalesced = Vec::new();
    if let Some(plan_ctx) = ctx.as_deref_mut() {
        let prev_schema_only = plan_ctx.schema_only;
        plan_ctx.schema_only = true;
        let res = resolve_leaf(
            catalog,
            &mut Some(plan_ctx),
            source,
            0,
            None,
            CorrelationOut::default(),
            &mut inner_sources,
            &mut inner_coalesced,
        );
        plan_ctx.schema_only = prev_schema_only;
        res?;
    } else {
        resolve_leaf(
            catalog,
            &mut None,
            source,
            0,
            None,
            CorrelationOut::default(),
            &mut inner_sources,
            &mut inner_coalesced,
        )?;
    }
    let scope = Scope {
        sources: &inner_sources,
        coalesced: &inner_coalesced,
        parent: None,
        grouping: None,
        saw_correlated: None,
        correlated_cols: None,
        nondeterministic: None,
        windowing: None,
        set_returning: None,
        udf_frame: None,
    };
    Ok(scope
        .expand_star(None)?
        .into_iter()
        .map(|(_, name)| name)
        .collect())
}

/**
 * Resolve `source PIVOT (...) [[AS] alias]` by rewriting it into a grouped `SELECT`
 * whose aggregates carry `FILTER (WHERE ...)` clauses, then compiling it as an inline
 * derived table.
 */
fn resolve_pivot<'a>(
    catalog: &'a dyn Catalog,
    ctx: &mut Option<&mut PlanCtx>,
    source: &TableOrSubquery,
    spec: &PivotSpec,
    alias: Option<&str>,
    base: usize,
) -> Result<Source<'a>> {
    let inner_cols = inner_source_column_names(catalog, ctx, source)?;
    for (i, col) in spec.for_columns.iter().enumerate() {
        if spec.for_columns[..i]
            .iter()
            .any(|prev| prev.eq_ignore_ascii_case(col))
        {
            return Err(Error::new(
                ErrorCode::DuplicateColumn,
                format!("duplicate column '{col}' in PIVOT FOR"),
            ));
        }
        if !inner_cols.iter().any(|c| c.eq_ignore_ascii_case(col)) {
            return Err(Error::new(
                ErrorCode::UnknownColumn,
                format!("unknown column '{col}' in PIVOT FOR"),
            ));
        }
    }
    let mut consumed_cols: Vec<String> = spec.for_columns.clone();
    let registry_ref = ctx.as_deref().map(|c| c.registry);
    for agg in &spec.aggregates {
        let Expr::Function {
            name, args, over, ..
        } = &agg.expr
        else {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                "PIVOT requires aggregate function calls",
            ));
        };
        if over.is_some() {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                "window functions are not allowed in PIVOT",
            ));
        }
        if let Some(reg) = registry_ref
            && !crate::bind::function_is_aggregate_in_catalog(reg, catalog, name, args, false)
        {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                format!("'{name}' is not an aggregate function in PIVOT"),
            ));
        }
        collect_expr_column_names(&agg.expr, &mut consumed_cols);
    }
    for val in &spec.values {
        if val.values.len() != spec.for_columns.len() {
            return Err(Error::new(
                ErrorCode::ColumnCountMismatch,
                format!(
                    "PIVOT IN entry has {} value(s), expected {}",
                    val.values.len(),
                    spec.for_columns.len()
                ),
            ));
        }
    }

    let group_cols: Vec<String> = inner_cols
        .iter()
        .filter(|col| !consumed_cols.iter().any(|c| c.eq_ignore_ascii_case(col)))
        .cloned()
        .collect();

    let mut select_cols: Vec<ResultColumn> = Vec::new();
    let mut out_names: Vec<String> = Vec::new();
    for g in &group_cols {
        select_cols.push(ResultColumn::Expr {
            expr: Expr::Column {
                schema: None,
                table: None,
                name: g.clone(),
            },
            alias: Some(g.clone()),
        });
        out_names.push(g.clone());
    }
    for val in &spec.values {
        let val_label = val
            .alias
            .clone()
            .unwrap_or_else(|| pivot_value_label(&val.values));
        let mut cond: Option<Expr> = None;
        for (for_col, v_expr) in spec.for_columns.iter().zip(&val.values) {
            let col_expr = Expr::Column {
                schema: None,
                table: None,
                name: for_col.clone(),
            };
            let eq = if matches!(v_expr, Expr::Literal(Literal::Null)) {
                Expr::IsNull(Box::new(col_expr))
            } else {
                Expr::Binary {
                    op: BinaryOp::Eq,
                    left: Box::new(col_expr),
                    right: Box::new(v_expr.clone()),
                }
            };
            cond = Some(match cond {
                Some(prev) => Expr::Binary {
                    op: BinaryOp::And,
                    left: Box::new(prev),
                    right: Box::new(eq),
                },
                None => eq,
            });
        }
        let filter_cond = cond.expect("PIVOT FOR has at least one column");
        for agg in &spec.aggregates {
            let out_name = if spec.aggregates.len() == 1 && agg.alias.is_none() {
                val_label.clone()
            } else {
                let agg_label = agg.alias.clone().unwrap_or_else(|| format_expr(&agg.expr));
                format!("{val_label}_{agg_label}")
            };
            if out_names
                .iter()
                .any(|existing| existing.eq_ignore_ascii_case(&out_name))
            {
                return Err(Error::new(
                    ErrorCode::DuplicateColumn,
                    format!("duplicate output column '{out_name}' in PIVOT"),
                ));
            }
            let mut filtered_expr = agg.expr.clone();
            if let Expr::Function { filter, .. } = &mut filtered_expr {
                *filter = Some(Box::new(match filter.take() {
                    Some(existing) => Expr::Binary {
                        op: BinaryOp::And,
                        left: existing,
                        right: Box::new(filter_cond.clone()),
                    },
                    None => filter_cond.clone(),
                }));
            }
            select_cols.push(ResultColumn::Expr {
                expr: filtered_expr,
                alias: Some(out_name.clone()),
            });
            out_names.push(out_name);
        }
    }

    let select = Select {
        with: None,
        body: SelectBody::Select(SelectCore::Query {
            distinct: Distinct::All,
            columns: select_cols,
            from: Some(JoinTree::Table(source.clone())),
            array_joins: Vec::new(),
            where_clause: None,
            group_by: group_cols
                .into_iter()
                .map(|g| {
                    GroupingElement::Expr(Expr::Column {
                        schema: None,
                        table: None,
                        name: g,
                    })
                })
                .collect(),
            group_by_modifiers: GroupByModifiers::default(),
            having: None,
            windows: Vec::new(),
            qualify: None,
            order_by: Vec::new(),
            interpolate: None,
            limit_by: None,
            limit: None,
        }),
        settings: Vec::new(),
    };
    let exposed_name = alias.unwrap_or_default().to_owned();
    let mut columns: Vec<SynthCol> = out_names
        .into_iter()
        .map(|name| synth_col_collated(name, Collation::Binary))
        .collect();
    Ok(match ctx {
        Some(ctx) if !ctx.schema_only => {
            let id = compile_derived(ctx, &select, &exposed_name, &mut columns)?;
            Source::materialized(exposed_name, columns, base, id)
        }
        Some(_) | None => Source::derived(exposed_name, columns, base),
    })
}

/**
 * Resolve `source UNPIVOT [INCLUDE|EXCLUDE NULLS] (...) [[AS] alias]` into a
 * [`PlanNode::Unpivot`] wrapped as an inline derived source.
 */
fn resolve_unpivot<'a>(
    catalog: &'a dyn Catalog,
    ctx: &mut Option<&mut PlanCtx>,
    source: &TableOrSubquery,
    spec: &UnpivotSpec,
    alias: Option<&str>,
    base: usize,
) -> Result<Source<'a>> {
    for entry in &spec.entries {
        if entry.columns.len() != spec.value_columns.len() {
            return Err(Error::new(
                ErrorCode::ColumnCountMismatch,
                format!(
                    "UNPIVOT IN entry has {} column(s), expected {}",
                    entry.columns.len(),
                    spec.value_columns.len()
                ),
            ));
        }
    }
    let exposed_name = alias.unwrap_or_default().to_owned();
    let can_compile = ctx.as_deref().is_some_and(|c| !c.schema_only);
    if !can_compile {
        let inner_cols = inner_source_column_names(catalog, ctx, source)?;
        let mut consumed = Vec::new();
        for entry in &spec.entries {
            for col in &entry.columns {
                let Some(pos) = inner_cols.iter().position(|c| c.eq_ignore_ascii_case(col)) else {
                    return Err(Error::new(
                        ErrorCode::UnknownColumn,
                        format!("unknown column '{col}' in UNPIVOT"),
                    ));
                };
                if !consumed.contains(&pos) {
                    consumed.push(pos);
                }
            }
        }
        let mut out_cols = Vec::new();
        for (i, name) in inner_cols.into_iter().enumerate() {
            if !consumed.contains(&i) {
                out_cols.push(synth_col_collated(name, Collation::Binary));
            }
        }
        out_cols.push(synth_col(spec.name_column.clone(), DataType::String));
        for val_col in &spec.value_columns {
            out_cols.push(synth_col_collated(val_col.clone(), Collation::Binary));
        }
        check_unique_unpivot_names(&out_cols)?;
        return Ok(Source::derived(exposed_name, out_cols, base));
    }

    let plan_ctx = ctx.as_deref_mut().expect("checked above");
    let inner_select = Select {
        with: None,
        body: SelectBody::Select(SelectCore::Query {
            distinct: Distinct::All,
            columns: vec![ResultColumn::Star(StarModifiers::default())],
            from: Some(JoinTree::Table(source.clone())),
            array_joins: Vec::new(),
            where_clause: None,
            group_by: Vec::new(),
            group_by_modifiers: GroupByModifiers::default(),
            having: None,
            windows: Vec::new(),
            qualify: None,
            order_by: Vec::new(),
            interpolate: None,
            limit_by: None,
            limit: None,
        }),
        settings: Vec::new(),
    };
    let rel = crate::compile::select::compile_select(plan_ctx, &inner_select)?;
    let mut consumed = Vec::new();
    let mut entry_positions: Vec<Vec<usize>> = Vec::with_capacity(spec.entries.len());
    for entry in &spec.entries {
        let mut positions = Vec::with_capacity(entry.columns.len());
        for col in &entry.columns {
            let Some(pos) = rel.names.iter().position(|n| n.eq_ignore_ascii_case(col)) else {
                return Err(Error::new(
                    ErrorCode::UnknownColumn,
                    format!("unknown column '{col}' in UNPIVOT"),
                ));
            };
            positions.push(pos);
            if !consumed.contains(&pos) {
                consumed.push(pos);
            }
        }
        entry_positions.push(positions);
    }

    let mut pass_through = Vec::new();
    let mut pass_through_types = Vec::new();
    let mut out_cols = Vec::new();
    for (i, (name, ty)) in rel.names.iter().zip(&rel.types).enumerate() {
        if !consumed.contains(&i) {
            pass_through.push(i);
            pass_through_types.push(ty.clone());
            out_cols.push(synth_col(name.clone(), ty.clone()));
        }
    }
    out_cols.push(synth_col(spec.name_column.clone(), DataType::String));

    let num_val_cols = spec.value_columns.len();
    let mut value_types = Vec::with_capacity(num_val_cols);
    for k in 0..num_val_cols {
        let col_types: Vec<DataType> = entry_positions
            .iter()
            .map(|positions| rel.types[positions[k]].clone())
            .collect();
        let target_ty = least_supertype(&col_types, SupertypeMode::Strict)?;
        out_cols.push(synth_col(spec.value_columns[k].clone(), target_ty.clone()));
        value_types.push(target_ty);
    }
    check_unique_unpivot_names(&out_cols)?;

    let mut items = Vec::with_capacity(spec.entries.len());
    for (entry, positions) in spec.entries.iter().zip(entry_positions) {
        let label = entry
            .alias
            .clone()
            .unwrap_or_else(|| entry.columns.join("_"));
        let mut sources = Vec::with_capacity(num_val_cols);
        for (pos, target_ty) in positions.into_iter().zip(&value_types) {
            let src_ty = &rel.types[pos];
            let caster = if src_ty == target_ty {
                None
            } else {
                Some(Arc::new(Caster::new(src_ty, target_ty, CastMode::Cast)?))
            };
            sources.push((pos, caster));
        }
        items.push(UnpivotItem { label, sources });
    }

    let unpivot_node = PlanNode::Unpivot(Unpivot {
        input: Box::new(rel.node),
        pass_through,
        pass_through_types,
        entries: items,
        value_types,
        include_nulls: spec.include_nulls,
    });
    let id = plan_ctx.ctes.len();
    plan_ctx.ctes.push(CtePlan::Materialized {
        name: exposed_name.clone(),
        column_count: out_cols.len(),
        body: unpivot_node,
    });
    Ok(Source::materialized(exposed_name, out_cols, base, id))
}

fn check_unique_unpivot_names(cols: &[SynthCol]) -> Result<()> {
    for (i, col) in cols.iter().enumerate() {
        if cols[..i]
            .iter()
            .any(|prev| prev.name.eq_ignore_ascii_case(&col.name))
        {
            return Err(Error::new(
                ErrorCode::DuplicateColumn,
                format!("duplicate output column '{}' in UNPIVOT", col.name),
            ));
        }
    }
    Ok(())
}

/**
 * If `tos` carries a `SAMPLE k [OFFSET m]` clause, validate it against `table`'s
 * `SAMPLE BY` key and conjoin the resulting range predicate with `pred` so primary-key
 * granule pruning and PREWHERE apply automatically.
 */
fn apply_sample_predicate(
    ctx: &mut PlanCtx,
    tos: &TableOrSubquery,
    src: &Source,
    table: &TableDef,
    db: DatabaseId,
    pred: Option<EvalExpr>,
) -> Result<Option<EvalExpr>> {
    let TableOrSubquery::Table {
        sample: Some(sample),
        ..
    } = tos
    else {
        return Ok(pred);
    };
    let Some(sample_key) = &table.storage.sample_key else {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "Table {} does not support SAMPLE: define SAMPLE BY in CREATE TABLE",
                table.name
            ),
        ));
    };
    let (domain, max_val) = (
        1u128 << sample_key.bit_width(),
        ((1u128 << sample_key.bit_width()) - 1) as u64,
    );
    let width: u128 = match sample.factor {
        SampleSize::Fraction(f) => {
            if !f.is_finite() || f <= 0.0 || f > 1.0 {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("SAMPLE fraction must be in (0, 1], got {f}"),
                ));
            }
            if f >= 1.0 {
                domain
            } else {
                ((f * domain as f64).round() as u128).clamp(1, domain)
            }
        }
        SampleSize::Ratio(num, den) => {
            if den == 0 || num == 0 || num > den {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("SAMPLE ratio must satisfy 0 < num <= den, got {num}/{den}"),
                ));
            }
            if num == den {
                domain
            } else {
                ((num as u128).saturating_mul(domain) / den as u128).clamp(1, domain)
            }
        }
        SampleSize::Rows(target_rows) => {
            if target_rows == 0 {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "SAMPLE row count must be positive",
                ));
            }
            let total_rows = ctx.storage.and_then(|storage| {
                let tbl = storage.table(ctx.catalog, db, table).ok()?;
                let rctx = storage.read(db).ok()?;
                tbl.total_rows(rctx).ok().flatten()
            });
            match total_rows {
                Some(total) if total > target_rows => {
                    ((target_rows as u128).saturating_mul(domain) / total as u128).clamp(1, domain)
                }
                _ => domain,
            }
        }
    };
    let offset_start: u128 = match sample.offset {
        None => 0,
        Some(SampleSize::Fraction(o)) => {
            if !o.is_finite() || !(0.0..1.0).contains(&o) {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("SAMPLE OFFSET must be in [0, 1), got {o}"),
                ));
            }
            ((o * domain as f64).round() as u128).min(domain - 1)
        }
        Some(SampleSize::Ratio(num, den)) => {
            if den == 0 || num >= den {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("SAMPLE OFFSET ratio must satisfy 0 <= num < den, got {num}/{den}"),
                ));
            }
            (num as u128).saturating_mul(domain) / den as u128
        }
        Some(SampleSize::Rows(0)) => 0,
        Some(SampleSize::Rows(_)) => {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "SAMPLE OFFSET must be a relative fraction in [0, 1)",
            ));
        }
    };
    if width >= domain {
        return Ok(pred);
    }
    let lit_u64 = |v: u64| {
        Expr::Literal(Literal::Number(NumberLiteral {
            text: v.to_string(),
            value: NumberValue::UInt64(v),
        }))
    };
    let ast_pred = if offset_start + width <= domain {
        let low = offset_start as u64;
        let high = (offset_start + width - 1) as u64;
        if low == 0 {
            Expr::Binary {
                op: BinaryOp::Le,
                left: Box::new(sample_key.expr.clone()),
                right: Box::new(lit_u64(high)),
            }
        } else if high == max_val {
            Expr::Binary {
                op: BinaryOp::Ge,
                left: Box::new(sample_key.expr.clone()),
                right: Box::new(lit_u64(low)),
            }
        } else {
            Expr::Binary {
                op: BinaryOp::And,
                left: Box::new(Expr::Binary {
                    op: BinaryOp::Ge,
                    left: Box::new(sample_key.expr.clone()),
                    right: Box::new(lit_u64(low)),
                }),
                right: Box::new(Expr::Binary {
                    op: BinaryOp::Le,
                    left: Box::new(sample_key.expr.clone()),
                    right: Box::new(lit_u64(high)),
                }),
            }
        }
    } else {
        let low = offset_start as u64;
        let wrap_high = (offset_start + width - domain - 1) as u64;
        Expr::Binary {
            op: BinaryOp::Or,
            left: Box::new(Expr::Binary {
                op: BinaryOp::Ge,
                left: Box::new(sample_key.expr.clone()),
                right: Box::new(lit_u64(low)),
            }),
            right: Box::new(Expr::Binary {
                op: BinaryOp::Le,
                left: Box::new(sample_key.expr.clone()),
                right: Box::new(lit_u64(wrap_high)),
            }),
        }
    };
    let local_scope = Scope {
        sources: std::slice::from_ref(src),
        coalesced: &[],
        parent: None,
        grouping: None,
        saw_correlated: None,
        correlated_cols: None,
        nondeterministic: None,
        windowing: None,
        set_returning: None,
        udf_frame: None,
    };
    let sample_pred = bind_condition(&local_scope, ctx, &ast_pred, "SAMPLE")?;
    Ok(Some(match pred {
        Some(existing) => EvalExpr::And(Box::new(existing), Box::new(sample_pred)),
        None => sample_pred,
    }))
}

/** Bind a FROM function's arguments and schema without involving its execution operator. */
fn bind_table_function(
    ctx: &mut PlanCtx,
    name: &QualifiedName,
    args: &[TableFunctionArg],
) -> Result<BoundTableFunction> {
    if name.schema.is_some() {
        return Err(Error::new(
            ErrorCode::UnknownFunction,
            format!("Unknown table function {}", qualified_table_name(name)),
        ));
    }
    let arguments = bind_table_function_arguments(ctx, args)?;
    let function = ctx.registry.resolve_table(&name.name, args.len())?;
    let host = PlanTableFunctionBindContext {
        catalog: ctx.catalog,
        insert_source: ctx.insert_source,
        schema_seed: ctx.schema_seed,
        resources: Arc::clone(&ctx.input_resources),
        access: ctx.access,
    };
    let mut bound = function.bind(&name.name, &arguments, &host)?;
    resolve_source_schema(ctx, &mut bound)?;
    Ok(bound)
}

/** Bind a writable table function sink for `INSERT INTO FUNCTION <name>(...)`. */
pub(crate) fn bind_table_function_sink(
    ctx: &mut PlanCtx,
    name: &QualifiedName,
    args: &[TableFunctionArg],
    input_schema: &coordinator_fileformat::input::InputSchema,
) -> Result<Arc<dyn coordinator_functions::TableFunctionSink>> {
    if name.schema.is_some() {
        return Err(Error::new(
            ErrorCode::UnknownFunction,
            format!("Unknown table function {}", qualified_table_name(name)),
        ));
    }
    let arguments = bind_table_function_arguments(ctx, args)?;
    let function = ctx.registry.resolve_table(&name.name, args.len())?;
    let host = PlanTableFunctionBindContext {
        catalog: ctx.catalog,
        insert_source: true,
        schema_seed: ctx.schema_seed,
        resources: Arc::clone(&ctx.input_resources),
        access: ctx.access,
    };
    function.bind_sink(&name.name, &arguments, input_schema, &host)
}

/**
 * Bind `s3Cluster` / `r2Cluster` SQL arguments (after the cluster name) and list matched
 * `(key, size)` pairs on the coordinator for size-balanced shard distribution.
 */
pub fn list_cluster_object_keys(
    registry: &coordinator_functions::FunctionRegistry,
    catalog: &dyn Catalog,
    resources: Arc<coordinator_functions::TableFunctionBindResources>,
    access: crate::StatementAccess<'_>,
    kind: coordinator_functions::ObjectStorageKind,
    args: &[TableFunctionArg],
) -> Result<Vec<(String, u64)>> {
    let mut ctx = PlanCtx::with_access(registry, catalog, Arc::clone(&resources), access);
    let arguments = bind_table_function_arguments(&mut ctx, args)?;
    let host = PlanTableFunctionBindContext {
        catalog,
        insert_source: false,
        schema_seed: 0,
        resources,
        access,
    };
    coordinator_functions::list_objects_for_cluster(kind, &arguments, &host)
}

fn bind_table_function_arguments(
    ctx: &mut PlanCtx,
    args: &[TableFunctionArg],
) -> Result<Vec<TableFunctionArgument>> {
    let scope = Scope::empty();
    let mut arguments = Vec::with_capacity(args.len());
    for arg in args {
        let (kind, data_type, constant, value) = match arg {
            TableFunctionArg::Else { query, fallback } => {
                let TableFunctionArg::Select(select) = query.as_ref() else {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        "Expected SELECT before ELSE",
                    ));
                };
                (
                    TableFunctionArgumentKind::PermittedQuery {
                        select: (**select).clone(),
                        fallback: (**fallback).clone(),
                    },
                    DataType::Nothing,
                    false,
                    None,
                )
            }
            TableFunctionArg::Explain(select) => (
                TableFunctionArgumentKind::ExplainQuery((**select).clone()),
                DataType::Nothing,
                false,
                None,
            ),
            TableFunctionArg::Select(select) => (
                TableFunctionArgumentKind::Query((**select).clone()),
                DataType::Nothing,
                false,
                None,
            ),
            TableFunctionArg::Settings(settings) => (
                TableFunctionArgumentKind::Settings(settings.clone()),
                DataType::Nothing,
                false,
                None,
            ),
            TableFunctionArg::TableFunction { name, args } => (
                TableFunctionArgumentKind::Source {
                    name: name.clone(),
                    args: args.clone(),
                },
                DataType::Nothing,
                false,
                None,
            ),
            TableFunctionArg::Expr(Expr::Subquery(select)) => (
                TableFunctionArgumentKind::Query((**select).clone()),
                DataType::Nothing,
                false,
                None,
            ),
            TableFunctionArg::Expr(Expr::Column {
                schema,
                table,
                name,
            }) => {
                if schema.is_none()
                    && let Some(bound) = ctx
                        .resolve_udtf_param(table.as_deref(), name)
                        .or_else(|| ctx.resolve_bare_param(table.as_deref(), name))
                {
                    (
                        TableFunctionArgumentKind::Expression,
                        bound.ty,
                        bound.constant,
                        bound.value,
                    )
                } else {
                    let qualified = QualifiedName {
                        schema: schema.clone().or_else(|| table.clone()),
                        name: name.clone(),
                    };
                    (
                        TableFunctionArgumentKind::Identifier(qualified),
                        DataType::Nothing,
                        false,
                        None,
                    )
                }
            }
            TableFunctionArg::Expr(Expr::Function {
                name,
                args: FunctionArgs::List(nested),
                params,
                filter: None,
                over: None,
                ..
            }) if params.is_empty() && ctx.registry.resolve_table(name, nested.len()).is_ok() => (
                TableFunctionArgumentKind::Source {
                    name: QualifiedName {
                        schema: None,
                        name: name.clone(),
                    },
                    args: nested.iter().cloned().map(TableFunctionArg::Expr).collect(),
                },
                DataType::Nothing,
                false,
                None,
            ),
            TableFunctionArg::Expr(expr) => {
                let bound = bind_typed(&scope, ctx, expr)?;
                (
                    TableFunctionArgumentKind::Expression,
                    bound.ty,
                    bound.constant,
                    bound.value,
                )
            }
        };
        arguments.push(TableFunctionArgument {
            data_type,
            constant,
            value,
            kind,
        });
    }
    Ok(arguments)
}

/** Sample non-zero constant of `ty` for probing a dynamic `LATERAL` table function's schema. */
fn sample_value_for_type(ty: &DataType) -> Value {
    match ty.base() {
        DataType::Bool
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Value::UInt64(1),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => Value::Int64(1),
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
            Value::Float64(1.0)
        }
        DataType::String => Value::string(""),
        _ => ty.default_value(),
    }
}

/**
 * Try compiling a non-`LATERAL` derived table `FROM (SELECT ...)` against `parent`
 * (strictly outer scopes from an enclosing `LATERAL` or correlated subquery).
 *
 * Returns `Ok(Some(source))` as a correlated [`Source::lateral_source`] when the
 * subquery actually references at least one outer column, propagating those outer
 * column indices to `corr` so the enclosing `LATERAL` memoization key stays accurate.
 * Returns `Ok(None)` (rolling back any pushed CTEs) when the subquery is uncorrelated,
 * letting the caller compile it via the normal base-0 `CtePlan::Materialized` path.
 */
fn resolve_correlated_derived<'a>(
    plan_ctx: &mut PlanCtx,
    select: &Select,
    alias: Option<&str>,
    column_aliases: &[String],
    base_offset: usize,
    parent: &Scope,
    corr: CorrelationOut<'_>,
) -> Result<Option<Source<'a>>> {
    let cte_mark = plan_ctx.ctes.len();
    let saw_corr = Cell::new(false);
    let corr_cols = RefCell::new(Vec::new());
    let nondet = Cell::new(false);
    let rel = crate::compile::select::compile_select_scoped(
        plan_ctx,
        select,
        Some(parent),
        base_offset,
        Some(&saw_corr),
        Some(&corr_cols),
        Some(&nondet),
    )?;
    if !saw_corr.get() {
        plan_ctx.ctes.truncate(cte_mark);
        return Ok(None);
    }
    if !column_aliases.is_empty() && column_aliases.len() != rel.names.len() {
        return Err(Error::new(
            ErrorCode::ColumnCountMismatch,
            "Derived-table column alias count differs from its result width",
        ));
    }
    let exposed_name = alias.unwrap_or_default().to_owned();
    let columns: Vec<SynthCol> = rel
        .names
        .into_iter()
        .zip(&rel.types)
        .enumerate()
        .map(|(i, (name, ty))| SynthCol {
            name: column_aliases.get(i).cloned().unwrap_or(name),
            collation: Collation::Binary,
            data_type: ty.clone(),
            hidden: false,
            register: None,
        })
        .collect();
    let mut correlated_cols = corr_cols.into_inner();
    correlated_cols.sort_unstable();
    correlated_cols.dedup();
    if let Some(flag) = corr.saw_correlated {
        flag.set(true);
    }
    if let Some(cols) = corr.correlated_cols {
        cols.borrow_mut().extend(correlated_cols.iter().copied());
    }
    if let Some(nd) = corr.nondet
        && nondet.get()
    {
        nd.set(true);
    }
    let deterministic = !nondet.get()
        && !crate::compile::select::plan_reaches_materialized_body(&rel.node)
        && !crate::compile::select::plan_reads_working_table(&rel.node, &plan_ctx.ctes);
    Ok(Some(Source::lateral_source(
        exposed_name,
        columns,
        base_offset,
        LateralCompiled {
            right: LateralRight::Subquery(Box::new(rel.node)),
            right_types: rel.types,
            correlated_cols,
            deterministic,
        },
    )))
}

/** Resolve a `LATERAL (SELECT ...)` subquery against the preceding FROM sources. */
#[allow(clippy::too_many_arguments)]
fn resolve_lateral_subquery<'a>(
    catalog: &'a dyn Catalog,
    ctx: &mut Option<&mut PlanCtx>,
    select: &Select,
    alias: Option<&str>,
    column_aliases: &[String],
    base_offset: usize,
    parent: Option<&Scope>,
    corr: CorrelationOut<'_>,
    left_sources: &[Source<'a>],
    coalesced: &[Coalesced],
) -> Result<Source<'a>> {
    let exposed_name = alias.unwrap_or_default().to_owned();
    let Some(plan_ctx) = ctx.as_deref_mut().filter(|c| !c.schema_only) else {
        let mut columns = match ctx.as_deref() {
            Some(c) => derived_schema_with(
                catalog,
                select,
                c.insert_source,
                c.schema_seed,
                &c.input_resources,
            )?,
            None => derived_schema(catalog, select)?,
        };
        if !column_aliases.is_empty() {
            if column_aliases.len() != columns.len() {
                return Err(Error::new(
                    ErrorCode::ColumnCountMismatch,
                    "Derived-table column alias count differs from its result width",
                ));
            }
            for (column, name) in columns.iter_mut().zip(column_aliases) {
                column.name.clone_from(name);
            }
        }
        return Ok(Source::derived(exposed_name, columns, base_offset));
    };

    let saw_corr = Cell::new(false);
    let corr_cols = RefCell::new(Vec::new());
    let nondet = Cell::new(false);
    let lateral_scope = Scope {
        sources: left_sources,
        coalesced,
        parent,
        grouping: None,
        saw_correlated: None,
        correlated_cols: None,
        nondeterministic: None,
        windowing: None,
        set_returning: None,
        udf_frame: None,
    };
    let rel = crate::compile::select::compile_select_scoped(
        plan_ctx,
        select,
        Some(&lateral_scope),
        base_offset,
        Some(&saw_corr),
        Some(&corr_cols),
        Some(&nondet),
    )?;
    if !column_aliases.is_empty() && column_aliases.len() != rel.names.len() {
        return Err(Error::new(
            ErrorCode::ColumnCountMismatch,
            "Derived-table column alias count differs from its result width",
        ));
    }
    let columns: Vec<SynthCol> = rel
        .names
        .into_iter()
        .zip(&rel.types)
        .enumerate()
        .map(|(i, (name, ty))| SynthCol {
            name: column_aliases.get(i).cloned().unwrap_or(name),
            collation: Collation::Binary,
            data_type: ty.clone(),
            hidden: false,
            register: None,
        })
        .collect();
    let mut correlated_cols = corr_cols.into_inner();
    correlated_cols.sort_unstable();
    correlated_cols.dedup();
    if parent.is_some() {
        let local_base = left_sources.first().map_or(base_offset, Source::base);
        let outer_cols: Vec<usize> = correlated_cols
            .iter()
            .copied()
            .filter(|&col| col < local_base)
            .collect();
        if !outer_cols.is_empty() {
            if let Some(flag) = corr.saw_correlated {
                flag.set(true);
            }
            if let Some(cols) = corr.correlated_cols {
                cols.borrow_mut().extend(outer_cols);
            }
        }
        if let Some(nd) = corr.nondet
            && nondet.get()
        {
            nd.set(true);
        }
    }
    let deterministic = !nondet.get()
        && !crate::compile::select::plan_reaches_materialized_body(&rel.node)
        && !crate::compile::select::plan_reads_working_table(&rel.node, &plan_ctx.ctes);
    Ok(Source::lateral_source(
        exposed_name,
        columns,
        base_offset,
        LateralCompiled {
            right: LateralRight::Subquery(Box::new(rel.node)),
            right_types: rel.types,
            correlated_cols,
            deterministic,
        },
    ))
}

/** Resolve a `LATERAL func(args)` table-valued function against the preceding FROM sources. */
#[allow(clippy::too_many_arguments)]
fn resolve_lateral_table_function<'a>(
    catalog: &'a dyn Catalog,
    ctx: &mut Option<&mut PlanCtx>,
    name: &QualifiedName,
    args: &[TableFunctionArg],
    alias: Option<&str>,
    base_offset: usize,
    parent: Option<&Scope>,
    left_sources: &[Source<'a>],
    coalesced: &[Coalesced],
) -> Result<Source<'a>> {
    let exposed_name = alias.unwrap_or(&name.name).to_owned();
    if name.schema.is_none()
        && let Some(udf) = catalog.user_function(&name.name)?
    {
        return resolve_lateral_sql_udtf(
            catalog,
            ctx,
            udf,
            args,
            &exposed_name,
            base_offset,
            parent,
            left_sources,
            coalesced,
        );
    }
    let Some(plan_ctx) = ctx.as_deref_mut().filter(|c| !c.schema_only) else {
        // Schema-only probe: try static binding if possible.
        let bound = match ctx.as_deref_mut() {
            Some(c) => bind_table_function(c, name, args)?,
            None => {
                static BUILTINS: std::sync::OnceLock<coordinator_functions::FunctionRegistry> =
                    std::sync::OnceLock::new();
                let registry =
                    BUILTINS.get_or_init(coordinator_functions::FunctionRegistry::builtins);
                let mut local = PlanCtx::new(registry, catalog);
                bind_table_function(&mut local, name, args)?
            }
        };
        let columns = bound
            .columns
            .iter()
            .map(|c| SynthCol {
                name: c.name.clone(),
                collation: Collation::Binary,
                data_type: c.data_type.clone(),
                hidden: c.hidden,
                register: None,
            })
            .collect();
        return Ok(Source::table_function(
            exposed_name,
            columns,
            base_offset,
            bound,
        ));
    };

    if name.schema.is_some() {
        return Err(Error::new(
            ErrorCode::UnknownFunction,
            format!("Unknown table function {}", qualified_table_name(name)),
        ));
    }

    let saw_corr = Cell::new(false);
    let corr_cols = RefCell::new(Vec::new());
    let nondet = Cell::new(false);
    let lateral_scope = Scope {
        sources: left_sources,
        coalesced,
        parent,
        grouping: None,
        saw_correlated: Some(&saw_corr),
        correlated_cols: Some(&corr_cols),
        nondeterministic: Some(&nondet),
        windowing: None,
        set_returning: None,
        udf_frame: None,
    };

    let mut lateral_args = Vec::with_capacity(args.len());
    let mut probe_args = Vec::with_capacity(args.len());
    let mut any_dynamic = false;

    for arg in args {
        match arg {
            TableFunctionArg::Expr(expr) => {
                // First try binding as an expression in `lateral_scope`. If it is a bare
                // identifier that does not resolve to a column, preserve table-function
                // identifier semantics (e.g., format or table name).
                let bound_res = bind_typed(&lateral_scope, plan_ctx, expr);
                match bound_res {
                    Ok(bound) => {
                        let refs = coordinator_expr::column_refs(&bound.expr);
                        if !refs.is_empty() {
                            any_dynamic = true;
                            corr_cols.borrow_mut().extend(refs);
                        }
                        let sample = bound
                            .value
                            .clone()
                            .unwrap_or_else(|| sample_value_for_type(&bound.ty));
                        probe_args.push(TableFunctionArgument {
                            data_type: bound.ty.clone(),
                            constant: true,
                            value: Some(sample),
                            kind: TableFunctionArgumentKind::Expression,
                        });
                        lateral_args.push(LateralTableArg::Expr {
                            expr: bound.expr,
                            data_type: bound.ty,
                        });
                    }
                    Err(_) => {
                        if let Expr::Column {
                            schema,
                            table,
                            name: col_name,
                        } = expr
                        {
                            let qualified = QualifiedName {
                                schema: schema.clone().or_else(|| table.clone()),
                                name: col_name.clone(),
                            };
                            let static_arg = TableFunctionArgument {
                                data_type: DataType::Nothing,
                                constant: false,
                                value: None,
                                kind: TableFunctionArgumentKind::Identifier(qualified),
                            };
                            probe_args.push(static_arg.clone());
                            lateral_args.push(LateralTableArg::Static(static_arg));
                        } else {
                            return Err(bound_res.unwrap_err());
                        }
                    }
                }
            }
            TableFunctionArg::Settings(settings) => {
                let static_arg = TableFunctionArgument {
                    data_type: DataType::Nothing,
                    constant: false,
                    value: None,
                    kind: TableFunctionArgumentKind::Settings(settings.clone()),
                };
                probe_args.push(static_arg.clone());
                lateral_args.push(LateralTableArg::Static(static_arg));
            }
            TableFunctionArg::Select(select) => {
                let static_arg = TableFunctionArgument {
                    data_type: DataType::Nothing,
                    constant: false,
                    value: None,
                    kind: TableFunctionArgumentKind::Query((**select).clone()),
                };
                probe_args.push(static_arg.clone());
                lateral_args.push(LateralTableArg::Static(static_arg));
            }
            TableFunctionArg::Explain(select) => {
                let static_arg = TableFunctionArgument {
                    data_type: DataType::Nothing,
                    constant: false,
                    value: None,
                    kind: TableFunctionArgumentKind::ExplainQuery((**select).clone()),
                };
                probe_args.push(static_arg.clone());
                lateral_args.push(LateralTableArg::Static(static_arg));
            }
            TableFunctionArg::TableFunction {
                name: nested_name,
                args: nested_args,
            } => {
                let static_arg = TableFunctionArgument {
                    data_type: DataType::Nothing,
                    constant: false,
                    value: None,
                    kind: TableFunctionArgumentKind::Source {
                        name: nested_name.clone(),
                        args: nested_args.clone(),
                    },
                };
                probe_args.push(static_arg.clone());
                lateral_args.push(LateralTableArg::Static(static_arg));
            }
            TableFunctionArg::Else { query, fallback } => {
                let TableFunctionArg::Select(select) = query.as_ref() else {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        "Expected SELECT before ELSE",
                    ));
                };
                let static_arg = TableFunctionArgument {
                    data_type: DataType::Nothing,
                    constant: false,
                    value: None,
                    kind: TableFunctionArgumentKind::PermittedQuery {
                        select: (**select).clone(),
                        fallback: (**fallback).clone(),
                    },
                };
                probe_args.push(static_arg.clone());
                lateral_args.push(LateralTableArg::Static(static_arg));
            }
        }
    }

    if !any_dynamic && !saw_corr.get() {
        let bound = bind_table_function(plan_ctx, name, args)?;
        let columns = bound
            .columns
            .iter()
            .map(|c| SynthCol {
                name: c.name.clone(),
                collation: Collation::Binary,
                data_type: c.data_type.clone(),
                hidden: c.hidden,
                register: None,
            })
            .collect();
        return Ok(Source::table_function(
            exposed_name,
            columns,
            base_offset,
            bound,
        ));
    }

    let function = plan_ctx.registry.resolve_table(&name.name, args.len())?;
    let host = PlanTableFunctionBindContext {
        catalog: plan_ctx.catalog,
        insert_source: plan_ctx.insert_source,
        schema_seed: plan_ctx.schema_seed,
        resources: Arc::clone(&plan_ctx.input_resources),
        access: plan_ctx.access,
    };
    let mut bound = function.bind(&name.name, &probe_args, &host)?;
    resolve_source_schema(plan_ctx, &mut bound)?;
    let columns: Vec<SynthCol> = bound
        .columns
        .iter()
        .map(|c| SynthCol {
            name: c.name.clone(),
            collation: Collation::Binary,
            data_type: c.data_type.clone(),
            hidden: c.hidden,
            register: None,
        })
        .collect();
    let right_types: Vec<DataType> = columns.iter().map(|c| c.data_type.clone()).collect();
    let deterministic = !nondet.get()
        && bound
            .native_source()
            .is_ok_and(|src| src.is_deterministic());
    let mut correlated_cols = corr_cols.into_inner();
    correlated_cols.sort_unstable();
    correlated_cols.dedup();
    Ok(Source::lateral_source(
        exposed_name,
        columns,
        base_offset,
        LateralCompiled {
            right: LateralRight::TableFunction {
                name: name.name.clone(),
                function,
                args: lateral_args,
                resources: Arc::clone(&plan_ctx.input_resources),
                schema_seed: plan_ctx.schema_seed,
                insert_source: plan_ctx.insert_source,
            },
            right_types,
            correlated_cols,
            deterministic,
        },
    ))
}

struct PlanTableFunctionBindContext<'a> {
    catalog: &'a dyn Catalog,
    insert_source: bool,
    schema_seed: u64,
    resources: Arc<coordinator_functions::TableFunctionBindResources>,
    access: crate::StatementAccess<'a>,
}

impl coordinator_functions::TableFunctionBindContext for PlanTableFunctionBindContext<'_> {
    fn schema_seed(&self) -> u64 {
        self.schema_seed
    }

    fn user_files_root(&self) -> Option<std::path::PathBuf> {
        self.catalog.data_path().map(|path| path.join("user_files"))
    }

    fn playground_files_root(&self) -> Option<std::path::PathBuf> {
        self.catalog
            .data_path()
            .map(|path| coordinator_types::database_temp_dir(path, "playground-files"))
    }

    fn playground_files_namespace(&self) -> Option<String> {
        Some(coordinator_types::playground_user_directory(
            self.access.user,
        ))
    }

    fn insert_source(&self) -> bool {
        self.insert_source
    }

    fn resources(&self) -> Arc<coordinator_functions::TableFunctionBindResources> {
        Arc::clone(&self.resources)
    }

    fn check_external_source(&self, kind: &str) -> Result<()> {
        self.access
            .check_statement(crate::Privilege::System, "external", kind)
    }
}

/** Resolve schemas that belong to a query or catalog source without executing its rows. */
fn resolve_source_schema(ctx: &mut PlanCtx, bound: &mut BoundTableFunction) -> Result<()> {
    let columns = match &bound.source {
        TableFunctionSourceSpec::Query {
            select,
            explain: true,
            ..
        } => {
            let mut local = PlanCtx::with_access(
                ctx.registry,
                ctx.catalog,
                Arc::clone(&ctx.input_resources),
                ctx.access,
            );
            local.schema_seed = ctx.schema_seed;
            crate::compile::select::compile_select(&mut local, select)?;
            vec![TableFunctionColumn::new("explain", DataType::String)]
        }
        TableFunctionSourceSpec::Query {
            select,
            explain: false,
            fallback,
        } => {
            let mut local = PlanCtx::with_access(
                ctx.registry,
                ctx.catalog,
                Arc::clone(&ctx.input_resources),
                ctx.access,
            );
            local.schema_seed = ctx.schema_seed;
            match crate::compile::select::compile_select(&mut local, select) {
                Ok(relation) => relation
                    .names
                    .into_iter()
                    .zip(relation.types)
                    .map(|(name, data_type)| TableFunctionColumn::new(name, data_type))
                    .collect(),
                Err(error)
                    if fallback.is_some() && error.error_code() == ErrorCode::AccessDenied =>
                {
                    bind_fallback_source(ctx, fallback.as_ref().expect("fallback present"))?.columns
                }
                Err(error) => return Err(error),
            }
        }
        TableFunctionSourceSpec::Table { name, .. } => {
            let db = resolve_ref_db(ctx.catalog, name)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {}", qualified_table_name(name)),
                )
            })?;
            let table = ctx.catalog.table_in(db, &name.name)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {}", qualified_table_name(name)),
                )
            })?;
            check_table(ctx, db, table)?;
            table
                .columns
                .iter()
                .map(|column| TableFunctionColumn::new(&column.name, column.data_type.clone()))
                .collect()
        }
        TableFunctionSourceSpec::Nested { name, args, .. } => {
            bind_table_function(ctx, name, args)?.columns
        }
        TableFunctionSourceSpec::Merge { database, pattern } => {
            merge_columns(ctx, database.as_deref(), pattern)?
        }
        TableFunctionSourceSpec::Dictionary { name } => {
            let (_, table, _) = dictionary_source(ctx, name)?;
            table
                .columns
                .iter()
                .map(|column| TableFunctionColumn::new(&column.name, column.data_type.clone()))
                .collect()
        }
        _ => return Ok(()),
    };
    bound.columns = columns;
    Ok(())
}

/** Check SELECT permission after resolving an object's existence. */
fn check_table(ctx: &PlanCtx, db: DatabaseId, table: &TableDef) -> Result<()> {
    let database = ctx.catalog.database_name(db).unwrap_or("");
    ctx.access.check_table(database, &table.name)
}

/** Resolve a dictionary and the current table definition of its persistent source. */
fn dictionary_source<'a>(
    ctx: &'a PlanCtx,
    name: &QualifiedName,
) -> Result<(DatabaseId, &'a TableDef, &'a DictionaryDef)> {
    let catalog = ctx.catalog;
    let db = match name.schema.as_deref() {
        Some(schema) => catalog.db_of_schema(schema)?.ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownDatabase,
                format!("Database {schema} does not exist"),
            )
        })?,
        None => catalog.current_database(),
    };
    let dictionary = catalog.dictionary_in(db, &name.name)?.ok_or_else(|| {
        Error::new(
            ErrorCode::UnknownDictionary,
            format!("Dictionary {} not found", qualified_table_name(name)),
        )
    })?;
    let database_name = catalog.database_name(db).unwrap_or("");
    ctx.access
        .check_dictionary(database_name, &dictionary.name)?;
    let source = catalog
        .table_by_uuid(dictionary.source_uuid)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownTable,
                format!(
                    "Source table of dictionary {} is unavailable",
                    dictionary.name
                ),
            )
        })?;
    let source_db = catalog
        .db_of_schema(&source.storage.database_name)?
        .ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownDatabase,
                format!(
                    "Source database of dictionary {} is unavailable",
                    dictionary.name
                ),
            )
        })?;
    check_table(ctx, source_db, source)?;
    Ok((source_db, source, dictionary))
}

fn merge_columns(
    ctx: &PlanCtx,
    database: Option<&str>,
    pattern: &str,
) -> Result<Vec<TableFunctionColumn>> {
    let tables = matching_merge_tables(ctx, database, pattern)?;
    let mut columns: Vec<TableFunctionColumn> = Vec::new();
    for (_, table) in tables {
        for column in &table.columns {
            if let Some(existing) = columns
                .iter_mut()
                .find(|existing| existing.name.eq_ignore_ascii_case(&column.name))
            {
                existing.data_type = least_supertype(
                    &[existing.data_type.clone(), column.data_type.clone()],
                    SupertypeMode::Strict,
                )?;
            } else {
                columns.push(TableFunctionColumn::new(
                    &column.name,
                    column.data_type.clone(),
                ));
            }
        }
    }
    columns.push(TableFunctionColumn::new("_table", DataType::String));
    Ok(columns)
}

fn matching_merge_tables<'a>(
    ctx: &'a PlanCtx,
    database: Option<&str>,
    pattern: &str,
) -> Result<Vec<(DatabaseId, &'a TableDef)>> {
    let catalog = ctx.catalog;
    let expression = Regex::new(&format!("^(?:{pattern})$"))
        .map_err(|message| Error::new(ErrorCode::InvalidArgument, message))?;
    let db = match database {
        Some(name) => catalog.db_of_schema(name)?.ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownDatabase,
                format!("Database {name} does not exist"),
            )
        })?,
        None => catalog.current_database(),
    };
    let tables: Vec<_> = catalog
        .tables_in(db)?
        .into_iter()
        .filter(|table| expression.is_match(&table.name))
        .map(|table| {
            check_table(ctx, db, table)?;
            Ok((db, table))
        })
        .collect::<Result<_>>()?;
    if tables.is_empty() {
        return Err(Error::new(
            ErrorCode::CannotExtractTableStructure,
            "There are no tables satisfied provided regexp; specify table structure manually",
        ));
    }
    Ok(tables)
}

fn bind_fallback_source(ctx: &mut PlanCtx, arg: &TableFunctionArg) -> Result<BoundTableFunction> {
    match arg {
        TableFunctionArg::TableFunction { name, args } => bind_table_function(ctx, name, args),
        TableFunctionArg::Expr(Expr::Function {
            name,
            args: FunctionArgs::List(args),
            params,
            filter: None,
            over: None,
            ..
        }) if params.is_empty() => {
            let name = QualifiedName {
                schema: None,
                name: name.clone(),
            };
            let args: Vec<TableFunctionArg> =
                args.iter().cloned().map(TableFunctionArg::Expr).collect();
            bind_table_function(ctx, &name, &args)
        }
        _ => Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "Expected a table function after ELSE",
        )),
    }
}

/** Lower a bound source description to the generic executable plan for its capability. */
fn compile_table_source(
    ctx: &mut PlanCtx,
    bound: BoundTableFunction,
    source_id: Option<usize>,
) -> Result<PlanNode> {
    match bound.source.clone() {
        TableFunctionSourceSpec::Stream(_) => Ok(PlanNode::TableFunctionScan(TableFunctionScan {
            function: bound,
            columns: None,
            source: None,
            block_size: None,
        })),
        TableFunctionSourceSpec::Query {
            select,
            explain: true,
            ..
        } => crate::compile::explain::compile_explain(ctx, &select),
        TableFunctionSourceSpec::Query {
            select,
            explain: false,
            fallback,
        } => match crate::compile::select::compile_select(ctx, &select) {
            Ok(relation) => Ok(relation.node),
            Err(error) if fallback.is_some() && error.error_code() == ErrorCode::AccessDenied => {
                let fallback =
                    bind_fallback_source(ctx, fallback.as_ref().expect("fallback present"))?;
                compile_table_source(ctx, fallback, source_id)
            }
            Err(error) => Err(error),
        },
        TableFunctionSourceSpec::Table { name, repeat } => {
            let db = resolve_ref_db(ctx.catalog, &name)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {}", qualified_table_name(&name)),
                )
            })?;
            let table = ctx.catalog.table_in(db, &name.name)?.ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown table {}", qualified_table_name(&name)),
                )
            })?;
            check_table(ctx, db, table)?;
            let scan = PlanNode::SeqScan(SeqScan {
                columns: None,
                source: source_id,
                table: table.name.clone(),
                db,
                column_count: table.columns.len(),
                include_row_locator: false,
            });
            Ok(if repeat {
                PlanNode::Loop {
                    input: Box::new(scan),
                    column_count: bound.columns.len(),
                }
            } else {
                scan
            })
        }
        TableFunctionSourceSpec::Nested { name, args, repeat } => {
            let nested = bind_table_function(ctx, &name, &args)?;
            let input = compile_table_source(ctx, nested.clone(), source_id)?;
            Ok(if repeat {
                PlanNode::Loop {
                    input: Box::new(input),
                    column_count: nested.columns.len(),
                }
            } else {
                input
            })
        }
        TableFunctionSourceSpec::Merge { database, pattern } => {
            compile_merge(ctx, database.as_deref(), &pattern, &bound.columns)
        }
        TableFunctionSourceSpec::Dictionary { name } => {
            let (db, table, _) = dictionary_source(ctx, &name)?;
            Ok(PlanNode::SeqScan(SeqScan {
                columns: None,
                source: source_id,
                table: table.name.clone(),
                db,
                column_count: table.columns.len(),
                include_row_locator: false,
            }))
        }
        TableFunctionSourceSpec::Input => Ok(PlanNode::Input {
            columns: bound.columns,
        }),
    }
}

fn compile_merge(
    ctx: &mut PlanCtx,
    database: Option<&str>,
    pattern: &str,
    columns: &[TableFunctionColumn],
) -> Result<PlanNode> {
    let tables = matching_merge_tables(ctx, database, pattern)?;
    let column_types: Vec<DataType> = columns
        .iter()
        .map(|column| column.data_type.clone())
        .collect();
    let column_collations = vec![Collation::Binary; columns.len()];
    let mut branches = Vec::with_capacity(tables.len());
    for (db, table) in tables {
        let scan = PlanNode::SeqScan(SeqScan {
            columns: None,
            source: None,
            table: table.name.clone(),
            db,
            column_count: table.columns.len(),
            include_row_locator: false,
        });
        let mut expressions = Vec::with_capacity(columns.len());
        for column in columns {
            if column.name == "_table" {
                expressions.push(EvalExpr::Literal(Value::string(&table.name)));
                continue;
            }
            if let Some((index, source)) = table
                .columns
                .iter()
                .enumerate()
                .find(|(_, source)| source.name.eq_ignore_ascii_case(&column.name))
            {
                let value = EvalExpr::Column(index);
                if source.data_type == column.data_type {
                    expressions.push(value);
                } else {
                    expressions.push(EvalExpr::Cast {
                        caster: Arc::new(Caster::new(
                            &source.data_type,
                            &column.data_type,
                            CastMode::Cast,
                        )?),
                        operand: Box::new(value),
                    });
                }
            } else {
                expressions.push(EvalExpr::Literal(column.data_type.default_value()));
            }
        }
        branches.push(PlanNode::Project {
            input: Box::new(scan),
            exprs: expressions,
            types: columns
                .iter()
                .map(|column| column.data_type.clone())
                .collect(),
        });
    }
    let mut branches = branches.into_iter();
    let mut node = branches.next().ok_or_else(|| {
        Error::new(
            ErrorCode::InvalidArgument,
            "There are no tables satisfied provided regexp",
        )
    })?;
    for right in branches {
        node = PlanNode::SetOp(SetOp {
            op: SetOpKind::UnionAll,
            left: Box::new(node),
            right: Box::new(right),
            shared_input: None,
            column_types: column_types.clone(),
            column_collations: column_collations.clone(),
        });
    }
    Ok(node)
}

pub(crate) fn qualified_table_name(name: &QualifiedName) -> String {
    match &name.schema {
        Some(schema) => format!("{}.{}", schema, name.name),
        None => name.name.clone(),
    }
}

/**
 * Refuse writes to registered system tables, explicitly qualified or resolved through
 * the current database. Session temporary tables may shadow an unqualified builtin;
 * user-created tables in the system database remain writable.
 *
 * # Errors
 *
 * The builtin's operation refusal from [`coordinator_system::write_refusal`], or a
 * catalog lookup error when resolving temporary shadowing.
 *
 * # Examples
 *
 * ```ignore
 * let name = QualifiedName { schema: Some("system".into()), name: "table_catalog".into() };
 * assert_eq!(refuse_system_write(catalog, &name, SystemWrite::Insert).unwrap_err().error_code(), ErrorCode::ReadOnly);
 * ```
 */
pub(crate) fn refuse_system_write(
    catalog: &dyn Catalog,
    name: &QualifiedName,
    write: coordinator_system::SystemWrite,
) -> Result<()> {
    let explicit_system = name.schema.as_deref() == Some(coordinator_system::DATABASE);
    let current_system = name.schema.is_none()
        && catalog.current_database() == DatabaseId::SYSTEM
        && catalog.owner_db(&name.name)? != Some(DatabaseId::TEMPORARY);
    if (explicit_system || current_system) && coordinator_system::lookup(&name.name).is_some() {
        return Err(coordinator_system::write_refusal(&name.name, write));
    }
    Ok(())
}

pub(crate) fn resolve_ref_db(
    catalog: &dyn Catalog,
    name: &QualifiedName,
) -> Result<Option<DatabaseId>> {
    match name.schema.as_deref() {
        Some(schema) => catalog.db_of_schema(schema)?.map(Some).ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownDatabase,
                format!("Database {schema} does not exist"),
            )
        }),
        None => catalog.owner_db(&name.name),
    }
}

/**
 * Compute a derived table's output names and binary comparison metadata from its SELECT,
 * **catalog-only, no plan compilation** (so Phase 1 stays ctx-free and never touches
 * `select.rs`). Each column's type is [`pending_type`] until the body compiles.
 *
 * The count and names MUST match what [`crate::compile::select::compile_select`] later
 * produces for the same SELECT, because the derived source's register width is what the
 * outer scope binds against; [`compile_derived`] asserts the two agree. The naming
 * mirrors the projection compiler exactly:
 * * a compound (`UNION ALL`/…) takes its names from the leftmost operand (the `SetOp`
 *   convention: result names come from the left input), and a parenthesized query
 *   from its own body;
 * * a `VALUES` core names columns `column1`, `column2`, … ;
 * * a query core names each result column by its explicit alias, else the bare
 *   column's name, else the rendered expression text ([`output_column_name`]), and
 *   expands `*` / `table.*` against the inner FROM's catalog schemas, recursively
 *   resolving derived tables nested in that FROM.
 *
 * It is CTE-aware transitively: an inner `*` over a CTE reference expands through
 * [`resolve_table`], which consults the active CTE scope. This is also how the CTE
 * compiler ([`crate::compile::cte`]) derives a CTE's own output schema before the
 * column-name list (`WITH t(a,b) AS …`) is applied.
 *
 * A WITH-bearing inner SELECT (`FROM (WITH c AS … SELECT … FROM c)`) is handled here:
 * its own CTEs are registered (schema-only) for the duration of this computation so the
 * inner body can resolve them, mirroring the Phase-2 `compile_with` that follows. Without
 * this, Phase 1 would reject `FROM c` as an unknown table before Phase 2 ran.
 *
 * # Errors
 *
 * * `INTERNAL_ERROR` - a `VALUES` body has no rows (the parser never produces one).
 * * `UNKNOWN_COLUMN` or `AMBIGUOUS_COLUMN` - a result column names an unknown or
 *   ambiguous column.
 * * The errors of `*` / `t.*` expansion, of [`resolve_from`] for the inner FROM, and of
 *   registering the inner `WITH` clause's CTE schemas.
 * * Catalog lookup errors propagate unchanged.
 */
pub(crate) fn derived_schema(catalog: &dyn Catalog, select: &Select) -> Result<Vec<SynthCol>> {
    derived_schema_with(
        catalog,
        select,
        false,
        0,
        &Arc::new(coordinator_functions::TableFunctionBindResources::default()),
    )
}

pub(crate) fn derived_schema_with(
    catalog: &dyn Catalog,
    select: &Select,
    insert_source: bool,
    schema_seed: u64,
    resources: &Arc<coordinator_functions::TableFunctionBindResources>,
) -> Result<Vec<SynthCol>> {
    // Register a WITH-bearing subquery's CTE schemas for this computation only (popped when
    // `_cte_guard` drops). Phase 2 re-registers them with real plan ids via `compile_with`.
    let _cte_guard = match &select.with {
        Some(with) => Some(crate::compile::cte::push_cte_schemas(
            catalog, with, resources,
        )?),
        None => None,
    };
    let core = match leftmost_operand(&select.body) {
        LeftmostOperand::Core(core) => core,
        // A parenthesized query names the compound's columns as a whole query would, its
        // own `WITH` included.
        LeftmostOperand::Paren(inner) => {
            return derived_schema_with(catalog, inner, insert_source, schema_seed, resources);
        }
    };
    match core {
        SelectCore::Values { rows, .. } => {
            let width = rows
                .first()
                .ok_or_else(|| Error::internal("VALUES must have at least one row"))?
                .len();
            Ok((1..=width)
                .map(|i| synth_col(format!("column{i}"), pending_type()))
                .collect())
        }
        SelectCore::Query {
            columns,
            from,
            array_joins,
            ..
        } => {
            // Resolve the inner FROM's sources (catalog-only) so `*` / `table.*` expand
            // against the same columns Phase 2's projection will see. The coalesced list
            // makes an inner unqualified `*` over a NATURAL/USING join drop the right copy
            // of each shared column, so the derived table's width matches Phase 2 exactly.
            static BUILTINS: std::sync::OnceLock<coordinator_functions::FunctionRegistry> =
                std::sync::OnceLock::new();
            let registry = BUILTINS.get_or_init(coordinator_functions::FunctionRegistry::builtins);
            let mut local = PlanCtx::with_resources(registry, catalog, Arc::clone(resources));
            local.insert_source = insert_source;
            local.schema_seed = schema_seed;
            let (mut sources, coalesced) = resolve_from(catalog, from, 0, Some(&mut local))?;
            let mut aj_base = sources
                .iter()
                .map(|s| s.base() + s.width())
                .max()
                .unwrap_or(0);
            for aj in array_joins {
                let mut extra = Vec::new();
                {
                    let aj_scope = Scope {
                        sources: &sources,
                        coalesced: &coalesced,
                        parent: None,
                        grouping: None,
                        saw_correlated: None,
                        correlated_cols: None,
                        nondeterministic: None,
                        windowing: None,
                        set_returning: None,
                        udf_frame: None,
                    };
                    for item in &aj.items {
                        let col_collation = match &item.expr {
                            Expr::Column { table, name, .. } => aj_scope
                                .try_resolve_column(table.as_deref(), name)?
                                .map(|rc| rc.collation)
                                .unwrap_or(Collation::Binary),
                            _ => Collation::Binary,
                        };
                        if let Some(alias) = &item.alias {
                            extra.push(SynthCol {
                                name: alias.clone(),
                                collation: col_collation,
                                data_type: pending_type(),
                                hidden: false,
                                register: Some(aj_base),
                            });
                        } else if !matches!(&item.expr, Expr::Column { .. }) {
                            extra.push(SynthCol {
                                name: output_column_name(&aj_scope, &item.expr),
                                collation: col_collation,
                                data_type: pending_type(),
                                hidden: false,
                                register: Some(aj_base),
                            });
                        }
                        aj_base += 1;
                    }
                }
                if !extra.is_empty() {
                    sources.push(Source::derived(String::new(), extra, aj_base));
                }
            }
            let scope = Scope {
                sources: &sources,
                coalesced: &coalesced,
                parent: None,
                grouping: None,
                saw_correlated: None,
                correlated_cols: None,
                nondeterministic: None,
                windowing: None,
                set_returning: None,
                udf_frame: None,
            };
            let mut out = Vec::new();
            for col in columns {
                match col {
                    ResultColumn::Expr { expr, alias } => {
                        // Types and expression validity are resolved when the body compiles.
                        let name = alias
                            .clone()
                            .unwrap_or_else(|| output_column_name(&scope, expr));
                        let collation = crate::bind::scope::expr_collation(&scope, expr)?;
                        out.push(synth_col_collated(name, collation));
                    }
                    ResultColumn::Star(mods) => {
                        let expanded = scope.expand_star_cols(None)?;
                        let names: Vec<String> =
                            expanded.iter().map(|(n, _, _)| n.clone()).collect();
                        crate::compile::aggregate::validate_star_modifiers(&names, mods)?;
                        for (name, collation, _) in expanded {
                            if !mods.exclude.iter().any(|ex| ex.eq_ignore_ascii_case(&name)) {
                                out.push(synth_col_collated(name, collation));
                            }
                        }
                    }
                    ResultColumn::TableStar(t, mods) => {
                        let expanded = scope.expand_star_cols(Some(t))?;
                        let names: Vec<String> =
                            expanded.iter().map(|(n, _, _)| n.clone()).collect();
                        crate::compile::aggregate::validate_star_modifiers(&names, mods)?;
                        for (name, collation, _) in expanded {
                            if !mods.exclude.iter().any(|ex| ex.eq_ignore_ascii_case(&name)) {
                                out.push(synth_col_collated(name, collation));
                            }
                        }
                    }
                }
            }
            Ok(out)
        }
    }
}

/** The leftmost operand of a SELECT body, as [`leftmost_operand`] finds it. */
enum LeftmostOperand<'a> {
    /** A query or VALUES core. */
    Core(&'a SelectCore),
    /** A parenthesized query. */
    Paren(&'a Select),
}

/**
 * The leftmost operand of a (possibly compound) SELECT body: a query/VALUES core or a
 * parenthesized query. A compound's result names come from its leftmost operand, so
 * walking `left` until a non-compound node reaches the operand whose names the
 * compound exposes.
 */
fn leftmost_operand(mut body: &SelectBody) -> LeftmostOperand<'_> {
    loop {
        match body {
            SelectBody::Select(core) => return LeftmostOperand::Core(core),
            SelectBody::Paren(inner) => return LeftmostOperand::Paren(inner),
            SelectBody::Compound { left, .. } => body = left,
        }
    }
}

/**
 * The type a derived column has before its body is compiled: `Nothing`, the bottom type.
 * [`derived_schema`] computes names and collations only, and compiling the body
 * ([`compile_derived`], `view::compile_view`, `cte::register_cte`) replaces it with the
 * body's column type before any expression over the column is bound. Only the ctx-free
 * Phase 1 sees it — to size and name a derived source, and to pair NATURAL/USING
 * columns, where `Nothing` adds nothing to a least supertype.
 */
pub(crate) fn pending_type() -> DataType {
    DataType::Nothing
}

/**
 * A synthetic column with a known type and binary comparison metadata, as used
 * by VALUES columns.
 */
fn synth_col(name: String, data_type: DataType) -> SynthCol {
    SynthCol {
        name,
        collation: Collation::Binary,
        data_type,
        hidden: false,
        register: None,
    }
}

/**
 * A synthetic query-result column with comparison metadata and a type left pending
 * until its body compiles ([`pending_type`]).
 */
fn synth_col_collated(name: String, collation: Collation) -> SynthCol {
    SynthCol {
        name,
        collation,
        data_type: pending_type(),
        hidden: false,
        register: None,
    }
}

// ---------------------------------------------------------------------------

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
            let (node, _residual) =
                build_source_leaf(ctx, scope, catalog, tos, src, base_offset, None)?;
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
    let (right, _residual) =
        build_source_leaf(ctx, scope, catalog, tos, right_src, base_offset, None)?;
    let (strategy, on) =
        choose_join_strategy_for(join_type, on, base_offset, left_width, right_width)?;
    Ok((right, strategy, on))
}

fn build_source_leaf(
    ctx: &mut PlanCtx,
    _scope: &Scope,
    catalog: &dyn Catalog,
    tos: &TableOrSubquery,
    src: &Source,
    base_offset: usize,
    pred: Option<EvalExpr>,
) -> Result<(PlanNode, Option<EvalExpr>)> {
    match src {
        // key terms read only this table's registers (`base + i`) and values of no column,
        // so an outer register is never mistaken for a key column. The leaf names the
        // source, so the pass run after every clause is bound sets the columns it reads.
        Source::BaseTable {
            table,
            base,
            db,
            used,
            ..
        } if takes_sorting_key_scan(table) => {
            let pred = apply_sample_predicate(ctx, tos, src, table, *db, pred)?;
            let indexes = super::skipping::filters(ctx, table, *base, pred.iter())?;
            let partition_filter = super::partition::filters(ctx, table, *base, pred.iter())?;
            let mut access = sorting_key_access(table, *db, pred, *base, Some(used.id()));
            if let PlanNode::SortingKeyScan(scan) = &mut access.node {
                scan.indexes = indexes
                    .into_iter()
                    .filter(|filter| !super::skipping::redundant_ordered_union(filter, scan))
                    .collect();
                scan.partition_filter = partition_filter;
            }
            Ok((access.node, access.residual))
        }
        Source::BaseTable {
            table,
            base,
            db,
            used,
            ..
        } => {
            let pred = apply_sample_predicate(ctx, tos, src, table, *db, pred)?;
            // This access planner expects table-local registers. A correlated table
            // starts after the outer prefix, so keep its predicate as a residual
            // rather than mistaking an outer register for a local access key.
            if *base != 0 {
                let node = PlanNode::SeqScan(SeqScan {
                    columns: None,
                    source: Some(used.id()),
                    table: table.name.clone(),
                    db: *db,
                    column_count: table.columns.len(),
                    include_row_locator: false,
                });
                return Ok((node, pred));
            }
            let mut access = plan_table_access(catalog, table, *db, pred)?;
            if let PlanNode::SeqScan(scan) = &mut access.node {
                scan.source = Some(used.id());
            }
            Ok((access.node, access.residual))
        }
        // A table of the `system` database: a `SystemTableScan` that lists only the
        // objects the `WHERE` names in its key columns. The whole `pred` stays the
        // residual (the terms only narrow the listing). The pass run after every clause
        // is bound sets the columns it computes from the source's `ColumnUse`.
        Source::Derived {
            system: Some(system),
            base,
            ..
        } => {
            let mut scan = SystemTableScan {
                table: system.table,
                column_count: src.width(),
                keys: Vec::new(),
                columns: None,
                source: system.used.id(),
            };
            if let Some(pred) = &pred {
                let mut conjuncts = Vec::new();
                conjuncts_of(pred, &mut conjuncts);
                add_system_keys(&mut scan, conjuncts, *base);
            }
            Ok((PlanNode::SystemTableScan(scan), pred))
        }
        Source::Derived {
            lateral: Some(compiled),
            ..
        } => Ok((
            PlanNode::LateralJoin(Box::new(LateralJoin {
                left: PlanNode::SingleRow,
                left_width: 0,
                right: compiled.right.clone(),
                right_width: src.width(),
                right_types: compiled.right_types.clone(),
                join_type: JoinType::Cross,
                on: None,
                right_fill: Vec::new(),
                correlated_cols: compiled.correlated_cols.clone(),
                deterministic: compiled.deterministic,
            })),
            pred,
        )),
        // Inline views and derived tables are compiled for one reference at base 0. Inside a
        // correlated subquery (`base_offset > 0`), keep `CteScan` so its standalone 0-based body
        // does not collide with or drop the prepended outer prefix.
        Source::Derived {
            materialized: Some(id),
            ..
        } if base_offset > 0 => Ok((
            PlanNode::CteScan {
                id: *id,
                column_count: src.width(),
            },
            pred,
        )),
        Source::Derived {
            materialized: Some(id),
            ..
        } => {
            let body = match ctx.ctes.get(*id) {
                Some(CtePlan::Materialized { body, .. }) => body.clone(),
                _ => {
                    return Err(Error::internal(
                        "an inline derived source references a missing materialized body",
                    ));
                }
            };
            match pred {
                Some(pred)
                    if coordinator_expr::column_refs(&pred)
                        .iter()
                        .all(|&register| register < src.width()) =>
                {
                    Ok((inline_derived_filter(ctx, body, pred)?, None))
                }
                other => Ok((body, other)),
            }
        }
        // Any other derived source is a CTE reference (`FROM cte_name`, a `Table`), whose
        // leaf is a `CteScan` over the PRE-REGISTERED [`CtePlan`] (Phase 1 already recorded
        // the id/kind) or a `RecursiveScan` when it is the recursive CTE's own step
        // self-reference, or a table-valued function. Neither consumes a predicate.
        Source::Derived {
            materialized: None, ..
        } => match tos {
            TableOrSubquery::Table { name, .. } => {
                // Precedence MUST match Phase 1 (`resolve_table`): an unqualified name may
                // be shadowed by a CTE, but a schema-qualified `db.name` is always a schema
                // object (a CTE has no schema), so it skips the CTE check in BOTH phases.
                // Without this gate a qualified `main.v` that also names an in-scope CTE
                // would resolve to the VIEW in Phase 1 yet scan the CTE's body here in
                // Phase 2 — a silent wrong-body scan (the width fence only guards the
                // neither-CTE-nor-view case, not the ambiguous both case).
                if name.schema.is_none()
                    && let Some(cte) = crate::compile::cte::lookup_cte(&name.name)
                {
                    let column_count = src.width();
                    let node = match cte.leaf {
                        crate::compile::cte::CteLeaf::Scan(id) => {
                            PlanNode::CteScan { id, column_count }
                        }
                        crate::compile::cte::CteLeaf::Recursive => {
                            PlanNode::RecursiveScan { column_count }
                        }
                        // A schema-only entry is a Phase-1 placeholder (see `push_cte_schemas`)
                        // that must be popped before Phase 2; reaching it here means a WITH scope
                        // outlived its schema computation — a bug, not a user error.
                        crate::compile::cte::CteLeaf::SchemaOnly => {
                            return Err(Error::internal(format!(
                                "CTE {} is a Phase-1 schema-only entry at Phase 2",
                                name.name
                            )));
                        }
                        // Phase 1 (`resolve_table`) already refused the reference.
                        crate::compile::cte::CteLeaf::Forbidden(op) => {
                            return Err(crate::compile::cte::recursive_operator_error(
                                &name.name, op,
                            ));
                        }
                    };
                    return Ok((node, pred));
                }
                // Not a CTE: a view, which Phase 1 compiles whenever it resolves with a
                // context, so reaching here means a FROM was built without that pass.
                Err(Error::internal(format!(
                    "{} resolved to an uncompiled derived source in Phase 1 but is not a CTE",
                    name.name
                )))
            }
            TableOrSubquery::TableFunction { name, args, .. } => {
                let bound = match src {
                    Source::Derived {
                        function: Some(bound),
                        ..
                    } => bound.clone(),
                    _ => bind_table_function(ctx, name, args)?,
                };
                if bound.columns.len() != src.width() {
                    return Err(Error::internal(
                        "table function schema width changed between FROM resolution phases",
                    ));
                }
                let source_id = match src {
                    Source::Derived { used, .. } => Some(used.id()),
                    _ => None,
                };
                let mut node = compile_table_source(ctx, bound, source_id)?;
                let mut leaf = &mut node;
                while let PlanNode::Loop { input, .. } = leaf {
                    leaf = input;
                }
                if let (PlanNode::TableFunctionScan(scan), Source::Derived { used, .. }) =
                    (leaf, src)
                {
                    scan.source = Some(used.id());
                }
                Ok((node, pred))
            }
            _ => Err(Error::internal(
                "a FROM subquery reached Phase 2 uncompiled; resolve_from compiles it with a context",
            )),
        },
    }
}

fn inline_derived_filter(
    ctx: &mut PlanCtx,
    node: PlanNode,
    predicate: EvalExpr,
) -> Result<PlanNode> {
    match node {
        PlanNode::Project {
            input,
            exprs,
            types,
        } if exprs.iter().all(|expr| matches!(expr, EvalExpr::Column(_)))
            && coordinator_expr::column_refs(&predicate)
                .iter()
                .all(|register| *register < exprs.len()) =>
        {
            let mut mapped = predicate;
            coordinator_expr::replace_columns(&mut mapped, &mut |register| {
                exprs.get(register).cloned()
            });
            let input = inline_derived_filter(ctx, *input, mapped)?;
            Ok(PlanNode::Project {
                input: Box::new(input),
                exprs,
                types,
            })
        }
        PlanNode::Filter {
            input,
            predicate: inner,
        } => {
            if let PlanNode::SortingKeyScan(scan) = *input {
                if scan.key.is_empty()
                    && scan.projection_keys.is_empty()
                    && scan.aggregate_projection.is_none()
                    && scan.null_maps.is_empty()
                    && scan.lengths.is_empty()
                    && scan.indexes.is_empty()
                    && scan.vector.is_none()
                    && scan.text.is_none()
                    && scan.qbit.is_none()
                {
                    let table = ctx.catalog.table_in(scan.db, &scan.table)?.ok_or_else(|| {
                        Error::internal("an inlined scan references a missing table")
                    })?;
                    let existing_prewhere = scan.prewhere;
                    let mut existing_partition_filter = scan.partition_filter;
                    let extra_partition = super::partition::filters(ctx, table, 0, [&predicate])?;
                    existing_partition_filter.extend(extra_partition);
                    let access =
                        sorting_key_access(table, scan.db, Some(predicate), 0, scan.source);
                    let PlanNode::SortingKeyScan(mut rewritten) = access.node else {
                        unreachable!("sorting_key_access returns a sorting-key scan")
                    };
                    rewritten.columns = scan.columns;
                    rewritten.prewhere = match (existing_prewhere, rewritten.prewhere) {
                        (Some(left), Some(right)) => {
                            Some(EvalExpr::And(Box::new(left), Box::new(right)))
                        }
                        (left, right) => left.or(right),
                    };
                    rewritten.partition_filter = existing_partition_filter;
                    let filtered = PlanNode::Filter {
                        input: Box::new(PlanNode::SortingKeyScan(rewritten)),
                        predicate: inner,
                    };
                    return Ok(match access.residual {
                        Some(residual) => PlanNode::Filter {
                            input: Box::new(filtered),
                            predicate: residual,
                        },
                        None => filtered,
                    });
                }
                return Ok(PlanNode::Filter {
                    input: Box::new(PlanNode::Filter {
                        input: Box::new(PlanNode::SortingKeyScan(scan)),
                        predicate: inner,
                    }),
                    predicate,
                });
            }
            Ok(PlanNode::Filter {
                input: Box::new(PlanNode::Filter {
                    input,
                    predicate: inner,
                }),
                predicate,
            })
        }
        PlanNode::SortingKeyScan(scan)
            if scan.projection_keys.is_empty()
                && scan.aggregate_projection.is_none()
                && scan.null_maps.is_empty()
                && scan.lengths.is_empty()
                && scan.indexes.is_empty()
                && scan.vector.is_none()
                && scan.text.is_none()
                && scan.qbit.is_none() =>
        {
            let table = ctx
                .catalog
                .table_in(scan.db, &scan.table)?
                .ok_or_else(|| Error::internal("an inlined scan references a missing table"))?;
            let existing_key = scan.key;
            let existing_prewhere = scan.prewhere;
            let mut existing_partition_filter = scan.partition_filter;
            let extra_partition = super::partition::filters(ctx, table, 0, [&predicate])?;
            existing_partition_filter.extend(extra_partition);
            let access = sorting_key_access(table, scan.db, Some(predicate), 0, scan.source);
            let PlanNode::SortingKeyScan(mut rewritten) = access.node else {
                unreachable!("sorting_key_access returns a sorting-key scan")
            };
            rewritten.columns = scan.columns;
            if !existing_key.is_empty() {
                rewritten.key = existing_key;
            }
            rewritten.prewhere = match (existing_prewhere, rewritten.prewhere) {
                (Some(left), Some(right)) => Some(EvalExpr::And(Box::new(left), Box::new(right))),
                (left, right) => left.or(right),
            };
            rewritten.partition_filter = existing_partition_filter;
            match access.residual {
                Some(predicate) => Ok(PlanNode::Filter {
                    input: Box::new(PlanNode::SortingKeyScan(rewritten)),
                    predicate,
                }),
                None => Ok(PlanNode::SortingKeyScan(rewritten)),
            }
        }
        input => Ok(PlanNode::Filter {
            input: Box::new(input),
            predicate,
        }),
    }
}

/**
 * Compile a SQL user-defined table function (`CREATE [TEMPORARY] FUNCTION ... RETURNS TABLE`)
 * as a parameterized inline derived table, preserving full predicate and column pushdown.
 */
fn resolve_sql_udtf<'a>(
    _catalog: &'a dyn Catalog,
    ctx: &mut Option<&mut PlanCtx>,
    udf: &'a UserFunctionDef,
    args: &[TableFunctionArg],
    alias: Option<&str>,
    base_offset: usize,
) -> Result<Source<'a>> {
    let (parameters, returns, body) = match &udf.kind {
        UserFunctionKind::Table {
            parameters,
            returns,
            body,
        } => (parameters, returns, body),
        _ => {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                format!("Function {}() is not a table function", udf.name),
            ));
        }
    };
    if args.len() != parameters.len() {
        return Err(Error::new(
            ErrorCode::WrongArgumentCount,
            format!(
                "wrong number of arguments to table function {}(): expected {}, got {}",
                udf.name,
                parameters.len(),
                args.len()
            ),
        ));
    }
    let exposed_name = alias.unwrap_or(&udf.name).to_owned();
    let columns: Vec<SynthCol> = returns
        .iter()
        .map(|col| SynthCol {
            name: col.name.clone(),
            collation: Collation::Binary,
            data_type: col.data_type.clone(),
            hidden: false,
            register: None,
        })
        .collect();
    let Some(plan_ctx) = ctx.as_deref_mut().filter(|c| !c.schema_only) else {
        return Ok(Source::derived(exposed_name, columns, base_offset));
    };
    if plan_ctx.udf_stack.iter().any(|active| active == &udf.name) {
        return Err(Error::new(
            ErrorCode::CircularReference,
            format!(
                "Recursive user-defined table function {} is not allowed",
                udf.name
            ),
        ));
    }
    if plan_ctx.udf_stack.len() >= crate::bind::user_function::MAX_UDF_DEPTH {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!(
                "User-defined function nesting depth exceeded at {}",
                udf.name
            ),
        ));
    }

    let empty = Scope::empty();
    let bindings = bind_udtf_arguments(&empty, plan_ctx, &udf.name, parameters, args)?;
    plan_ctx.udf_stack.push(udf.name.clone());
    plan_ctx.udtf_params.push(bindings);
    let _iso = crate::compile::cte::IsolatedCteScope::enter();
    let compiled = crate::compile::select::compile_select(plan_ctx, body);
    plan_ctx.udtf_params.pop();
    plan_ctx.udf_stack.pop();
    let rel = compiled?;

    let node = coerce_udtf_output(plan_ctx, &udf.name, rel.node, &rel.types, returns)?;
    let id = plan_ctx.ctes.len();
    plan_ctx.ctes.push(CtePlan::Materialized {
        name: exposed_name.clone(),
        column_count: returns.len(),
        body: node,
    });
    Ok(Source::materialized(exposed_name, columns, base_offset, id))
}

/**
 * Compile a `LATERAL` SQL user-defined table function (`LATERAL my_udtf(t.col, ...)`)
 * as a correlated [`LateralRight::Subquery`] with strict lexical isolation.
 */
#[allow(clippy::too_many_arguments)]
fn resolve_lateral_sql_udtf<'a>(
    _catalog: &'a dyn Catalog,
    ctx: &mut Option<&mut PlanCtx>,
    udf: &'a UserFunctionDef,
    args: &[TableFunctionArg],
    exposed_name: &str,
    base_offset: usize,
    parent: Option<&Scope>,
    left_sources: &[Source<'a>],
    coalesced: &[Coalesced],
) -> Result<Source<'a>> {
    let (parameters, returns, body) = match &udf.kind {
        UserFunctionKind::Table {
            parameters,
            returns,
            body,
        } => (parameters, returns, body),
        _ => {
            return Err(Error::new(
                ErrorCode::FunctionMisuse,
                format!("Function {}() is not a table function", udf.name),
            ));
        }
    };
    if args.len() != parameters.len() {
        return Err(Error::new(
            ErrorCode::WrongArgumentCount,
            format!(
                "wrong number of arguments to table function {}(): expected {}, got {}",
                udf.name,
                parameters.len(),
                args.len()
            ),
        ));
    }
    let columns: Vec<SynthCol> = returns
        .iter()
        .map(|col| SynthCol {
            name: col.name.clone(),
            collation: Collation::Binary,
            data_type: col.data_type.clone(),
            hidden: false,
            register: None,
        })
        .collect();
    let Some(plan_ctx) = ctx.as_deref_mut().filter(|c| !c.schema_only) else {
        return Ok(Source::derived(
            exposed_name.to_owned(),
            columns,
            base_offset,
        ));
    };
    if plan_ctx.udf_stack.iter().any(|active| active == &udf.name) {
        return Err(Error::new(
            ErrorCode::CircularReference,
            format!(
                "Recursive user-defined table function {} is not allowed",
                udf.name
            ),
        ));
    }
    if plan_ctx.udf_stack.len() >= crate::bind::user_function::MAX_UDF_DEPTH {
        return Err(Error::new(
            ErrorCode::FunctionMisuse,
            format!(
                "User-defined function nesting depth exceeded at {}",
                udf.name
            ),
        ));
    }

    let saw_corr = Cell::new(false);
    let corr_cols = RefCell::new(Vec::new());
    let nondet = Cell::new(false);
    let lateral_scope = Scope {
        sources: left_sources,
        coalesced,
        parent,
        grouping: None,
        saw_correlated: Some(&saw_corr),
        correlated_cols: Some(&corr_cols),
        nondeterministic: Some(&nondet),
        windowing: None,
        set_returning: None,
        udf_frame: None,
    };
    let bindings = bind_udtf_arguments(&lateral_scope, plan_ctx, &udf.name, parameters, args)?;
    for (_, b) in &bindings {
        let refs = coordinator_expr::column_refs(&b.expr);
        if !refs.is_empty() {
            saw_corr.set(true);
            corr_cols.borrow_mut().extend(refs);
        }
    }

    plan_ctx.udf_stack.push(udf.name.clone());
    plan_ctx.udtf_params.push(bindings);
    let _iso = crate::compile::cte::IsolatedCteScope::enter();
    // Pass `parent = None` with `base_offset` so the UDTF body cannot read unpassed outer
    // columns while outer parameter expressions (`0..base_offset`) remain register-aligned.
    let compiled = crate::compile::select::compile_select_scoped(
        plan_ctx,
        body,
        None,
        base_offset,
        Some(&saw_corr),
        Some(&corr_cols),
        Some(&nondet),
    );
    plan_ctx.udtf_params.pop();
    plan_ctx.udf_stack.pop();
    let rel = compiled?;

    let node = coerce_udtf_output(plan_ctx, &udf.name, rel.node, &rel.types, returns)?;
    let right_types: Vec<DataType> = returns.iter().map(|c| c.data_type.clone()).collect();
    let mut correlated_cols = corr_cols.into_inner();
    correlated_cols.sort_unstable();
    correlated_cols.dedup();
    let deterministic = !nondet.get()
        && !crate::compile::select::plan_reaches_materialized_body(&node)
        && !crate::compile::select::plan_reads_working_table(&node, &plan_ctx.ctes);
    Ok(Source::lateral_source(
        exposed_name.to_owned(),
        columns,
        base_offset,
        LateralCompiled {
            right: LateralRight::Subquery(Box::new(node)),
            right_types,
            correlated_cols,
            deterministic,
        },
    ))
}

fn bind_udtf_arguments(
    scope: &Scope,
    ctx: &mut PlanCtx,
    fn_name: &str,
    parameters: &[UserFunctionParam],
    args: &[TableFunctionArg],
) -> Result<Vec<(String, crate::bind::Bound)>> {
    let mut bindings = Vec::with_capacity(parameters.len());
    for (param, arg) in parameters.iter().zip(args) {
        let TableFunctionArg::Expr(expr) = arg else {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("Table function {fn_name}() requires scalar expression arguments"),
            ));
        };
        let bound = bind_typed(scope, ctx, expr)?;
        let coerced =
            crate::bind::user_function::cast_bound_to_type(bound, &param.data_type, ctx.registry)?;
        bindings.push((param.name.clone(), coerced));
    }
    Ok(bindings)
}

fn coerce_udtf_output(
    ctx: &PlanCtx,
    fn_name: &str,
    node: PlanNode,
    actual_types: &[DataType],
    returns: &[UserFunctionParam],
) -> Result<PlanNode> {
    if actual_types.len() != returns.len() {
        return Err(Error::new(
            ErrorCode::ColumnCountMismatch,
            format!(
                "Table function {fn_name}() RETURNS TABLE declares {} columns, but SELECT produces {}",
                returns.len(),
                actual_types.len()
            ),
        ));
    }
    let needs_cast = actual_types
        .iter()
        .zip(returns)
        .any(|(actual, ret)| *actual != ret.data_type);
    if !needs_cast {
        return Ok(node);
    }
    let mut exprs = Vec::with_capacity(returns.len());
    let mut types = Vec::with_capacity(returns.len());
    for (i, (actual, ret)) in actual_types.iter().zip(returns).enumerate() {
        let col_bound = crate::bind::Bound::new(EvalExpr::Column(i), actual.clone());
        let coerced = crate::bind::user_function::cast_bound_to_type(
            col_bound,
            &ret.data_type,
            ctx.registry,
        )?;
        exprs.push(coerced.expr);
        types.push(coerced.ty);
    }
    Ok(PlanNode::Project {
        input: Box::new(node),
        exprs,
        types,
    })
}

fn compile_derived(
    ctx: &mut PlanCtx,
    select: &Select,
    exposed_name: &str,
    columns: &mut [SynthCol],
) -> Result<usize> {
    let column_count = columns.len();
    let rel = crate::compile::select::compile_select(ctx, select)?;
    // Phase-1 (`derived_schema`, catalog-only naming) and Phase-2 (the real projection
    // compiler) count the output columns by SEPARATE paths; they agree today because both
    // delegate to the same leaf helpers, but a projection feature added to one and not the
    // other would emit a `CteScan` whose width disagrees with the registers the outer scope
    // binds (`Column(base+i)`), silently mis-sizing rows in a release build. This is
    // once-per-derived-table plan-time work (off the hot path), so fail closed with a hard
    // error rather than a debug-only assert.
    if rel.names.len() != column_count {
        return Err(Error::internal(format!(
            "derived table Phase-1 schema width ({column_count}) \
             != compiled body width ({})",
            rel.names.len()
        )));
    }
    for (col, ty) in columns.iter_mut().zip(rel.types) {
        col.data_type = ty;
    }
    // Capture the id AFTER the inner compile (nested derived tables pushed their own
    // CtePlans first).
    let id = ctx.ctes.len();
    ctx.ctes.push(CtePlan::Materialized {
        name: exposed_name.to_string(),
        column_count,
        body: rel.node,
    });
    Ok(id)
}

struct JoinRanges {
    left: std::ops::Range<usize>,

    right: std::ops::Range<usize>,
}

impl JoinRanges {
    /** The two windows for a join whose combined row starts at `base_offset`. */
    fn new(base_offset: usize, left_width: usize, right_width: usize) -> Self {
        let left = base_offset..base_offset + left_width;
        let right = left.end..left.end + right_width;
        JoinRanges { left, right }
    }
}

/**
 * Which side of the join an `on` operand reads. Only a single-sided operand can be a
 * hash key: `LeftOnly` is probed against the standalone left row, `RightOnly` (after
 * rebasing) against the standalone right row.
 */
#[derive(Clone, Copy, PartialEq, Eq)]
enum KeySide {
    /** ≥1 column, ALL within the left range (and nothing else). */
    LeftOnly,
    /** ≥1 column, ALL within the right range (and nothing else). */
    RightOnly,
    /**
     * A constant (no columns), a mix of both sides, an out-of-range/outer reference,
     * or any subquery — none of which is a usable single-sided hash key.
     */
    Neither,
}

fn choose_join_strategy_for(
    join_type: &JoinType,
    on: Option<EvalExpr>,
    base_offset: usize,
    left_width: usize,
    right_width: usize,
) -> Result<(JoinStrategy, Option<EvalExpr>)> {
    if matches!(join_type, JoinType::Asof | JoinType::AsofLeft) {
        return choose_asof_strategy(on, base_offset, left_width, right_width);
    }
    Ok(choose_join_strategy(
        on,
        base_offset,
        left_width,
        right_width,
    ))
}

fn choose_asof_strategy(
    on: Option<EvalExpr>,
    base_offset: usize,
    left_width: usize,
    right_width: usize,
) -> Result<(JoinStrategy, Option<EvalExpr>)> {
    let Some(on) = on else {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "ASOF JOIN requires an ON or USING clause with an inequality condition",
        ));
    };
    let ranges = JoinRanges::new(base_offset, left_width, right_width);
    let right_shift = base_offset + left_width;

    let mut conjuncts = Vec::new();
    flatten_conjuncts(&on, &mut conjuncts);
    let mut left_eq_keys = Vec::new();
    let mut right_eq_keys = Vec::new();
    let mut eq_key_types = Vec::new();
    let mut eq_key_collations = Vec::new();
    let mut ineq: Option<AsofIneqKey> = None;
    let mut residual: Vec<&EvalExpr> = Vec::new();

    for c in conjuncts {
        if let Some(key) = equijoin_key(c, &ranges, right_shift) {
            left_eq_keys.push(key.left);
            right_eq_keys.push(key.right);
            eq_key_types.push(key.ty);
            eq_key_collations.push(key.collation);
        } else if let Some(key) = asof_ineq_key(c, &ranges, right_shift) {
            if ineq.is_some() {
                return Err(Error::new(
                    ErrorCode::InvalidDefinition,
                    "ASOF JOIN supports exactly one inequality condition (<, <=, >, >=) between the left and right tables",
                ));
            }
            ineq = Some(key);
        } else {
            residual.push(c);
        }
    }

    let Some(ineq) = ineq else {
        return Err(Error::new(
            ErrorCode::InvalidDefinition,
            "ASOF JOIN requires an inequality condition (<, <=, >, >=) between the left and right tables",
        ));
    };

    let residual = rebuild_conjunction(residual.into_iter().cloned().collect());
    Ok((
        JoinStrategy::Asof {
            left_eq_keys,
            right_eq_keys,
            eq_key_types,
            eq_key_collations,
            left_ineq_key: ineq.left,
            right_ineq_key: ineq.right,
            ineq_op: ineq.op,
            ineq_type: ineq.ty,
            ineq_collation: ineq.collation,
        },
        residual,
    ))
}

pub(crate) fn choose_join_strategy(
    on: Option<EvalExpr>,
    base_offset: usize,
    left_width: usize,
    right_width: usize,
) -> (JoinStrategy, Option<EvalExpr>) {
    let Some(on) = on else {
        return (JoinStrategy::NestedLoop, None);
    };
    let ranges = JoinRanges::new(base_offset, left_width, right_width);

    // The right side is built with no outer prefix. Rebase its keys from the combined
    // [outer ++ left ++ right] registers to its standalone row beginning at zero.
    let right_shift = base_offset + left_width;

    // Partition the conjuncts: hash keys vs residual. The residual is captured as borrows
    // and cloned ONLY in the Hash branch, so the common NestedLoop path returns the full
    // `on` by move with no clone.
    let mut conjuncts = Vec::new();
    flatten_conjuncts(&on, &mut conjuncts);
    let mut left_keys = Vec::new();
    let mut right_keys = Vec::new();
    let mut key_types = Vec::new();
    let mut key_collations = Vec::new();
    let mut residual: Vec<&EvalExpr> = Vec::new();
    for c in conjuncts {
        match equijoin_key(c, &ranges, right_shift) {
            Some(key) => {
                left_keys.push(key.left);
                right_keys.push(key.right);
                key_types.push(key.ty);
                key_collations.push(key.collation);
            }
            None => residual.push(c),
        }
    }

    if left_keys.is_empty() {
        // No conjunct was a hash key → nothing safe to strip; keep the full `on`.
        return (JoinStrategy::NestedLoop, Some(on));
    }
    // ≥1 equi-key consumed → store ONLY the residual (re-`AND`ed; `None` if empty). The
    // residual conjuncts are cloned from the ORIGINAL combined-space expressions — NOT the
    // rebased right-key copies `equijoin_key` builds — because `on_keeps` evaluates the
    // stored `on` against the combined `outer ++ left ++ right` row, so the residual must
    // keep those same column indices.
    let residual = rebuild_conjunction(residual.into_iter().cloned().collect());
    (
        JoinStrategy::Hash {
            left_keys,
            right_keys,
            key_types,
            key_collations,
        },
        residual,
    )
}

fn rebuild_conjunction(conjuncts: Vec<EvalExpr>) -> Option<EvalExpr> {
    let mut it = conjuncts.into_iter();
    let first = it.next()?;
    Some(it.fold(first, |acc, c| EvalExpr::And(Box::new(acc), Box::new(c))))
}

// ---------------------------------------------------------------------------
// WHERE-clause predicate pushdown into an inner/comma join tree.
//
// A comma join `FROM a, b, c WHERE a.x = b.y AND c.z = 5` compiles to a left-deep tree
// of CROSS joins. Leaving WHERE above the whole tree would materialize the cartesian
// product before filtering. This pass distributes each conjunct to the lowest join
// node that already produces every column the conjunct reads, folding it into that node's
// `on`. A conjunct spanning two sides becomes a join predicate there (and, via
// `choose_join_strategy`, an O(n) hash key); a single-side conjunct filters at the
// earliest level so the next table multiplies against far fewer surviving rows.
//
// The output rows are unchanged: for INNER / CROSS joins the result is the cartesian
// product filtered by (all ON conjuncts AND the WHERE), and AND is associative and
// commutative under three-valued logic, so evaluating a conjunct at any node that
// provides its inputs keeps exactly the rows where it is TRUE.
//
// SAFETY GUARD: applied ONLY to a left-deep tree of INNER/CROSS joins whose right
// operands are plain leaves (the shape a comma join builds). Any outer join
// (LEFT/RIGHT/FULL) or a parenthesized sub-join right operand disqualifies the WHOLE tree
// and the entire WHERE stays as the single top `Filter`: pushing a
// predicate below an outer join's null-extended side would change results, and a sub-join
// right operand lives in its own local register space this absolute-space walk must not
// touch. A conjunct containing a subquery is likewise never pushed (its correlated refs
// live in a separate subplan that `mark_sides` reports as out-of-range), so it stays in
// the residual.

/**
 * Distribute the conjuncts of `bound_where` into the join tree `node`, folding each into
 * the `on` of the lowest node that can evaluate it, and return the leftover residual for
 * the caller to apply as a top `Filter`. Returns `bound_where` unchanged (as the whole
 * residual) unless `node` is the eligible left-deep inner/cross shape (see the note
 * above), so it is a safe no-op for every other plan. `sources` are the FROM sources the
 * tree reads, where a sorting-key leaf finds its table (see [`add_key_terms`]).
 */
fn push_where_into_join(
    ctx: &mut PlanCtx,
    node: &mut PlanNode,
    base_offset: usize,
    bound_where: Option<EvalExpr>,
    sources: &[Source],
) -> Result<Option<EvalExpr>> {
    let Some(where_expr) = bound_where else {
        return Ok(None);
    };
    if !eligible_for_pushdown(node) {
        return push_where_into_outer_join(ctx, node, base_offset, where_expr, sources);
    }
    let mut conjuncts = Vec::new();
    flatten_conjuncts_owned(where_expr, &mut conjuncts);
    let mut pending: Vec<(EvalExpr, bool)> = conjuncts.into_iter().map(|e| (e, false)).collect();
    distribute_into_spine(ctx, node, base_offset, &mut pending, sources)?;
    let leftover: Vec<EvalExpr> = pending
        .into_iter()
        .filter(|(_, placed)| !placed)
        .map(|(e, _)| e)
        .collect();
    Ok(rebuild_conjunction(leftover))
}

/**
 * Whether a single-side `WHERE` conjunct is safe to evaluate before a join (cannot introduce
 * errors or volatile side effects on rows that another conjunct might discard).
 */
fn is_pushable_join_side_pred(ctx: &PlanCtx, expr: &EvalExpr) -> bool {
    if crate::safe_to_defer(expr) {
        return true;
    }
    match expr {
        EvalExpr::Compare { left, right, .. } => matches!(
            (left.as_ref(), right.as_ref()),
            (EvalExpr::Column(_), EvalExpr::Literal(_))
                | (EvalExpr::Literal(_), EvalExpr::Column(_))
                | (EvalExpr::Column(_), EvalExpr::ScalarSubquery(_))
                | (EvalExpr::ScalarSubquery(_), EvalExpr::Column(_))
        ),
        EvalExpr::InSubquery { subject, id, .. } => {
            matches!(subject.as_ref(), EvalExpr::Column(_))
                && uncorrelated_pushable_subquery(&ctx.subqueries, *id, true)
        }
        EvalExpr::InSubqueryRow { subjects, id, .. } => {
            subjects
                .iter()
                .all(|expr| matches!(expr, EvalExpr::Column(_)))
                && uncorrelated_pushable_subquery(&ctx.subqueries, *id, true)
        }
        _ => false,
    }
}

/**
 * Push `WHERE` conjuncts that reference only the preserved side of a `LEFT JOIN` (`j.left`)
 * or `RIGHT JOIN` (`j.right`) down into that preserved input (unlocking sorting-key pruning
 * and `PREWHERE` on the probe table). Predicates touching the null-extended side stay above
 * the outer join unchanged.
 */
fn push_where_into_outer_join(
    ctx: &mut PlanCtx,
    node: &mut PlanNode,
    base_offset: usize,
    where_expr: EvalExpr,
    sources: &[Source],
) -> Result<Option<EvalExpr>> {
    if base_offset != 0 {
        return Ok(Some(where_expr));
    }
    let PlanNode::Join(j) = node else {
        return Ok(Some(where_expr));
    };
    let is_left = match j.join_type {
        JoinType::Left => true,
        JoinType::Right => false,
        _ => return Ok(Some(where_expr)),
    };
    let mut conjuncts = Vec::new();
    flatten_conjuncts_owned(where_expr, &mut conjuncts);
    if !conjuncts
        .iter()
        .all(|expr| crate::safe_to_defer(expr) || is_pushable_join_side_pred(ctx, expr))
    {
        return Ok(rebuild_conjunction(conjuncts));
    }
    let (lo, hi) = if is_left {
        (0, j.left_width)
    } else {
        (j.left_width, j.left_width + j.right_width)
    };
    let mut side_preds = Vec::new();
    let mut outer_preds = Vec::new();
    for mut expr in conjuncts {
        if refs_only_within(&expr, lo, hi, Some(&ctx.subqueries))
            && is_pushable_join_side_pred(ctx, &expr)
        {
            if lo > 0 {
                rebase_columns(&mut expr, lo);
            }
            side_preds.push(expr);
        } else {
            outer_preds.push(expr);
        }
    }
    if side_preds.is_empty() {
        return Ok(rebuild_conjunction(outer_preds));
    }
    let target = if is_left { &mut j.left } else { &mut j.right };
    match target.as_mut() {
        PlanNode::SortingKeyScan(scan) => {
            add_key_terms(ctx, scan, &side_preds, 0, sources)?;
            if let Some(predicate) = rebuild_conjunction(side_preds) {
                let input = std::mem::replace(target, Box::new(PlanNode::SingleRow));
                **target = inline_derived_filter(ctx, *input, predicate)?;
            }
        }
        PlanNode::SeqScan(_) | PlanNode::SystemTableScan(_) => {
            if let PlanNode::SystemTableScan(scan) = target.as_mut() {
                add_system_keys(scan, &side_preds, 0);
            }
            if let Some(predicate) = rebuild_conjunction(side_preds) {
                let input = std::mem::replace(target, Box::new(PlanNode::SingleRow));
                **target = inline_derived_filter(ctx, *input, predicate)?;
            }
        }
        PlanNode::Join(_) => {
            let nested = rebuild_conjunction(side_preds);
            if let Some(rem) = push_where_into_join(ctx, target, 0, nested, sources)? {
                let input = std::mem::replace(target, Box::new(PlanNode::SingleRow));
                **target = inline_derived_filter(ctx, *input, rem)?;
            }
        }
        _ => {
            if lo > 0 {
                for expr in &mut side_preds {
                    let refs = coordinator_expr::column_refs(expr);
                    coordinator_expr::shift_columns(expr, &refs, lo);
                }
            }
            outer_preds.extend(side_preds);
        }
    }
    Ok(rebuild_conjunction(outer_preds))
}

/**
 * True iff `node` is a left-deep tree of INNER/CROSS joins whose every right operand is a
 * plain leaf (not a nested `Join`) -- the only shape WHERE pushdown is proven safe for
 * here. Any other shape keeps the single top `Filter`.
 */
fn eligible_for_pushdown(node: &PlanNode) -> bool {
    match node {
        PlanNode::Join(j) => {
            matches!(j.join_type, JoinType::Inner | JoinType::Cross)
                && !matches!(*j.right, PlanNode::Join(_))
                && eligible_for_pushdown(&j.left)
        }
        // A leaf (base scan, cte scan, ...) is a valid left-spine end.
        _ => true,
    }
}

/**
 * Owned counterpart of [`flatten_conjuncts`]: consume `e`, splitting its top-level `AND`
 * chain into owned leaf conjuncts.
 */
fn flatten_conjuncts_owned(e: EvalExpr, out: &mut Vec<EvalExpr>) {
    match e {
        EvalExpr::And(a, b) => {
            flatten_conjuncts_owned(*a, out);
            flatten_conjuncts_owned(*b, out);
        }
        other => out.push(other),
    }
}

/**
 * Walk the left-deep spine, recursing into the left child FIRST so the DEEPEST node gets
 * first claim, then place each still-unplaced conjunct at THIS node in the best position:
 *
 *  1. A conjunct referencing ONLY this node's right leaf (a single-table filter on the
 *     table just joined in) is pushed INTO that leaf's scan, as a [`PlanNode::Filter`]
 *     over the `SeqScan`. This is the critical anti-blowup step: the right table is then
 *     pre-filtered to its surviving rows BEFORE the nested loop multiplies the (possibly
 *     large) left side against it -- without it, an unfiltered right table is scanned in
 *     full for every left row (millions of allocating pair-concats). The predicate is
 *     rebased into the standalone right row's 0-based space (the executor builds a right
 *     leaf with an empty outer -- see `coordinator-exec`'s `ops::join`), exactly the
 *     `right_shift` [`equijoin_key`] applies to a right hash key.
 *  2. Any other conjunct this node covers (a cross-side join predicate, or a filter on
 *     the left spine) is `AND`ed into the node's `on`; a NestedLoop node is then re-run
 *     through [`choose_join_strategy`] so a cross-side equijoin becomes an O(n) hash key.
 *     A node already Hash / IndexNestedLoop keeps its strategy and just gains the conjunct
 *     as an extra residual filter (correct -- the executor re-checks the residual per pair).
 */
fn distribute_into_spine(
    ctx: &mut PlanCtx,
    node: &mut PlanNode,
    base_offset: usize,
    pending: &mut [(EvalExpr, bool)],
    sources: &[Source],
) -> Result<()> {
    let PlanNode::Join(j) = node else {
        // The bottom of the spine, the leftmost leaf at `base_offset`. Its filters are
        // folded into the first join's `on` below, but a sorting-key leaf takes its key
        // terms from them here: every conjunct holds for every row the inner joins keep,
        // and a term reads only the leaf's own registers.
        match node {
            PlanNode::SortingKeyScan(scan) => {
                add_key_terms(
                    ctx,
                    scan,
                    pending.iter().filter(|(_, placed)| !placed).map(|(e, _)| e),
                    base_offset,
                    sources,
                )?;
            }
            PlanNode::SystemTableScan(scan) => {
                add_system_keys(
                    scan,
                    pending.iter().filter(|(_, placed)| !placed).map(|(e, _)| e),
                    base_offset,
                );
            }
            _ => {}
        }
        return Ok(());
    };
    distribute_into_spine(ctx, &mut j.left, base_offset, &mut *pending, sources)?;
    let rbase = base_offset + j.left_width; // absolute base of the right leaf's columns
    let hi = rbase + j.right_width;
    // Push predicates that read only the standalone right leaf into its scan. Rebase
    // their registers and let sorting-key or system scans extract narrowing terms.
    if matches!(
        j.right.as_ref(),
        PlanNode::SeqScan(_) | PlanNode::SortingKeyScan(_) | PlanNode::SystemTableScan(_)
    ) {
        let mut leaf_preds: Vec<EvalExpr> = Vec::new();
        for (expr, placed) in pending.iter_mut() {
            if *placed {
                continue;
            }
            if refs_only_within(expr, rbase, hi, Some(&ctx.subqueries)) {
                *placed = true;
                let mut rebased = expr.clone();
                rebase_columns(&mut rebased, rbase);
                leaf_preds.push(rebased);
            }
        }
        match j.right.as_mut() {
            PlanNode::SortingKeyScan(scan) => add_key_terms(ctx, scan, &leaf_preds, 0, sources)?,
            PlanNode::SystemTableScan(scan) => add_system_keys(scan, &leaf_preds, 0),
            _ => {}
        }
        if let Some(pred) = rebuild_conjunction(leaf_preds) {
            let inner = std::mem::replace(j.right.as_mut(), PlanNode::SingleRow);
            *j.right = inline_derived_filter(ctx, inner, pred)?;
        }
    }

    // A literal, safe single-side filter (e.g. `Compare`, `InList`, `Between`), or
    // uncorrelated subquery restriction can run before either side of a plain inner
    // equijoin. Keep potentially failing or volatile expressions in order.
    let pushable_left_pred = |expr: &EvalExpr| -> bool {
        if crate::safe_to_defer(expr) {
            return true;
        }
        match expr {
            EvalExpr::Compare { left, right, .. } => matches!(
                (left.as_ref(), right.as_ref()),
                (EvalExpr::Column(_), EvalExpr::Literal(_))
                    | (EvalExpr::Literal(_), EvalExpr::Column(_))
                    | (EvalExpr::Column(_), EvalExpr::ScalarSubquery(_))
                    | (EvalExpr::ScalarSubquery(_), EvalExpr::Column(_))
            ),
            EvalExpr::InSubquery { subject, id, .. } => {
                matches!(subject.as_ref(), EvalExpr::Column(_))
                    && uncorrelated_pushable_subquery(&ctx.subqueries, *id, true)
            }
            EvalExpr::InSubqueryRow { subjects, id, .. } => {
                subjects
                    .iter()
                    .all(|expr| matches!(expr, EvalExpr::Column(_)))
                    && uncorrelated_pushable_subquery(&ctx.subqueries, *id, true)
            }
            _ => false,
        }
    };
    // Pushing a `WHERE` filter into `j.left` skips filtered rows before the join key runs.
    // Restricting this to total/infallible join keys preserves exact error semantics when an
    // `ON` expression could throw on a row later excluded by `WHERE`.
    fn infallible_join_key(expr: &EvalExpr) -> bool {
        if matches!(expr, EvalExpr::Column(_) | EvalExpr::Literal(_)) || crate::safe_to_defer(expr)
        {
            return true;
        }
        match expr {
            EvalExpr::Concat { left, right } => {
                infallible_join_key(left) && infallible_join_key(right)
            }
            EvalExpr::Func { kernel, args, .. } => {
                matches!(
                    kernel.signature(),
                    Some((
                        "concat"
                            | "to_string"
                            | "lower"
                            | "upper"
                            | "length"
                            | "char_length"
                            | "to_date"
                            | "day_of_week"
                            | "hour"
                            | "minute"
                            | "second",
                        _,
                        _,
                    ))
                ) && args.iter().all(infallible_join_key)
            }
            _ => false,
        }
    }
    if base_offset == 0
        && matches!(j.join_type, JoinType::Inner)
        && j.on.is_none()
        && pending
            .iter()
            .filter(|(_, placed)| !placed)
            .all(|(expr, _)| crate::safe_to_defer(expr) || pushable_left_pred(expr))
        && let JoinStrategy::Hash {
            left_keys,
            right_keys,
            key_types,
            ..
        } = &j.strategy
        && left_keys.iter().chain(right_keys).all(infallible_join_key)
    {
        for ((left, right), ty) in left_keys.iter().zip(right_keys).zip(key_types) {
            if let (EvalExpr::Column(left), EvalExpr::Column(right)) = (left, right)
                && ty.is_integer()
            {
                limit_join_scan(
                    &mut j.right,
                    [*left, rbase + right],
                    *right,
                    pending,
                    sources,
                );
                limit_join_scan(&mut j.left, [*left, rbase + right], *left, pending, sources);
            }
        }
        if matches!(*j.left, PlanNode::SortingKeyScan(_) | PlanNode::SeqScan(_)) {
            let mut predicates = Vec::new();
            for (expr, placed) in pending.iter_mut() {
                if !*placed
                    && refs_only_within(expr, 0, rbase, Some(&ctx.subqueries))
                    && pushable_left_pred(expr)
                {
                    predicates.push(expr.clone());
                    *placed = true;
                }
            }
            if let Some(predicate) = rebuild_conjunction(predicates) {
                let input = std::mem::replace(&mut j.left, Box::new(PlanNode::SingleRow));
                *j.left = inline_derived_filter(ctx, *input, predicate)?;
            }
        }
    }

    // Step 2: fold the remaining covered conjuncts (cross-side joins, left-spine filters)
    // into this node's `on`.
    let mut claimed: Vec<EvalExpr> = Vec::new();
    for (expr, placed) in pending.iter_mut() {
        if *placed {
            continue;
        }
        if covered_below(expr, hi) {
            *placed = true;
            claimed.push(expr.clone());
        }
    }
    if claimed.is_empty() {
        return Ok(());
    }
    let fold_in = |mut on: Option<EvalExpr>, claimed: Vec<EvalExpr>| -> Option<EvalExpr> {
        for c in claimed {
            on = Some(match on {
                Some(prev) => EvalExpr::And(Box::new(prev), Box::new(c)),
                None => c,
            });
        }
        on
    };
    match j.strategy {
        // A NestedLoop node stores the FULL `on`, so fold the claimed conjuncts in and
        // re-choose the strategy: a cross-side equijoin among them upgrades the node to a
        // hash join (O(n) instead of O(n^2)); anything else stays a nested loop with the
        // conjuncts as its `on`.
        JoinStrategy::NestedLoop => {
            let combined = fold_in(j.on.take(), claimed);
            let (strategy, on) =
                choose_join_strategy(combined, base_offset, j.left_width, j.right_width);
            j.strategy = strategy;
            j.on = on;
        }
        // Hash already chose keys from its structural ON; just AND the
        // claimed conjuncts into the stored `on` as extra per-pair filters (no re-keying).
        _ => {
            j.on = fold_in(j.on.take(), claimed);
        }
    }
    Ok(())
}

/** Matching integer keys share literal bounds in an inner equality join.
 * Narrow the opposite storage scan while keeping the original predicate. */
fn limit_join_scan(
    node: &mut PlanNode,
    registers: [usize; 2],
    target: usize,
    pending: &[(EvalExpr, bool)],
    sources: &[Source],
) {
    let PlanNode::SortingKeyScan(scan) = node else {
        return;
    };
    let Some(table) = sources.iter().find_map(|s| match s {
        Source::BaseTable { table, used, .. } if Some(used.id()) == scan.source => Some(*table),
        _ => None,
    }) else {
        return;
    };
    let Some(key) = &table.storage.sorting_key else {
        return;
    };
    if key.primary().first() != Some(&target) {
        return;
    }
    let target_type = &table.columns[target].data_type;
    let mut predicates = Vec::new();
    for (expr, _) in pending {
        let from = |e: &EvalExpr| matches!(e, EvalExpr::Column(i) if registers.contains(i));
        let literal =
            |e: &EvalExpr| matches!(e, EvalExpr::Literal(Value::UInt64(_) | Value::Int64(_)));
        let bounded = match expr {
            EvalExpr::Compare {
                op: ComparisonOp::Equals,
                left,
                right,
                call,
                null_safe: false,
            } => {
                (from(left) && literal(right) && &call.arg_types()[0] == target_type)
                    || (from(right) && literal(left) && &call.arg_types()[1] == target_type)
            }
            EvalExpr::Between {
                subject,
                low,
                high,
                negated: false,
                ge,
                le,
            } => {
                from(subject)
                    && literal(low)
                    && literal(high)
                    && &ge.arg_types()[0] == target_type
                    && &le.arg_types()[0] == target_type
            }
            _ => false,
        };
        if bounded {
            let mut local = expr.clone();
            coordinator_expr::replace_columns(&mut local, &mut |_| Some(EvalExpr::Column(target)));
            predicates.push(local);
        }
    }
    if predicates.is_empty() {
        return;
    }
    if scan.key.is_empty() {
        scan.key = sorting_key_terms(table, &expand_betweens(predicates.clone()), 0);
    }
    if let Some(predicate) = rebuild_conjunction(predicates) {
        // The sparse primary index selects entire granules. Only matching rows
        // should enter the hash table or probe it.
        let input = Box::new(std::mem::replace(node, PlanNode::SingleRow));
        *node = PlanNode::Filter { input, predicate };
    }
}

/**
 * Give a sorting-key leaf that has no key terms yet the terms `conjuncts` give
 * ([`sorting_key_terms`]), with the leaf's columns at register `base`. The conjuncts must
 * all hold for every row the leaf's rows are kept for (a filter placed over the leaf, or
 * a conjunct of an inner join's `WHERE`). The table is the one among `sources` the leaf
 * names ([`SortingKeyScan::source`]); a leaf with terms, or naming none of them, keeps its
 * terms.
 */
fn add_key_terms<'e>(
    ctx: &mut PlanCtx,
    scan: &mut SortingKeyScan,
    conjuncts: impl IntoIterator<Item = &'e EvalExpr, IntoIter: Clone>,
    base: usize,
    sources: &[Source],
) -> Result<()> {
    let Some(td) = sources.iter().find_map(|s| match s {
        Source::BaseTable { table, used, .. } if Some(used.id()) == scan.source => Some(*table),
        _ => None,
    }) else {
        return Ok(());
    };
    let conjuncts = conjuncts.into_iter();
    if scan.indexes.is_empty() {
        scan.indexes = super::skipping::filters(ctx, td, base, conjuncts.clone())?;
    }
    if scan.partition_filter.is_empty() {
        scan.partition_filter = super::partition::filters(ctx, td, base, conjuncts.clone())?;
    }
    if !scan.key.is_empty() {
        return Ok(());
    }
    let mut flat = Vec::new();
    for c in conjuncts {
        if matches!(
            c,
            EvalExpr::Compare { .. } | EvalExpr::InList { .. } | EvalExpr::Between { .. }
        ) {
            flat.push(c.clone());
        }
    }
    scan.key = sorting_key_terms(td, &expand_betweens(flat), base);
    Ok(())
}

/**
 * True iff every `EvalExpr::Column(i)` in `e` has `i < hi` and `e` contains no subquery /
 * RAISE. Reuses the exhaustive, tested [`mark_sides`] with a single window `[0, hi)`:
 * `saw_other` is set for any column at or above `hi` OR any subquery, so `!saw_other` is
 * exactly "fully evaluable from registers below `hi`, with nothing that must not be
 * pushed." (Outer/correlated columns sit below `base_offset <= hi`, so they count as
 * available, which is correct -- the outer prefix is present in every combined row.)
 */
fn covered_below(e: &EvalExpr, hi: usize) -> bool {
    let ranges = JoinRanges {
        left: 0..hi,
        right: 0..0,
    };
    let (mut saw_left, mut saw_right, mut saw_other) = (false, false, false);
    mark_sides(
        e,
        &ranges,
        None,
        &mut saw_left,
        &mut saw_right,
        &mut saw_other,
    );
    !saw_other
}

/**
 * True iff `subqueries[id]` is an uncorrelated, deterministic, non-working-table subquery
 * that may safely be pushed to a single side of an `INNER`/`CROSS` join. When `require_in_key`
 * is true, also requires a valid `in_key` (for `IN`/`NOT IN` subqueries).
 */
fn uncorrelated_pushable_subquery(
    subqueries: &[crate::SubPlan],
    id: usize,
    require_in_key: bool,
) -> bool {
    subqueries.get(id).is_some_and(|sub| {
        !sub.correlated
            && !sub.reads_working_table
            && sub.deterministic
            && (!require_in_key || sub.in_key.is_some())
    })
}

/**
 * True iff `e` references at least one column, EVERY column lies in `[lo, hi)`, and `e`
 * contains no correlated/nondeterministic subquery. When `subqueries` is `Some`,
 * uncorrelated deterministic `IN`/`NOT IN` and scalar subqueries are permitted so single-side
 * anti/semi/scalar filters push down onto their join input instead of blocking direct join
 * execution.
 */
fn refs_only_within(
    e: &EvalExpr,
    lo: usize,
    hi: usize,
    subqueries: Option<&[crate::SubPlan]>,
) -> bool {
    let ranges = JoinRanges {
        left: lo..hi,
        right: 0..0,
    };
    let (mut saw_left, mut saw_right, mut saw_other) = (false, false, false);
    mark_sides(
        e,
        &ranges,
        subqueries,
        &mut saw_left,
        &mut saw_right,
        &mut saw_other,
    );
    saw_left && !saw_other
}

// ---------------------------------------------------------------------------
// Join reordering for a pure comma-join FROM.
//
// `FROM a, b, c, ...` is fully commutative and associative (every join is CROSS/inner),
// so ANY leaf order yields the same result SET. The order only decides how large the
// intermediate joins grow: joining along equijoin edges (each newly added table shares a
// `WHERE t.x = u.y` with an already-joined table) keeps every step bounded, while the
// textual order can force an enormous cartesian intermediate before a connecting table
// appears -- some generated queries join up to dozens of tables in random textual order, for
// which an unreordered plan is astronomically large.
//
// The leaves are reordered greedily into a connected order BEFORE the FROM is resolved,
// so the normal resolve/bind/build pipeline then runs unchanged in the better order
// (registers, scope, WHERE, and projection all bind fresh against the new order -- no
// register remapping needed). Only pure comma joins of plain tables are reordered;
// explicit joins, derived/parenthesized leaves and outer joins keep their written order.
// Correctness never depends on the chosen order -- commutativity guarantees the same rows
// -- so an imperfect graph analysis can only pick a slower order, never a wrong one.

/**
 * If `from` is a pure comma join of >= 3 plain table leaves, return a leaf-reordered
 * copy whose order joins along `where_ast` equijoin edges (greedy connected order); else
 * `None` (use the FROM as written). Reordering never changes the result set.
 */
pub(crate) fn reorder_comma_join(
    catalog: &dyn Catalog,
    from: &JoinTree,
    where_ast: &Expr,
    base_offset: usize,
) -> Option<JoinTree> {
    let leaves = comma_join_table_leaves(from)?;
    let n = leaves.len();
    // A 2-way comma join has only the identity/reverse order and no cartesian to defeat.
    if n < 3 {
        return None;
    }
    // Same ctx-free schema resolve the real pipeline runs, only to map a column reference
    // to the leaf that owns it. A shape mismatch (e.g. a coalesced source) bails safely.
    let mut sources: Vec<Source> = Vec::new();
    let mut coalesced = Vec::new();
    resolve_tree(
        catalog,
        &mut None,
        from,
        base_offset,
        None,
        CorrelationOut::default(),
        &mut sources,
        &mut coalesced,
    )
    .ok()?;
    if sources.len() != n || !coalesced.is_empty() {
        return None;
    }

    // Build the equijoin graph + per-leaf single-table filter counts from the WHERE.
    let mut conjuncts: Vec<&Expr> = Vec::new();
    flatten_and_ast(where_ast, &mut conjuncts);
    let mut adjacency: Vec<Vec<usize>> = vec![Vec::new(); n];
    let mut filter_score: Vec<u32> = vec![0; n];
    for c in conjuncts {
        if let Some((i, j)) = equijoin_leaves(c, &sources) {
            adjacency[i].push(j);
            adjacency[j].push(i);
            continue;
        }
        let mut refs = Vec::new();
        collect_column_leaves(c, &sources, &mut refs);
        refs.sort_unstable();
        refs.dedup();
        if refs.len() == 1 {
            filter_score[refs[0]] += 1;
        }
    }

    let order = greedy_join_order(n, &adjacency, &filter_score);
    // Identity order: nothing to gain, skip the rebuild.
    if order.iter().enumerate().all(|(k, &s)| k == s) {
        return None;
    }
    Some(rebuild_comma_join(&leaves, &order))
}

struct JoinLeaf<'a> {
    node: &'a PlanNode,
    base: usize,
    width: usize,
}

impl JoinLeaf<'_> {
    fn reads(&self, register: usize) -> bool {
        let node = match self.node {
            PlanNode::Filter { input, .. } => input.as_ref(),
            node => node,
        };
        let columns = match node {
            PlanNode::SortingKeyScan(scan) => scan.columns.as_ref(),
            PlanNode::SeqScan(scan) => scan.columns.as_ref(),
            _ => unreachable!("a join leaf is a base scan"),
        };
        columns.is_none_or(|columns| columns.contains(&register))
    }
}

struct JoinEdge {
    left: usize,
    right: usize,
    ty: DataType,
    collation: Collation,
}

fn collect_inner<'a>(
    node: &'a PlanNode,
    base: usize,
    leaves: &mut Vec<JoinLeaf<'a>>,
    edges: &mut Vec<JoinEdge>,
) -> Option<()> {
    if let PlanNode::Join(join) = node {
        let JoinStrategy::Hash {
            left_keys,
            right_keys,
            key_types,
            key_collations,
        } = &join.strategy
        else {
            return None;
        };
        if !matches!(join.join_type, JoinType::Inner) || join.on.is_some() {
            return None;
        }
        let right_base = base + join.left_width;
        collect_inner(&join.left, base, leaves, edges)?;
        collect_inner(&join.right, right_base, leaves, edges)?;
        for (((left, right), ty), &collation) in left_keys
            .iter()
            .zip(right_keys)
            .zip(key_types)
            .zip(key_collations)
        {
            let (EvalExpr::Column(left), EvalExpr::Column(right)) = (left, right) else {
                return None;
            };
            if collation != Collation::Binary {
                return None;
            }
            edges.push(JoinEdge {
                left: base + left,
                right: right_base + right,
                ty: ty.clone(),
                collation,
            });
        }
    } else {
        let scan = match node {
            PlanNode::Filter { input, predicate } if crate::safe_to_defer(predicate) => {
                input.as_ref()
            }
            leaf => leaf,
        };
        let width = match scan {
            PlanNode::SortingKeyScan(s)
                if s.vector.is_none() && s.text.is_none() && s.qbit.is_none() =>
            {
                s.column_count
            }
            PlanNode::SeqScan(s) => s.column_count,
            _ => return None,
        };
        leaves.push(JoinLeaf { node, base, width });
    }
    Some(())
}

#[derive(Clone, Copy)]
struct JoinCost {
    rows: u64,
    row_bytes: u64,
    distinct: Option<u64>,
}

impl JoinCost {
    fn join(self, other: Self) -> Self {
        let (rows, distinct) = match (self.distinct, other.distinct) {
            (Some(left), Some(right)) => {
                let rows = (self.rows as u128 * other.rows as u128)
                    .div_ceil(left.max(right).max(1) as u128)
                    .min(u64::MAX as u128) as u64;
                (rows, Some(left.min(right)))
            }
            _ => (self.rows.min(other.rows), None),
        };
        Self {
            rows,
            row_bytes: self.row_bytes.saturating_add(other.row_bytes),
            distinct,
        }
    }

    fn bytes(self) -> u128 {
        self.rows as u128 * self.row_bytes as u128
    }
}

fn leaf_join_cost(
    leaf: &JoinLeaf<'_>,
    catalog: &dyn Catalog,
    storage: coordinator_storage::StorageView<'_>,
    join_keys: &[usize],
) -> Option<(JoinCost, Vec<DataType>, u64)> {
    use coordinator_storage::{KeyPrefix, KeyRange, ScanRequest};
    fn prefix(end: &crate::PrefixEnd) -> Option<KeyPrefix<'_>> {
        end.as_ref().map(|(values, inclusive)| KeyPrefix {
            values,
            inclusive: *inclusive,
        })
    }
    let (node, filter) = match leaf.node {
        PlanNode::Filter { input, predicate } => (input.as_ref(), Some(predicate)),
        scan => (scan, None),
    };
    let (db, name, columns, terms, prewhere) = match node {
        PlanNode::SortingKeyScan(s) => (
            s.db,
            &s.table,
            &s.columns,
            s.key.as_slice(),
            s.prewhere.as_ref(),
        ),
        PlanNode::SeqScan(s) => (s.db, &s.table, &s.columns, [].as_slice(), None),
        _ => return None,
    };
    let table = catalog.table_in(db, name).ok()??;
    if table.columns.iter().enumerate().any(|(position, column)| {
        columns.as_ref().is_none_or(|read| read.contains(&position))
            && (column.generated.is_some()
                || column.has_computed_default()
                || column.name.contains('.'))
    }) {
        return None;
    }
    let source = storage.table(catalog, db, table).ok()?;
    let ctx = storage.read(db).ok()?;
    let total = source.total_rows(ctx).ok()??;
    let key_ends = crate::literal_key_ranges(terms)?;
    let ranges: Vec<_> = key_ends
        .iter()
        .map(|(lo, hi)| KeyRange {
            low: prefix(lo),
            high: prefix(hi),
        })
        .collect();
    let mut req = ScanRequest {
        columns: columns.as_deref(),
        key_ranges: &ranges,
        ..Default::default()
    };
    let (rows, bytes) = source
        .scan_cost(ctx, &req)
        .ok()?
        .unwrap_or((total, total.saturating_mul(16)));
    let predicate = match (prewhere, filter) {
        (Some(first), Some(second)) => Some(EvalExpr::And(
            Box::new(first.clone()),
            Box::new(second.clone()),
        )),
        (first, second) => first.or(second).cloned(),
    };
    let mut estimate = rows;
    let mut distinct = None;
    if rows >= 131_072 {
        req.prewhere = predicate.as_ref();
        if !join_keys.is_empty()
            && let Ok(Some((fraction, cardinality))) = source.sample_join_keys(ctx, &req, join_keys)
        {
            estimate = (rows as f64 * fraction).ceil() as u64;
            distinct = cardinality.map(|fraction| (estimate as f64 * fraction).ceil() as u64);
        } else if predicate.is_some() {
            let fraction = source.sample_filter(ctx, &req).ok()??;
            estimate = (rows as f64 * fraction).ceil() as u64;
        }
    }
    let cost = JoinCost {
        rows: estimate,
        row_bytes: bytes.div_ceil(rows.max(1)).max(8),
        distinct,
    };
    let types = table
        .columns
        .iter()
        .map(|column| column.data_type.clone())
        .collect();
    Some((cost, types, total))
}

/** Keep the written register order while choosing a cheaper connected INNER JOIN chain. */
pub(super) fn reorder_inner_joins(
    node: &mut PlanNode,
    catalog: &dyn Catalog,
    storage: coordinator_storage::StorageView<'_>,
) {
    let node = match node {
        PlanNode::Project { input, .. }
        | PlanNode::Filter { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Sort { input, .. } => return reorder_inner_joins(input, catalog, storage),
        PlanNode::DistinctOn(d) => return reorder_inner_joins(&mut d.input, catalog, storage),
        PlanNode::LimitBy(lb) => return reorder_inner_joins(&mut lb.input, catalog, storage),
        PlanNode::Fill(fill) => return reorder_inner_joins(&mut fill.input, catalog, storage),
        PlanNode::Unpivot(u) => return reorder_inner_joins(&mut u.input, catalog, storage),
        PlanNode::Aggregate(aggregate) => {
            return reorder_inner_joins(&mut aggregate.input, catalog, storage);
        }
        node => node,
    };
    let Some(reordered) = choose_inner_order(node, catalog, storage) else {
        return;
    };
    *node = reordered;
}

/**
 * Deterministic cluster-wide join reordering driven purely by [`crate::ClusterStats`]
 * (zero local-disk dependency so coordinator and every worker shard produce the exact
 * same join tree).
 */
pub(super) fn reorder_inner_joins_cluster(
    node: &mut PlanNode,
    catalog: &dyn Catalog,
    stats: &crate::ClusterStats,
) {
    let node = match node {
        PlanNode::Project { input, .. }
        | PlanNode::Filter { input, .. }
        | PlanNode::Distinct { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Sort { input, .. } => {
            return reorder_inner_joins_cluster(input, catalog, stats);
        }
        PlanNode::DistinctOn(d) => {
            return reorder_inner_joins_cluster(&mut d.input, catalog, stats);
        }
        PlanNode::LimitBy(lb) => {
            return reorder_inner_joins_cluster(&mut lb.input, catalog, stats);
        }
        PlanNode::Fill(fill) => {
            return reorder_inner_joins_cluster(&mut fill.input, catalog, stats);
        }
        PlanNode::Unpivot(u) => {
            return reorder_inner_joins_cluster(&mut u.input, catalog, stats);
        }
        PlanNode::Aggregate(aggregate) => {
            return reorder_inner_joins_cluster(&mut aggregate.input, catalog, stats);
        }
        node => node,
    };
    let Some(reordered) = choose_inner_order_cluster(node, catalog, stats) else {
        return;
    };
    *node = reordered;
}

fn choose_inner_order_cluster(
    node: &PlanNode,
    catalog: &dyn Catalog,
    stats: &crate::ClusterStats,
) -> Option<PlanNode> {
    if !matches!(node, PlanNode::Join(_)) {
        return None;
    }
    let mut leaves = Vec::new();
    let mut edges = Vec::new();
    collect_inner(node, 0, &mut leaves, &mut edges)?;
    if leaves.len() < 3 {
        return None;
    }
    let owner = |register: usize| leaves.partition_point(|leaf| leaf.base <= register) - 1;
    let mut estimates: Vec<(JoinCost, Vec<DataType>, u64)> = Vec::with_capacity(leaves.len());
    for leaf in &leaves {
        let leaf_scan = match leaf.node {
            PlanNode::Filter { input, .. } => input.as_ref(),
            scan => scan,
        };
        let (db, name) = match leaf_scan {
            PlanNode::SortingKeyScan(s) => (s.db, s.table.as_str()),
            PlanNode::SeqScan(s) => (s.db, s.table.as_str()),
            _ => return None,
        };
        let db_name = catalog.database_name(db)?;
        let st = stats.get(&(db_name.to_ascii_lowercase(), name.to_ascii_lowercase()))?;
        let table = catalog.table_in(db, name).ok()??;
        let rows = st.rows.max(1);
        let cost = JoinCost {
            rows,
            row_bytes: st.bytes.div_ceil(rows).max(8),
            distinct: None,
        };
        let types = table.columns.iter().map(|c| c.data_type.clone()).collect();
        estimates.push((cost, types, st.rows));
    }
    let costs: Vec<_> = estimates.iter().map(|(c, _, _)| *c).collect();
    let connected = |a: usize, b: usize| {
        edges.iter().any(|edge| {
            let (left, right) = (owner(edge.left), owner(edge.right));
            (left == a && right == b) || (left == b && right == a)
        })
    };
    let (first, second) = (0..leaves.len())
        .flat_map(|a| (a + 1..leaves.len()).map(move |b| (a, b)))
        .filter(|&(a, b)| connected(a, b))
        .min_by_key(|&(a, b)| costs[a].join(costs[b]).bytes())?;
    let mut order = vec![first, second];
    let mut joined = costs[first].join(costs[second]);
    while order.len() != leaves.len() {
        let next = (0..leaves.len())
            .filter(|next| !order.contains(next) && order.iter().any(|&i| connected(i, *next)))
            .min_by_key(|&next| joined.join(costs[next]).bytes())?;
        order.push(next);
        joined = joined.join(costs[next]);
    }
    let cost_of = |order: &[usize]| {
        let mut current = costs[order[0]];
        let mut total = 0u128;
        for &next in &order[1..order.len() - 1] {
            current = current.join(costs[next]);
            total = total.saturating_add(current.bytes());
        }
        total
    };
    let written: Vec<usize> = (0..leaves.len()).collect();
    if order == written || cost_of(&order).saturating_mul(3) >= cost_of(&written) {
        return None;
    }
    rebuild_reordered_inner(&leaves, &edges, &costs, estimates, &order)
}

fn rebuild_reordered_inner(
    leaves: &[JoinLeaf<'_>],
    edges: &[JoinEdge],
    costs: &[JoinCost],
    estimates: Vec<(JoinCost, Vec<DataType>, u64)>,
    order: &[usize],
) -> Option<PlanNode> {
    let owner = |register: usize| leaves.partition_point(|leaf| leaf.base <= register) - 1;
    let mut registers = vec![None; leaves.iter().map(|leaf| leaf.width).sum()];
    let first = &leaves[order[0]];
    for register in 0..first.width {
        registers[first.base + register] = Some(register);
    }
    let mut result = first.node.clone();
    let mut left_width = first.width;
    let mut intermediate = costs[order[0]];
    for &next in &order[1..] {
        let leaf = &leaves[next];
        let mut left_keys = Vec::new();
        let mut right_keys = Vec::new();
        let mut key_types = Vec::new();
        let mut key_collations = Vec::new();
        for edge in edges {
            let key = if owner(edge.right) == next {
                registers[edge.left].map(|left| (left, edge.right - leaf.base))
            } else if owner(edge.left) == next {
                registers[edge.right].map(|left| (left, edge.left - leaf.base))
            } else {
                None
            };
            if let Some((left, right)) = key {
                left_keys.push(EvalExpr::Column(left));
                right_keys.push(EvalExpr::Column(right));
                key_types.push(edge.ty.clone());
                key_collations.push(edge.collation);
            }
        }
        let probe_leaf = costs[next].bytes() > intermediate.bytes().saturating_mul(2);
        let (left, right, probe_width, build_width, new_base) = if probe_leaf {
            for register in registers.iter_mut().flatten() {
                *register += leaf.width;
            }
            std::mem::swap(&mut left_keys, &mut right_keys);
            (leaf.node.clone(), result, leaf.width, left_width, 0)
        } else {
            (
                result,
                leaf.node.clone(),
                left_width,
                leaf.width,
                left_width,
            )
        };
        result = PlanNode::Join(Join {
            left: Box::new(left),
            left_width: probe_width,
            right: Box::new(right),
            right_width: build_width,
            join_type: JoinType::Inner,
            on: None,
            left_fill: Vec::new(),
            right_fill: Vec::new(),
            strategy: JoinStrategy::Hash {
                left_keys,
                right_keys,
                key_types,
                key_collations,
            },
        });
        for register in 0..leaf.width {
            registers[leaf.base + register] = Some(new_base + register);
        }
        left_width += leaf.width;
        intermediate = intermediate.join(costs[next]);
    }
    let types: Vec<DataType> = estimates
        .into_iter()
        .flat_map(|(_, types, _)| types)
        .collect();
    Some(PlanNode::Project {
        input: Box::new(result),
        exprs: registers
            .into_iter()
            .enumerate()
            .map(|(old, new)| {
                let leaf = &leaves[owner(old)];
                if leaf.reads(old - leaf.base) {
                    EvalExpr::Column(new.unwrap())
                } else {
                    EvalExpr::Literal(types[old].default_value())
                }
            })
            .collect(),
        types,
    })
}

fn choose_inner_order(
    node: &PlanNode,
    catalog: &dyn Catalog,
    storage: coordinator_storage::StorageView<'_>,
) -> Option<PlanNode> {
    if !matches!(node, PlanNode::Join(_)) {
        return None;
    }
    let mut leaves = Vec::new();
    let mut edges = Vec::new();
    collect_inner(node, 0, &mut leaves, &mut edges)?;
    if leaves.len() < 3 {
        return None;
    }
    let owner = |register: usize| leaves.partition_point(|leaf| leaf.base <= register) - 1;
    // A single sampled cardinality is comparable only if every edge incident
    // on a leaf uses the same tuple there.
    let mut layouts = vec![std::collections::BTreeMap::<usize, Vec<usize>>::new(); leaves.len()];
    for edge in &edges {
        let left = owner(edge.left);
        let right = owner(edge.right);
        layouts[left]
            .entry(right)
            .or_default()
            .push(edge.left - leaves[left].base);
        layouts[right]
            .entry(left)
            .or_default()
            .push(edge.right - leaves[right].base);
    }
    let keys: Vec<_> = layouts
        .iter_mut()
        .map(|neighbors| {
            for keys in neighbors.values_mut() {
                keys.sort_unstable();
                keys.dedup();
            }
            let mut tuples = neighbors.values();
            let first = tuples.next()?;
            tuples
                .all(|tuple| tuple == first)
                .then_some(first.as_slice())
        })
        .collect();
    let use_distinct = keys.iter().all(Option::is_some)
        && (keys
            .iter()
            .any(|keys| keys.is_some_and(|keys| keys.len() > 1))
            || edges
                .iter()
                .any(|edge| edge.ty.base().is_string_or_fixed_string()));
    let mut estimates: Vec<_> = leaves
        .iter()
        .zip(&keys)
        .map(|(leaf, keys)| {
            leaf_join_cost(
                leaf,
                catalog,
                storage,
                if use_distinct {
                    keys.unwrap_or_default()
                } else {
                    &[]
                },
            )
        })
        .collect::<Option<_>>()?;
    if estimates.iter().map(|(_, _, rows)| *rows).max()? < 131_072 {
        return None;
    }
    if estimates.iter().any(|(cost, _, _)| cost.distinct.is_none()) {
        for (cost, _, _) in &mut estimates {
            cost.distinct = None;
        }
    }
    let costs: Vec<_> = estimates.iter().map(|(cost, _, _)| *cost).collect();
    let connected = |a: usize, b: usize| {
        edges.iter().any(|edge| {
            let (left, right) = (owner(edge.left), owner(edge.right));
            (left == a && right == b) || (left == b && right == a)
        })
    };
    let (first, second) = (0..leaves.len())
        .flat_map(|a| (a + 1..leaves.len()).map(move |b| (a, b)))
        .filter(|&(a, b)| connected(a, b))
        .min_by_key(|&(a, b)| costs[a].join(costs[b]).bytes())?;
    let mut order = vec![first, second];
    let mut joined = costs[first].join(costs[second]);
    while order.len() != leaves.len() {
        let next = (0..leaves.len())
            .filter(|next| !order.contains(next) && order.iter().any(|&i| connected(i, *next)))
            .min_by_key(|&next| joined.join(costs[next]).bytes())?;
        order.push(next);
        joined = joined.join(costs[next]);
    }
    let cost_of = |order: &[usize]| {
        let mut partial = costs[order[0]];
        let mut work = 0u128;
        for &next in &order[1..order.len() - 1] {
            partial = partial.join(costs[next]);
            work = work.saturating_add(partial.bytes());
        }
        work
    };
    let original: Vec<_> = (0..leaves.len()).collect();
    if cost_of(&order).saturating_mul(3) >= cost_of(&original)
        || costs[0].join(costs[1]).rows < 32_768
    {
        return None;
    }

    let mut registers = vec![None; leaves.iter().map(|leaf| leaf.width).sum()];
    let first = &leaves[order[0]];
    for register in 0..first.width {
        registers[first.base + register] = Some(register);
    }
    let mut result = first.node.clone();
    let mut left_width = first.width;
    let mut intermediate = costs[order[0]];
    for &next in &order[1..] {
        let leaf = &leaves[next];
        let mut left_keys = Vec::new();
        let mut right_keys = Vec::new();
        let mut key_types = Vec::new();
        let mut key_collations = Vec::new();
        for edge in &edges {
            let key = if owner(edge.right) == next {
                registers[edge.left].map(|left| (left, edge.right - leaf.base))
            } else if owner(edge.left) == next {
                registers[edge.right].map(|left| (left, edge.left - leaf.base))
            } else {
                None
            };
            if let Some((left, right)) = key {
                left_keys.push(EvalExpr::Column(left));
                right_keys.push(EvalExpr::Column(right));
                key_types.push(edge.ty.clone());
                key_collations.push(edge.collation);
            }
        }
        // Keep the growing result on the build side when it is much smaller than
        // the next leaf. The final projection restores the SQL register order.
        let probe_leaf = costs[next].bytes() > intermediate.bytes().saturating_mul(2);
        let (left, right, probe_width, build_width, new_base) = if probe_leaf {
            for register in registers.iter_mut().flatten() {
                *register += leaf.width;
            }
            std::mem::swap(&mut left_keys, &mut right_keys);
            (leaf.node.clone(), result, leaf.width, left_width, 0)
        } else {
            (
                result,
                leaf.node.clone(),
                left_width,
                leaf.width,
                left_width,
            )
        };
        result = PlanNode::Join(Join {
            left: Box::new(left),
            left_width: probe_width,
            right: Box::new(right),
            right_width: build_width,
            join_type: JoinType::Inner,
            on: None,
            left_fill: Vec::new(),
            right_fill: Vec::new(),
            strategy: JoinStrategy::Hash {
                left_keys,
                right_keys,
                key_types,
                key_collations,
            },
        });
        for register in 0..leaf.width {
            registers[leaf.base + register] = Some(new_base + register);
        }
        left_width += leaf.width;
        intermediate = intermediate.join(costs[next]);
    }
    let types: Vec<DataType> = estimates
        .into_iter()
        .flat_map(|(_, types, _)| types)
        .collect();
    Some(PlanNode::Project {
        input: Box::new(result),
        exprs: registers
            .into_iter()
            .enumerate()
            .map(|(old, new)| {
                let leaf = &leaves[owner(old)];
                if leaf.reads(old - leaf.base) {
                    EvalExpr::Column(new.unwrap())
                } else {
                    EvalExpr::Literal(types[old].default_value())
                }
            })
            .collect(),
        types,
    })
}

fn comma_join_table_leaves(from: &JoinTree) -> Option<Vec<&TableOrSubquery>> {
    let mut leaves = Vec::new();
    /** Push each comma-join table leaf of `t` onto `out`; `None` on any other shape. */
    fn walk<'a>(t: &'a JoinTree, out: &mut Vec<&'a TableOrSubquery>) -> Option<()> {
        match t {
            JoinTree::Table(tos) => {
                if matches!(tos, TableOrSubquery::Table { .. }) {
                    out.push(tos);
                    Some(())
                } else {
                    None
                }
            }
            JoinTree::Join {
                left,
                op,
                right,
                constraint,
            } => {
                if op.natural || op.kind != JoinKind::Comma || constraint.is_some() {
                    return None;
                }
                walk(left, out)?;
                if matches!(right, TableOrSubquery::Table { .. }) {
                    out.push(right);
                    Some(())
                } else {
                    None
                }
            }
        }
    }
    walk(from, &mut leaves)?;
    Some(leaves)
}

/** Rebuild a left-deep pure comma-join tree from `leaves` taken in `order`. */
fn rebuild_comma_join(leaves: &[&TableOrSubquery], order: &[usize]) -> JoinTree {
    let mut tree = JoinTree::Table(leaves[order[0]].clone());
    for &idx in &order[1..] {
        tree = JoinTree::Join {
            left: Box::new(tree),
            op: JoinOperator {
                natural: false,
                kind: JoinKind::Comma,
            },
            right: leaves[idx].clone(),
            constraint: None,
        };
    }
    tree
}

/** Split a raw WHERE expression's top-level `AND` chain into its leaf conjuncts. */
fn flatten_and_ast<'a>(e: &'a Expr, out: &mut Vec<&'a Expr>) {
    if let Expr::Binary {
        op: BinaryOp::And,
        left,
        right,
    } = e
    {
        flatten_and_ast(left, out);
        flatten_and_ast(right, out);
    } else {
        out.push(e);
    }
}

/**
 * If `c` is a plain `col = col` between two DIFFERENT comma-join leaves, return their
 * leaf indices (an equijoin edge). Only a bare `Column = Column` counts -- a coerced or
 * expression equality is not treated as a graph edge (it still runs, just does not steer
 * the order).
 */
fn equijoin_leaves(c: &Expr, sources: &[Source]) -> Option<(usize, usize)> {
    let Expr::Binary {
        op: BinaryOp::Eq,
        left,
        right,
    } = c
    else {
        return None;
    };
    let (
        Expr::Column {
            table: lt,
            name: ln,
            ..
        },
        Expr::Column {
            table: rt,
            name: rn,
            ..
        },
    ) = (left.as_ref(), right.as_ref())
    else {
        return None;
    };
    let li = column_leaf(lt, ln, sources)?;
    let ri = column_leaf(rt, rn, sources)?;
    (li != ri).then_some((li, ri))
}

/**
 * Resolve a raw column reference to the index of the comma-join leaf that owns it: a
 * qualified `t.col` matches the source whose exposed name is `t`; a bare `col` matches
 * the unique source that declares a column of that name (`None` if none or if ambiguous
 * -- an ambiguous or unresolved column simply does not steer the order).
 */
fn column_leaf(table: &Option<String>, name: &str, sources: &[Source]) -> Option<usize> {
    match table {
        Some(t) => sources
            .iter()
            .position(|s| s.exposed_name().eq_ignore_ascii_case(t)),
        None => {
            let mut found = None;
            for (i, s) in sources.iter().enumerate() {
                if s.column_names()
                    .iter()
                    .any(|c| c.eq_ignore_ascii_case(name))
                {
                    if found.is_some() {
                        return None; // ambiguous bare name -- do not attribute it
                    }
                    found = Some(i);
                }
            }
            found
        }
    }
}

/**
 * Best-effort collect of the leaf indices a conjunct references (for spotting a
 * single-table filter). Walks the common WHERE shapes and resolves each column; it does
 * NOT descend into a subquery (a different scope) and treats unhandled shapes as
 * contributing nothing. Under-collecting only weakens the ordering heuristic; it can
 * never make a wrong order (commutativity).
 */
fn collect_column_leaves(e: &Expr, sources: &[Source], out: &mut Vec<usize>) {
    match e {
        Expr::Column { table, name, .. } => {
            if let Some(i) = column_leaf(table, name, sources) {
                out.push(i);
            }
        }
        Expr::Unary { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr) => collect_column_leaves(expr, sources, out),
        Expr::Binary { left, right, .. } => {
            collect_column_leaves(left, sources, out);
            collect_column_leaves(right, sources, out);
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_column_leaves(expr, sources, out);
            collect_column_leaves(low, sources, out);
            collect_column_leaves(high, sources, out);
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            collect_column_leaves(lhs, sources, out);
            collect_column_leaves(rhs, sources, out);
            if let Some(esc) = escape {
                collect_column_leaves(esc, sources, out);
            }
        }
        // The IN subject participates; the RHS (a value list or subquery) is left alone.
        Expr::In { expr, .. } => collect_column_leaves(expr, sources, out),
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(o) = operand {
                collect_column_leaves(o, sources, out);
            }
            for (w, t) in whens {
                collect_column_leaves(w, sources, out);
                collect_column_leaves(t, sources, out);
            }
            if let Some(el) = else_expr {
                collect_column_leaves(el, sources, out);
            }
        }
        Expr::Parenthesized(items) => {
            for it in items {
                collect_column_leaves(it, sources, out);
            }
        }
        // Literal / BindParam / Raise carry no column; Subquery / Exists / Function are not
        // walked (a subquery is a separate scope; a function's args rarely steer ordering).
        _ => {}
    }
}

/**
 * Greedy connected join order over `n` leaves: repeatedly pick the not-yet-placed leaf
 * with the most equijoin edges to the already-placed set (ties broken by more single-
 * table filters, then higher degree, then lowest index). The first pick has no placed
 * neighbours, so it falls to the most-filtered / highest-degree leaf; a disconnected
 * component likewise restarts from its best leaf. Maximizing edges-to-placed keeps each
 * join a keyed (hash) join against the running result instead of a cartesian product.
 */
fn greedy_join_order(n: usize, adjacency: &[Vec<usize>], filter_score: &[u32]) -> Vec<usize> {
    let mut placed = Vec::with_capacity(n);
    let mut in_placed = vec![false; n];
    while placed.len() < n {
        let mut best: Option<(usize, (u32, u32, u32))> = None;
        for j in 0..n {
            if in_placed[j] {
                continue;
            }
            let conn = adjacency[j].iter().filter(|&&k| in_placed[k]).count() as u32;
            let key = (conn, filter_score[j], adjacency[j].len() as u32);
            // `>` keeps the FIRST (lowest-index) leaf on ties -> deterministic order.
            if best.is_none_or(|(_, bk)| key > bk) {
                best = Some((j, key));
            }
        }
        let (idx, _) = best.expect("an unplaced leaf exists while placed.len() < n");
        placed.push(idx);
        in_placed[idx] = true;
    }
    placed
}

/**
 * Flatten the top-level conjunction of `e` into its leaf conjuncts (a non-`AND` node is
 * one conjunct). Borrows, so the original `on` is left intact to retain on the node.
 */
fn flatten_conjuncts<'e>(e: &'e EvalExpr, out: &mut Vec<&'e EvalExpr>) {
    match e {
        EvalExpr::And(a, b) => {
            flatten_conjuncts(a, out);
            flatten_conjuncts(b, out);
        }
        other => out.push(other),
    }
}

/** One equijoin key of a hash join (see [`equijoin_key`]). */
struct EquiKey {
    /** The key over the standalone left row. */
    left: EvalExpr,
    /** The key over the standalone right row. */
    right: EvalExpr,
    /** The type both keys' values have, without `Nullable` (a NULL key matches nothing). */
    ty: DataType,
    /** The collation the keys' strings compare under. */
    collation: Collation,
}

fn equijoin_key(c: &EvalExpr, ranges: &JoinRanges, right_shift: usize) -> Option<EquiKey> {
    let EvalExpr::Compare {
        op: ComparisonOp::Equals,
        null_safe: false,
        call,
        left,
        right,
    } = c
    else {
        return None;
    };
    // A hash key hashes under one collation: row values whose elements compare under
    // different ones stay a residual comparison.
    let collation = &call.source().collation;
    if collation.elements.is_some() {
        return None;
    }
    let types = call.arg_types();
    let ((left_op, left_ty), (right_op, right_ty)) =
        match (operand_side(left, ranges), operand_side(right, ranges)) {
            (KeySide::LeftOnly, KeySide::RightOnly) => {
                ((left.as_ref(), &types[0]), (right.as_ref(), &types[1]))
            }
            (KeySide::RightOnly, KeySide::LeftOnly) => {
                ((right.as_ref(), &types[1]), (left.as_ref(), &types[0]))
            }
            _ => return None,
        };
    let ty = hash_key_type(left_ty, right_ty)?;
    let left_key = hash_key(left_op.clone(), left_ty, &ty)?;
    let mut right_key = hash_key(right_op.clone(), right_ty, &ty)?;
    rebase_columns(&mut right_key, right_shift);
    Some(EquiKey {
        left: left_key,
        right: right_key,
        ty,
        collation: collation.whole,
    })
}

struct AsofIneqKey {
    left: EvalExpr,
    right: EvalExpr,
    op: ComparisonOp,
    ty: DataType,
    collation: Collation,
}

fn asof_ineq_key(c: &EvalExpr, ranges: &JoinRanges, right_shift: usize) -> Option<AsofIneqKey> {
    let EvalExpr::Compare {
        op,
        null_safe: false,
        call,
        left,
        right,
    } = c
    else {
        return None;
    };
    if !matches!(
        op,
        ComparisonOp::Less
            | ComparisonOp::LessOrEquals
            | ComparisonOp::Greater
            | ComparisonOp::GreaterOrEquals
    ) {
        return None;
    }
    let collation = &call.source().collation;
    if collation.elements.is_some() {
        return None;
    }
    let types = call.arg_types();
    let (norm_op, (left_op, left_ty), (right_op, right_ty)) =
        match (operand_side(left, ranges), operand_side(right, ranges)) {
            (KeySide::LeftOnly, KeySide::RightOnly) => {
                (*op, (left.as_ref(), &types[0]), (right.as_ref(), &types[1]))
            }
            (KeySide::RightOnly, KeySide::LeftOnly) => {
                let flipped = match op {
                    ComparisonOp::Less => ComparisonOp::Greater,
                    ComparisonOp::LessOrEquals => ComparisonOp::GreaterOrEquals,
                    ComparisonOp::Greater => ComparisonOp::Less,
                    ComparisonOp::GreaterOrEquals => ComparisonOp::LessOrEquals,
                    _ => unreachable!(),
                };
                (
                    flipped,
                    (right.as_ref(), &types[1]),
                    (left.as_ref(), &types[0]),
                )
            }
            _ => return None,
        };
    let ty = hash_key_type(left_ty, right_ty).or_else(|| {
        least_supertype(
            &[left_ty.base().clone(), right_ty.base().clone()],
            SupertypeMode::Strict,
        )
        .ok()
        .map(|t| t.base().clone())
    })?;
    let left_key = hash_key(left_op.clone(), left_ty, &ty)?;
    let mut right_key = hash_key(right_op.clone(), right_ty, &ty)?;
    rebase_columns(&mut right_key, right_shift);
    Some(AsofIneqKey {
        left: left_key,
        right: right_key,
        op: norm_op,
        ty,
        collation: collation.whole,
    })
}

/**
 * The type the hash keys of a `left = right` equijoin take: the operands' common base
 * type, when they have one, or the least supertype of two numbers (which compare by
 * their exact values). `None` for any other pair (a `Decimal` with an integer, a date
 * with a number): their comparison is not a plain value equality in one type, so the
 * conjunct is no hash key.
 */
fn hash_key_type(left: &DataType, right: &DataType) -> Option<DataType> {
    let (l, r) = (left.base(), right.base());
    if l == r {
        return Some(l.clone());
    }
    if !(l.is_number() && r.is_number()) {
        return None;
    }
    least_supertype(&[l.clone(), r.clone()], SupertypeMode::Strict)
        .ok()
        .map(|t| t.base().clone())
}

/**
 * The key `operand` of type `from` as a value of the key type `ty`: itself when it
 * already is one, else converted exactly — NULL where the value is no value of `ty`, as
 * it then equals no value of the other operand, which `ty` holds exactly.
 */
fn hash_key(operand: EvalExpr, from: &DataType, ty: &DataType) -> Option<EvalExpr> {
    if from.base() == ty {
        return Some(operand);
    }
    let caster = Caster::new(from, ty, CastMode::AccurateOrNull).ok()?;
    if caster.is_identity() {
        return Some(operand);
    }
    Some(EvalExpr::Cast {
        caster: Arc::new(caster),
        operand: Box::new(operand),
    })
}

/**
 * Classify a comparison operand by which side of the join every `Column` it reads falls
 * on. `LeftOnly`/`RightOnly` require at least one column and that EVERY column lies
 * wholly within that side's range; a constant, a mix of sides, a reference outside both
 * ranges (an outer column), or any subquery is `Neither`.
 */
fn operand_side(e: &EvalExpr, ranges: &JoinRanges) -> KeySide {
    let mut saw_left = false;
    let mut saw_right = false;
    let mut saw_other = false;
    mark_sides(
        e,
        ranges,
        None,
        &mut saw_left,
        &mut saw_right,
        &mut saw_other,
    );
    match (saw_left, saw_right, saw_other) {
        (true, false, false) => KeySide::LeftOnly,
        (false, true, false) => KeySide::RightOnly,
        _ => KeySide::Neither,
    }
}

/**
 * Walk `e`, setting `saw_left`/`saw_right` for each `Column` in the left/right range and
 * `saw_other` for one outside both — or for any subquery not proven uncorrelated and
 * deterministic via `subqueries` (a correlated subquery's refs live in a separate subplan
 * this walk cannot see or rebase; passing `None` rejects all subqueries, e.g. for join hash
 * keys). The match is exhaustive so a new [`EvalExpr`] variant is a compile error here
 * rather than a silently-misclassified operand.
 */
fn mark_sides(
    e: &EvalExpr,
    ranges: &JoinRanges,
    subqueries: Option<&[crate::SubPlan]>,
    saw_left: &mut bool,
    saw_right: &mut bool,
    saw_other: &mut bool,
) {
    match e {
        EvalExpr::Column(i) => {
            if ranges.left.contains(i) {
                *saw_left = true;
            } else if ranges.right.contains(i) {
                *saw_right = true;
            } else {
                *saw_other = true;
            }
        }
        EvalExpr::Literal(_) | EvalExpr::Now(_) => {}
        EvalExpr::ScalarSubquery(id) => {
            if !subqueries.is_some_and(|subs| uncorrelated_pushable_subquery(subs, *id, false)) {
                *saw_other = true;
            }
        }
        EvalExpr::Exists { id, .. } => {
            if !subqueries.is_some_and(|subs| uncorrelated_pushable_subquery(subs, *id, false)) {
                *saw_other = true;
            }
        }
        EvalExpr::InSubquery { subject, id, .. } => {
            if !subqueries.is_some_and(|subs| uncorrelated_pushable_subquery(subs, *id, true)) {
                *saw_other = true;
            }
            mark_sides(subject, ranges, subqueries, saw_left, saw_right, saw_other);
        }
        EvalExpr::InSubqueryRow { subjects, id, .. } => {
            if !subqueries.is_some_and(|subs| uncorrelated_pushable_subquery(subs, *id, true)) {
                *saw_other = true;
            }
            for s in subjects {
                mark_sides(s, ranges, subqueries, saw_left, saw_right, saw_other);
            }
        }
        EvalExpr::Unary { operand, .. } => {
            mark_sides(operand, ranges, subqueries, saw_left, saw_right, saw_other)
        }
        EvalExpr::Arith { left, right, .. }
        | EvalExpr::Concat { left, right }
        | EvalExpr::Compare { left, right, .. } => {
            mark_sides(left, ranges, subqueries, saw_left, saw_right, saw_other);
            mark_sides(right, ranges, subqueries, saw_left, saw_right, saw_other);
        }
        EvalExpr::Logic { args: items, .. } | EvalExpr::Array(items) | EvalExpr::Tuple(items) => {
            for it in items {
                mark_sides(it, ranges, subqueries, saw_left, saw_right, saw_other);
            }
        }
        EvalExpr::Map(pairs) => {
            for (k, v) in pairs {
                mark_sides(k, ranges, subqueries, saw_left, saw_right, saw_other);
                mark_sides(v, ranges, subqueries, saw_left, saw_right, saw_other);
            }
        }
        EvalExpr::And(a, b) | EvalExpr::Or(a, b) => {
            mark_sides(a, ranges, subqueries, saw_left, saw_right, saw_other);
            mark_sides(b, ranges, subqueries, saw_left, saw_right, saw_other);
        }
        EvalExpr::IsNull(x) | EvalExpr::NotNull(x) => {
            mark_sides(x, ranges, subqueries, saw_left, saw_right, saw_other)
        }
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            mark_sides(subject, ranges, subqueries, saw_left, saw_right, saw_other);
            mark_sides(low, ranges, subqueries, saw_left, saw_right, saw_other);
            mark_sides(high, ranges, subqueries, saw_left, saw_right, saw_other);
        }
        EvalExpr::InList { subject, items, .. } => {
            mark_sides(subject, ranges, subqueries, saw_left, saw_right, saw_other);
            for it in items {
                mark_sides(it, ranges, subqueries, saw_left, saw_right, saw_other);
            }
        }
        EvalExpr::Coalesce(items) => {
            for it in items {
                mark_sides(it, ranges, subqueries, saw_left, saw_right, saw_other);
            }
        }
        EvalExpr::NullIf { left, right, .. } => {
            mark_sides(left, ranges, subqueries, saw_left, saw_right, saw_other);
            mark_sides(right, ranges, subqueries, saw_left, saw_right, saw_other);
        }
        EvalExpr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(o) = operand {
                mark_sides(o, ranges, subqueries, saw_left, saw_right, saw_other);
            }
            for w in whens {
                mark_sides(&w.when, ranges, subqueries, saw_left, saw_right, saw_other);
                mark_sides(&w.then, ranges, subqueries, saw_left, saw_right, saw_other);
            }
            if let Some(e) = else_expr {
                mark_sides(e, ranges, subqueries, saw_left, saw_right, saw_other);
            }
        }
        EvalExpr::Cast { operand, .. } | EvalExpr::Subcolumn { operand, .. } => {
            mark_sides(operand, ranges, subqueries, saw_left, saw_right, saw_other)
        }
        EvalExpr::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            mark_sides(subject, ranges, subqueries, saw_left, saw_right, saw_other);
            mark_sides(pattern, ranges, subqueries, saw_left, saw_right, saw_other);
            if let Some(e) = escape {
                mark_sides(e, ranges, subqueries, saw_left, saw_right, saw_other);
            }
        }
        EvalExpr::Func { args, .. } => {
            for a in args {
                mark_sides(a, ranges, subqueries, saw_left, saw_right, saw_other);
            }
        }
        EvalExpr::HigherOrderFunc { args, lambdas, .. } => {
            for arg in args {
                mark_sides(arg, ranges, subqueries, saw_left, saw_right, saw_other);
            }
            for lambda in lambdas {
                // Non-capturing lambdas reference only their own parameters; capturing
                // lambdas bind `parameter_base` to the full combined row width and must
                // not be pushed or rebased onto a narrower standalone side.
                if lambda.captures {
                    *saw_other = true;
                }
            }
        }
    }
}

/**
 * Shift every `Column(i)` in `e` down by `shift` (= `base_offset + left_width`), in
 * place. Applied only to a `RightOnly` key operand to rebase it from the combined
 * `outer ++ left ++ right` register space into the standalone right row (whose columns
 * begin `shift` registers earlier — the outer prefix plus the left width). A `RightOnly`
 * operand's columns are all `>= base_offset + left_width == shift`, so the subtraction
 * never underflows (guarded). The match is exhaustive so a new [`EvalExpr`] variant is a
 * compile error here; the subquery arms are unreachable for a `RightOnly` operand (see
 * [`operand_side`]) but handled to keep the rewrite total.
 */
fn rebase_columns(e: &mut EvalExpr, shift: usize) {
    match e {
        EvalExpr::Column(i) => {
            debug_assert!(
                *i >= shift,
                "a RightOnly key column is always >= base_offset + left_width"
            );
            *i -= shift;
        }
        EvalExpr::Literal(_) | EvalExpr::Now(_) => {}
        EvalExpr::ScalarSubquery(_) | EvalExpr::Exists { .. } => {}
        EvalExpr::InSubquery { subject, .. } => rebase_columns(subject, shift),
        EvalExpr::InSubqueryRow { subjects, .. } => {
            for s in subjects {
                rebase_columns(s, shift);
            }
        }
        EvalExpr::Unary { operand, .. } => rebase_columns(operand, shift),
        EvalExpr::Arith { left, right, .. }
        | EvalExpr::Concat { left, right }
        | EvalExpr::Compare { left, right, .. } => {
            rebase_columns(left, shift);
            rebase_columns(right, shift);
        }
        EvalExpr::Logic { args: items, .. } | EvalExpr::Array(items) | EvalExpr::Tuple(items) => {
            for it in items {
                rebase_columns(it, shift);
            }
        }
        EvalExpr::Map(pairs) => {
            for (k, v) in pairs {
                rebase_columns(k, shift);
                rebase_columns(v, shift);
            }
        }
        EvalExpr::And(a, b) | EvalExpr::Or(a, b) => {
            rebase_columns(a, shift);
            rebase_columns(b, shift);
        }
        EvalExpr::IsNull(x) | EvalExpr::NotNull(x) => rebase_columns(x, shift),
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            rebase_columns(subject, shift);
            rebase_columns(low, shift);
            rebase_columns(high, shift);
        }
        EvalExpr::InList { subject, items, .. } => {
            rebase_columns(subject, shift);
            for it in items {
                rebase_columns(it, shift);
            }
        }
        EvalExpr::Coalesce(items) => {
            for it in items {
                rebase_columns(it, shift);
            }
        }
        EvalExpr::NullIf { left, right, .. } => {
            rebase_columns(left, shift);
            rebase_columns(right, shift);
        }
        EvalExpr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => {
            if let Some(o) = operand {
                rebase_columns(o, shift);
            }
            for w in whens {
                rebase_columns(&mut w.when, shift);
                rebase_columns(&mut w.then, shift);
            }
            if let Some(e) = else_expr {
                rebase_columns(e, shift);
            }
        }
        EvalExpr::Cast { operand, .. } | EvalExpr::Subcolumn { operand, .. } => {
            rebase_columns(operand, shift)
        }
        EvalExpr::Like {
            subject,
            pattern,
            escape,
            ..
        } => {
            rebase_columns(subject, shift);
            rebase_columns(pattern, shift);
            if let Some(e) = escape {
                rebase_columns(e, shift);
            }
        }
        EvalExpr::Func { args, .. } => {
            for a in args {
                rebase_columns(a, shift);
            }
        }
        EvalExpr::HigherOrderFunc { args, lambdas, .. } => {
            for arg in args {
                rebase_columns(arg, shift);
            }
            for lambda in lambdas {
                // Non-capturing lambdas have no outer-row column references; capturing
                // lambdas are excluded by `mark_sides`.
                if lambda.captures {
                    rebase_columns(&mut lambda.body, shift);
                }
            }
        }
    }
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

fn natural_columns(left_sources: &[Source], right_sources: &[Source]) -> Vec<String> {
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

fn missing_using(name: &str) -> Error {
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

#[cfg(test)]
mod tests {
    use coordinator_catalog::{ColumnDef, StorageBinding, TableDef};
    use coordinator_expr::EvalExpr;
    use coordinator_sql::{FromClause, SelectBody, SelectCore, Statement, parse};
    use coordinator_types::{ComparisonOp, DataType, Error, ErrorCode};

    use super::resolve_from;
    use crate::{CtePlan, Join, JoinStrategy, JoinType, Plan, PlanNode, Planner, QueryPlanner};

    use coordinator_catalog::CatalogSnapshot as TestCatalog;

    /** The nullable 64-bit integer the tests use for an untyped-number column. */
    const INT: &str = "Nullable(Int64)";
    /** The nullable string the tests use for a text column. */
    const TEXT: &str = "Nullable(String)";

    /** A column `name` of the type named `ty`, with no collation. */
    fn col(name: &str, ty: &str) -> ColumnDef {
        ColumnDef::new(name, coordinator_types::DataType::from_name(ty).unwrap())
    }

    fn tdef(name: &str, columns: Vec<ColumnDef>) -> TableDef {
        TableDef {
            name: name.to_string(),
            columns,

            checks: Vec::new(),
            constraints: Default::default(),
            storage: StorageBinding::default(),
        }
    }

    fn cat() -> TestCatalog {
        TestCatalog::single(
            coordinator_types::DatabaseId::DEFAULT,
            vec![
                tdef("t", vec![col("a", INT), col("b", TEXT)]),
                tdef("u", vec![col("c", INT), col("d", TEXT)]),
                tdef("v", vec![col("e", INT), col("f", TEXT)]),
                tdef("w", vec![col("a", INT), col("g", TEXT)]),
                tdef("y", vec![col("n", "UInt32"), col("dt", "Date")]),
                tdef("z", vec![col("m", INT), col("ts", "DateTime")]),
            ],
        )
    }

    /** Plan the first statement of `sql` against [`cat`]; panics on any error. */
    fn plan(sql: &str) -> Plan {
        let c = cat();
        let ast = parse(sql).expect("parse ok");
        let stmt = ast.statements.first().expect("one statement");
        QueryPlanner::new().plan(stmt, &c).expect("plan ok")
    }

    /** Plan the first statement of `sql` against [`cat`], expecting it to fail. */
    fn plan_err(sql: &str) -> Error {
        let c = cat();
        let ast = parse(sql).expect("parse ok");
        let stmt = ast.statements.first().expect("one statement");
        QueryPlanner::new().plan(stmt, &c).expect_err("plan fails")
    }

    fn under_project(root: &PlanNode) -> &PlanNode {
        match root {
            PlanNode::Project { input, .. } => input,
            other => panic!("expected Project at root, got {other:?}"),
        }
    }

    /** The `Join` payload of `n`; panics on any other node. */
    fn expect_join(n: &PlanNode) -> &Join {
        match n {
            PlanNode::Join(j) => j,
            other => panic!("expected Join, got {other:?}"),
        }
    }

    /** Assert `e` is `Compare(op, Column(l), Column(r))` (a column=column equijoin ON). */
    fn assert_col_cmp(e: &EvalExpr, op: ComparisonOp, l: usize, r: usize) {
        match e {
            EvalExpr::Compare {
                op: got,
                left,
                right,
                ..
            } => {
                assert_eq!(*got, op, "compare op");
                assert!(
                    matches!(left.as_ref(), EvalExpr::Column(i) if *i == l),
                    "left Column({l}), got {left:?}"
                );
                assert!(
                    matches!(right.as_ref(), EvalExpr::Column(i) if *i == r),
                    "right Column({r}), got {right:?}"
                );
            }
            other => panic!("expected a Column-vs-Column Compare, got {other:?}"),
        }
    }

    /** Assert `e` is exactly `Column(n)`. */
    fn assert_column(e: &EvalExpr, n: usize) {
        assert!(
            matches!(e, EvalExpr::Column(i) if *i == n),
            "expected Column({n}), got {e:?}"
        );
    }

    /**
     * The Hash strategy's `(left_keys, right_keys, key_collations.len())`, or a panic if
     * the join is not a hash join.
     */
    fn expect_hash(j: &Join) -> (&[EvalExpr], &[EvalExpr], usize) {
        match &j.strategy {
            JoinStrategy::Hash {
                left_keys,
                right_keys,
                key_types,
                key_collations,
            } => {
                assert_eq!(
                    left_keys.len(),
                    right_keys.len(),
                    "left/right key vectors are parallel"
                );
                assert_eq!(left_keys.len(), key_types.len(), "one type per key pair");
                assert_eq!(
                    left_keys.len(),
                    key_collations.len(),
                    "one collation per key pair"
                );
                (
                    left_keys.as_slice(),
                    right_keys.as_slice(),
                    key_collations.len(),
                )
            }
            other => panic!("expected a Hash strategy, got {other:?}"),
        }
    }

    /**
     * Assert `j` is a single-key Hash whose equi-key equates COMBINED-space `Column(l)`
     * (the left key, taken verbatim) with `Column(r)` (the right operand), and that the
     * key was STRIPPED from `on` (a pure equijoin leaves no residual). The right key is
     * stored rebased into the standalone right row, so it reads as `Column(r -
     * j.left_width)` (every test here is at `base_offset == 0`, where the rebase is
     * exactly `left_width`). This pins the same registers the old full-`on` `Compare`
     * did, now that the equi-key lives in the hash strategy and `on` is `None`.
     */
    fn assert_hash_equikey_combined(j: &Join, l: usize, r: usize) {
        let (lk, rk, ncoll) = expect_hash(j);
        assert_eq!(lk.len(), 1, "one hash key");
        assert_eq!(ncoll, 1, "one collation");
        assert_column(&lk[0], l);
        assert_column(&rk[0], r - j.left_width);
        assert!(
            j.on.is_none(),
            "a pure equijoin strips its only conjunct → residual `on` is None, got {:?}",
            j.on
        );
    }

    #[test]
    fn inner_join_on_builds_left_deep_join() {
        // t(a,b) width 3, u(c,d) width 3. `t.a=u.c` binds to Column(0) vs Column(3).
        let p = plan("SELECT * FROM t JOIN u ON t.a = u.c");
        let j = expect_join(under_project(&p.root));
        assert!(matches!(j.join_type, JoinType::Inner));
        assert_eq!(j.left_width, 2);
        assert_eq!(j.right_width, 2);
        // `t.a = u.c` is a hash-safe equijoin (two Nullable(Int64) columns), so the planner
        // picks Hash over the O(left*right) nested loop.
        let (lk, rk, ncoll) = expect_hash(j);
        assert_eq!(lk.len(), 1);
        assert_column(&lk[0], 0); // t.a
        assert_column(&rk[0], 0); // u.c: combined index 3, rebased by -left_width(3) → 0
        assert_eq!(ncoll, 1);
        // The consumed equi-key is STRIPPED from `on` (a pure equijoin → residual None);
        // the equality now lives in the hash keys asserted above, not a per-pair recheck.
        assert!(
            j.on.is_none(),
            "pure equijoin strips `on` to None, got {:?}",
            j.on
        );

        assert_eq!(p.result_columns, vec!["a", "b", "c", "d"]);
    }

    #[test]
    fn equijoin_rebases_the_right_key_by_left_width() {
        // The right key's `Column`s are shifted down by `left_width` so they index the
        // STANDALONE right row. u.d is u's SECOND column: combined index 4, rebased to
        // Column(1). This pins the general rebase offset with two string columns.
        let p = plan("SELECT * FROM t JOIN u ON t.b = u.d");
        let j = expect_join(under_project(&p.root));
        let (lk, rk, _) = expect_hash(j);
        assert_column(&lk[0], 1); // t.b (combined index 1, left side, unchanged)
        assert_column(&rk[0], 1); // u.d: combined index 4, rebased by -3 → 1
    }

    #[test]
    fn equijoin_classifies_by_operand_content_not_position() {
        // Operands reversed (`u.c = t.a`): classification is by CONTENT, so the left key
        // is still t.a and the right key still u.c regardless of textual order.
        let p = plan("SELECT * FROM t JOIN u ON u.c = t.a");
        let j = expect_join(under_project(&p.root));
        let (lk, rk, _) = expect_hash(j);
        assert_column(&lk[0], 0); // t.a
        assert_column(&rk[0], 0); // u.c rebased 3 → 0
    }

    #[test]
    fn multi_key_equijoin_builds_parallel_key_vectors() {
        // Two hash-safe equijoins (integer = integer and TEXT=TEXT) yield two key pairs, in
        // discovery order, each right key rebased by -left_width.
        let p = plan("SELECT * FROM t JOIN u ON t.a = u.c AND t.b = u.d");
        let j = expect_join(under_project(&p.root));
        let (lk, rk, ncoll) = expect_hash(j);
        assert_eq!(lk.len(), 2);
        assert_eq!(ncoll, 2);
        assert_column(&lk[0], 0); // t.a
        assert_column(&lk[1], 1); // t.b
        assert_column(&rk[0], 0); // u.c rebased 3 → 0
        assert_column(&rk[1], 1); // u.d rebased 4 → 1
        // Both conjuncts became hash keys → the residual `on` is empty (None).
        assert!(
            j.on.is_none(),
            "multi-key equijoin strips every conjunct, got {:?}",
            j.on
        );
    }

    #[test]
    fn only_the_equality_conjunct_becomes_a_hash_key() {
        // `t.a = u.c AND t.a > u.c`: the `=` is one hash key (stripped from `on`); the `>`
        // is not an equality, so it survives as the RESIDUAL the executor re-checks.
        let p = plan("SELECT * FROM t JOIN u ON t.a = u.c AND t.a > u.c");
        let j = expect_join(under_project(&p.root));
        let (lk, rk, ncoll) = expect_hash(j);
        assert_eq!(lk.len(), 1, "one hash key from the `=` only");
        assert_eq!(ncoll, 1);
        assert_column(&lk[0], 0);
        assert_column(&rk[0], 0);
        // Only the residual `>` remains on the node — the `=` moved into the hash key
        // above — so `on` is exactly the surviving `t.a > u.c` (Column(0) > Column(3)).
        assert_col_cmp(
            j.on.as_ref().expect("residual `>` retained"),
            ComparisonOp::Greater,
            0,
            2,
        );
    }

    #[test]
    fn equijoin_and_a_non_hashable_equality_keeps_it_as_residual() {
        // `y.n = z.m AND y.dt = z.ts`: two integers hash on their common type, so the first
        // `=` is the hash key (stripped). The SECOND `=` compares a Date with a DateTime,
        // which equal only through a conversion the hash does not make, so it MUST survive
        // as the residual `on`: dropping it would silently over-emit.
        let p = plan("SELECT * FROM y JOIN z ON y.n = z.m AND y.dt = z.ts");
        let j = expect_join(under_project(&p.root));
        let (lk, _rk, ncoll) = expect_hash(j);
        assert_eq!(lk.len(), 1, "only the integer `=` is a hash key");
        assert_eq!(ncoll, 1);
        assert_col_cmp(
            j.on.as_ref().expect("the Date = DateTime `=` retained"),
            ComparisonOp::Equals,
            1,
            3,
        );
    }

    #[test]
    fn a_non_equijoin_stays_nested_loop() {
        // `t.a > u.c` has no equality conjunct, so there is no hash key.
        let p = plan("SELECT * FROM t JOIN u ON t.a > u.c");
        let j = expect_join(under_project(&p.root));
        assert!(
            matches!(j.strategy, JoinStrategy::NestedLoop),
            "got {:?}",
            j.strategy
        );
    }

    #[test]
    fn a_cross_join_stays_nested_loop() {
        // A comma join has no `on`, so no equijoin and thus no hash strategy.
        let p = plan("SELECT * FROM t, u");
        let j = expect_join(under_project(&p.root));
        assert!(j.on.is_none(), "a comma join has no ON predicate");
        assert!(
            matches!(j.strategy, JoinStrategy::NestedLoop),
            "got {:?}",
            j.strategy
        );
    }

    #[test]
    fn a_left_join_equijoin_is_hash_and_keeps_its_join_type() {
        // Hash is correct for LEFT (the executor null-fills unmatched left rows); the
        // strategy choice does not depend on the join type, only on the equijoin key.
        let p = plan("SELECT * FROM t LEFT JOIN u ON t.a = u.c");
        let j = expect_join(under_project(&p.root));
        assert!(matches!(j.join_type, JoinType::Left), "join type preserved");
        let (lk, rk, _) = expect_hash(j);
        assert_column(&lk[0], 0); // t.a
        assert_column(&rk[0], 0); // u.c rebased 3 → 0
    }

    #[test]
    fn a_mixed_integer_equijoin_hashes_on_the_common_type() {
        // `t.a = y.n`: Nullable(Int64) with UInt32 compares by value, and both convert
        // exactly to Int64, so the key pair hashes as Int64: t.a as is, y.n converted.
        let p = plan("SELECT * FROM t JOIN y ON t.a = y.n");
        let j = expect_join(under_project(&p.root));
        let JoinStrategy::Hash {
            left_keys,
            right_keys,
            key_types,
            ..
        } = &j.strategy
        else {
            panic!("expected a Hash strategy, got {:?}", j.strategy);
        };
        assert_eq!(key_types, &[DataType::Int64]);
        assert_column(&left_keys[0], 0);
        match &right_keys[0] {
            EvalExpr::Cast { caster, operand } => {
                assert_column(operand, 0); // y.n rebased 3 → 0
                assert_eq!(
                    caster.result_type(),
                    &DataType::Nullable(std::sync::Arc::new(DataType::Int64))
                );
            }
            other => panic!("expected y.n converted to Int64, got {other:?}"),
        }
        assert!(
            j.on.is_none(),
            "the hash key is stripped from `on`, got {:?}",
            j.on
        );
    }

    #[test]
    fn a_date_vs_datetime_equijoin_stays_nested_loop() {
        // `y.dt = z.ts` equals through a conversion the hash does not make, so it is no
        // hash key: the join stays a nested loop, with the `on` recheck.
        let p = plan("SELECT * FROM y JOIN z ON y.dt = z.ts");
        let j = expect_join(under_project(&p.root));
        assert!(
            matches!(j.strategy, JoinStrategy::NestedLoop),
            "a Date = DateTime equijoin must not become a hash key, got {:?}",
            j.strategy
        );
        assert_col_cmp(
            j.on.as_ref().expect("an ON predicate"),
            ComparisonOp::Equals,
            1,
            3,
        );
    }

    #[test]
    fn a_string_and_an_integer_column_have_no_common_type() {
        let err = plan_err("SELECT * FROM t JOIN u ON t.a = u.d");
        assert_eq!(err.error_code(), ErrorCode::NoCommonType, "got {err:?}");
    }

    #[test]
    fn left_join_maps_to_join_type_left() {
        let p = plan("SELECT * FROM t LEFT JOIN u ON t.a = u.c");
        let j = expect_join(under_project(&p.root));
        assert!(matches!(j.join_type, JoinType::Left));
        // The equi-key t.a=u.c is stripped into the hash strategy (residual `on` is None).
        assert_hash_equikey_combined(j, 0, 2);
    }

    #[test]
    fn comma_join_is_cross_with_no_on() {
        let p = plan("SELECT * FROM t, u");
        let j = expect_join(under_project(&p.root));
        assert!(matches!(j.join_type, JoinType::Cross));
        assert!(j.on.is_none(), "a comma join has no ON predicate");
        assert_eq!(j.left_width, 2);
        assert_eq!(j.right_width, 2);
    }

    #[test]
    fn using_builds_an_equality_on() {
        // t(a,b) and w(a,g) share `a`: USING(a) => `t.a = w.a` => Column(0) vs Column(3).
        // That synthesized equality is a hash key (integer = integer), so it lives in the
        // hash strategy (`on` stripped to None) rather than a retained `on` Compare.
        let p = plan("SELECT * FROM t JOIN w USING (a)");
        let j = expect_join(under_project(&p.root));
        assert!(matches!(j.join_type, JoinType::Inner));
        assert_hash_equikey_combined(j, 0, 2);
    }

    #[test]
    fn natural_join_builds_equality_on_common_column() {
        // t(a,b) NATURAL JOIN w(a,g): the only common column is `a` => `t.a = w.a`, a hash
        // key (integer = integer) that lives in the hash strategy (`on` stripped to None).
        let p = plan("SELECT * FROM t NATURAL JOIN w");
        let j = expect_join(under_project(&p.root));
        assert!(matches!(j.join_type, JoinType::Inner));
        assert_hash_equikey_combined(j, 0, 2);
    }

    #[test]
    fn natural_join_with_no_common_column_is_a_cross() {
        // t(a,b) and u(c,d) share nothing => NATURAL degrades to a cross product.
        let p = plan("SELECT * FROM t NATURAL JOIN u");
        let j = expect_join(under_project(&p.root));
        assert!(
            j.on.is_none(),
            "no common columns => no ON => cross product"
        );
    }

    /**
     * The FROM clause of a parsed single-SELECT query, for exercising Phase-1
     * [`resolve_from`] directly (its `(sources, coalesced)` output) without compiling a
     * whole plan.
     */
    fn from_of(sql: &str) -> Option<FromClause> {
        let ast = parse(sql).expect("parse ok");
        let Statement::Select(sel) = ast.statements.into_iter().next().expect("one statement")
        else {
            panic!("not a SELECT: {sql}");
        };
        // Match by reference and clone: `SelectBody` implements `Drop` (iterative
        // teardown in `coordinator-sql`), so its fields cannot be moved out by pattern.
        let SelectBody::Select(SelectCore::Query { from, .. }) = &sel.body else {
            panic!("not a query core: {sql}");
        };
        from.clone()
    }

    #[test]
    fn resolve_from_records_the_using_coalesced_register_pair() {
        // column `a` coalesces to ONE output column pairing the LEFT copy (reg 0) with the
        // RIGHT copy (reg 3). This localizes `collect_coalesced`'s register math — a wrong
        // left/right would otherwise only surface indirectly as a wrong conformance value.
        let cat = cat();
        let (_sources, coalesced) =
            resolve_from(&cat, &from_of("SELECT * FROM t JOIN w USING (a)"), 0, None)
                .expect("resolve");
        assert_eq!(coalesced.len(), 1, "one shared column, got {coalesced:?}");
        assert_eq!(coalesced[0].name, "a");
        assert_eq!((coalesced[0].left, coalesced[0].right), (0, 2));
    }

    #[test]
    fn resolve_from_records_natural_common_column_but_not_an_on_join() {
        // t(a,b) NATURAL JOIN w(a,g): `a` is the only common name -> one Coalesced pair
        // {left:0,right:3}; b/g are not shared, so nothing else coalesces.
        let cat = cat();
        let (_s, nat) =
            resolve_from(&cat, &from_of("SELECT * FROM t NATURAL JOIN w"), 0, None).unwrap();
        assert_eq!(nat.len(), 1, "only `a` is common, got {nat:?}");
        assert_eq!(
            (nat[0].name.as_str(), nat[0].left, nat[0].right),
            ("a", 0, 2)
        );
        // An explicit ON join coalesces nothing (its shared name STAYS ambiguous by design).
        let (_s2, on) = resolve_from(
            &cat,
            &from_of("SELECT * FROM t JOIN w ON t.a = w.a"),
            0,
            None,
        )
        .unwrap();
        assert!(
            on.is_empty(),
            "an ON join records no coalesced columns, got {on:?}"
        );
    }

    #[test]
    fn resolve_from_offsets_coalesced_registers_by_base_offset() {
        // The Coalesced registers are ABSOLUTE: at base_offset 10, t.a is reg 10 and w.a is

        // correlated/nested placement doesn't mis-register the coalesce operands.
        let cat = cat();
        let (_s, c) =
            resolve_from(&cat, &from_of("SELECT * FROM t JOIN w USING (a)"), 10, None).unwrap();
        assert_eq!(
            (c[0].left, c[0].right),
            (10, 12),
            "registers carry base_offset, got {c:?}"
        );
    }

    #[test]
    fn three_table_join_nests_left_deep() {
        // t JOIN u ON t.a=u.c JOIN v ON u.d>v.f. Top: left=(t⋈u) width 6, right=v.
        let p = plan("SELECT * FROM t JOIN u ON t.a = u.c JOIN v ON u.d > v.f");
        let top = expect_join(under_project(&p.root));
        assert_eq!(top.left_width, 4, "left combined width is t(3)+u(3)");
        assert_eq!(top.right_width, 2);
        // u.d is register 4 (u@3, col 1); v.f is register 7 (v@6, col 1).
        assert_col_cmp(
            top.on.as_ref().expect("top ON"),
            ComparisonOp::Greater,
            3,
            5,
        );
        // The left child is itself the inner t⋈u join; its `t.a=u.c` equi-key is a hash
        // key stripped from `on` (the top `u.d>v.f` is no equality, so it stays on the
        // node — asserted above).
        let inner = expect_join(top.left.as_ref());
        assert_eq!(inner.left_width, 2);
        assert_eq!(inner.right_width, 2);
        assert_hash_equikey_combined(inner, 0, 2);
    }

    #[test]
    fn where_over_join_folds_into_the_join() {
        // For an INNER join a single-table WHERE `t.b = 'x'` pushes down onto the left
        // input (mirroring right-side pushdown), while a cross-table WHERE `t.b > u.d`
        // folds into the join node's `ON` rather than sitting in a separate Filter above
        // the join; the `t.a = u.c` equijoin is the hash key.
        let p = plan("SELECT * FROM t JOIN u ON t.a = u.c WHERE t.b = 'x'");
        let j = expect_join(under_project(&p.root));
        assert!(j.on.is_none(), "single-table left WHERE pushed into j.left");
        match j.left.as_ref() {
            PlanNode::Filter { predicate, .. } => match predicate {
                EvalExpr::Compare { left, .. } => {
                    assert!(
                        matches!(left.as_ref(), EvalExpr::Column(1)),
                        "t.b is register 1, got {left:?}"
                    );
                }
                other => panic!("expected a Compare filter on j.left, got {other:?}"),
            },
            other => panic!("expected Filter on j.left, got {other:?}"),
        }

        let p2 = plan("SELECT * FROM t JOIN u ON t.a = u.c WHERE t.b > u.d");
        let j2 = expect_join(under_project(&p2.root));
        match j2
            .on
            .as_ref()
            .expect("cross-table WHERE folded into the join's ON")
        {
            EvalExpr::Compare { left, right, .. } => {
                assert!(
                    matches!(left.as_ref(), EvalExpr::Column(1)),
                    "t.b is register 1, got {left:?}"
                );
                assert!(
                    matches!(right.as_ref(), EvalExpr::Column(3)),
                    "u.d is register 3, got {right:?}"
                );
            }
            other => panic!("expected a Compare ON, got {other:?}"),
        }
    }

    #[test]
    fn qualified_where_column_over_join_binds_to_the_right_side() {
        // A single right-table WHERE `u.d = 'x'` pushes down onto the right input as a
        // Filter, where u.d is the right table's LOCAL register 1 (u.c=0, u.d=1).
        let p = plan("SELECT * FROM t JOIN u ON t.a = u.c WHERE u.d = 'x'");
        let j = expect_join(under_project(&p.root));
        match j.right.as_ref() {
            PlanNode::Filter { predicate, .. } => match predicate {
                EvalExpr::Compare { left, .. } => {
                    assert!(
                        matches!(left.as_ref(), EvalExpr::Column(1)),
                        "u.d is right-local register 1, got {left:?}"
                    );
                }
                other => panic!("expected Compare, got {other:?}"),
            },
            other => panic!("expected a Filter pushed onto the right input, got {other:?}"),
        }
    }

    #[test]
    fn ambiguous_join_column_is_a_loud_error() {
        // `a` exists in both t and w: an unqualified reference is ambiguous.
        let c = cat();
        let ast = parse("SELECT a FROM t JOIN w ON t.a = w.a").unwrap();
        let stmt = ast.statements.first().unwrap();
        let err = QueryPlanner::new().plan(stmt, &c).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::AmbiguousColumn, "got {err:?}");
        assert_eq!(err.message(), "ambiguous column name: a");
    }

    #[test]
    fn using_missing_column_is_a_loud_error() {
        // `z` is in neither table.
        let c = cat();
        let ast = parse("SELECT * FROM t JOIN u USING (z)").unwrap();
        let stmt = ast.statements.first().unwrap();
        let err = QueryPlanner::new().plan(stmt, &c).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UnknownColumn, "got {err:?}");
        assert_eq!(
            err.message(),
            "cannot join using column z - column not present in both tables"
        );
    }

    #[test]
    fn single_table_from_is_unchanged() {
        // No join: a bare table still compiles to a plain scan under the Project.
        let p = plan("SELECT a, b FROM t");
        assert!(
            matches!(under_project(&p.root), PlanNode::SeqScan(_)),
            "single table stays a SeqScan"
        );
    }

    // ----- Derived tables: FROM (SELECT ...) [AS] alias -----

    /**
     * `p.ctes[0]` as a `Materialized { name, column_count }`, returning `(name,
     * column_count, body)` or a panic. Pins the single-derived-table registration.
     */
    fn only_materialized(p: &Plan) -> (&str, usize, &PlanNode) {
        assert_eq!(
            p.ctes.len(),
            1,
            "expected exactly one registered CTE/derived table"
        );
        match &p.ctes[0] {
            CtePlan::Materialized {
                name,
                column_count,
                body,
            } => (name.as_str(), *column_count, body),
            other => panic!("expected a Materialized CTE, got {other:?}"),
        }
    }

    #[test]
    fn derived_sole_from_is_inlined() {
        // The derived body is inlined; the outer projection binds d.a -> Column(0),
        // d.b -> Column(1).
        let p = plan("SELECT a, b FROM (SELECT a, b FROM t) d");

        let (name, cc, body) = only_materialized(&p);
        assert_eq!(name, "d", "the CTE takes the derived table's exposed name");
        assert_eq!(cc, 2, "declared column layout");
        // The body is the inner SELECT's plan: a Project over a scan of t.
        assert!(
            matches!(under_project(body), PlanNode::SeqScan(s) if s.table == "t"),
            "derived body scans t, got {body:?}"
        );

        // The FROM access leaf is the inlined projection over the base table.
        match under_project(&p.root) {
            PlanNode::Project { input, .. } => assert!(
                matches!(input.as_ref(), PlanNode::SeqScan(s) if s.table == "t"),
                "derived input scans t, got {input:?}"
            ),
            other => panic!("expected the inlined derived projection, got {other:?}"),
        }

        // The outer projection reads the derived row directly (base 0): a,b at Column 0,1.
        match &p.root {
            PlanNode::Project { exprs, .. } => {
                assert_eq!(exprs.len(), 2);
                assert_column(&exprs[0], 0);
                assert_column(&exprs[1], 1);
            }
            other => panic!("expected a Project root, got {other:?}"),
        }
        assert_eq!(p.result_columns, vec!["a", "b"]);
    }

    #[test]
    fn derived_column_binds_by_its_exposed_alias_not_the_base_name() {
        // Inner aliases rename the outputs: (SELECT a AS x, b AS y FROM t) d exposes x,y.
        // Selecting `y` binds to the SECOND derived column (Column(1)), proving name
        // resolution goes through the derived schema — not the underlying table.
        let p = plan("SELECT y FROM (SELECT a AS x, b AS y FROM t) d");
        assert_eq!(only_materialized(&p).1, 2, "x,y -> width 2");
        match &p.root {
            PlanNode::Project { exprs, .. } => {
                assert_eq!(exprs.len(), 1);
                assert_column(&exprs[0], 1); // y is the 2nd derived column
            }
            other => panic!("expected a Project root, got {other:?}"),
        }
        assert_eq!(p.result_columns, vec!["y"]);

        // The underlying base name `a` is NOT visible through the aliased derived table.
        let c = cat();
        let ast = parse("SELECT a FROM (SELECT a AS x FROM t) d").unwrap();
        let stmt = ast.statements.first().unwrap();
        let err = QueryPlanner::new().plan(stmt, &c).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UnknownColumn, "got {err:?}");
        assert_eq!(err.message(), "Unknown expression identifier a");
    }

    #[test]
    fn derived_inner_star_expands_the_inner_base_schema() {
        // derived table is width 2 and the outer `*` projects a,b.
        let p = plan("SELECT * FROM (SELECT * FROM t) d");
        assert_eq!(only_materialized(&p).1, 2);
        match under_project(&p.root) {
            PlanNode::Project { input, .. } => assert!(
                matches!(input.as_ref(), PlanNode::SeqScan(s) if s.table == "t"),
                "derived input scans t, got {input:?}"
            ),
            other => panic!("expected the inlined derived projection, got {other:?}"),
        }
        assert_eq!(p.result_columns, vec!["a", "b"]);
    }

    #[test]
    fn derived_from_values_names_columns_positionally() {
        // and its width is the row arity. `(VALUES (1,2),(3,4)) v` -> column1, column2.
        let p = plan("SELECT column1, column2 FROM (VALUES (1, 2), (3, 4)) v");
        assert_eq!(only_materialized(&p).1, 2, "VALUES arity 2 -> width 2");
        match &p.root {
            PlanNode::Project { exprs, .. } => {
                assert_column(&exprs[0], 0);
                assert_column(&exprs[1], 1);
            }
            other => panic!("expected a Project root, got {other:?}"),
        }
        assert_eq!(p.result_columns, vec!["column1", "column2"]);
    }

    #[test]
    fn derived_joined_to_base_table_offsets_registers() {
        // (SELECT c, d FROM u) x JOIN t ON x.c = t.a : the derived x is the LEFT leaf at
        // base 0 (width 2, inlined); t is the right base table at base 2 (width 3, incl

        // derived-in-join produces (the strategy is the join planner's contract, not asserted).
        let p = plan("SELECT * FROM (SELECT c, d FROM u) x JOIN t ON x.c = t.a");
        assert_eq!(only_materialized(&p).0, "x");

        let j = expect_join(under_project(&p.root));
        assert_eq!(j.left_width, 2, "declared column layout");
        assert_eq!(j.right_width, 2, "declared column layout");
        assert!(
            matches!(
                j.left.as_ref(),
                PlanNode::Project { input, .. }
                    if matches!(input.as_ref(), PlanNode::SeqScan(s) if s.table == "u")
            ),
            "left leaf is the inlined derived projection, got {:?}",
            j.left
        );
        // x.c (derived, of t.a's type) = t.a is a hash key; the register
        // offsets it pins now live in the hash keys (x.c=Column(0), t.a=Column(2)).
        assert_hash_equikey_combined(j, 0, 2);
        assert_eq!(p.result_columns, vec!["c", "d", "a", "b"]);
    }

    #[test]
    fn base_table_joined_to_derived_offsets_registers() {
        // Symmetric: t JOIN (SELECT c, d FROM u) x — t is the LEFT base at base 0 (width
        // 3), the derived x is the RIGHT leaf at base 3 (width 2, inlined). t.a ->

        let p = plan("SELECT * FROM t JOIN (SELECT c, d FROM u) x ON t.a = x.c");
        let j = expect_join(under_project(&p.root));
        assert_eq!(j.left_width, 2);
        assert_eq!(j.right_width, 2);
        assert!(
            matches!(j.left.as_ref(), PlanNode::SeqScan(s) if s.table == "t"),
            "left base scan"
        );
        assert!(
            matches!(
                j.right.as_ref(),
                PlanNode::Project { input, .. }
                    if matches!(input.as_ref(), PlanNode::SeqScan(s) if s.table == "u")
            ),
            "right leaf is the inlined derived projection, got {:?}",
            j.right
        );
        // t.a=x.c is a hash key; its register offsets (t.a=Column(0), x.c=Column(3)) now
        // live in the hash keys, `on` stripped to None.
        assert_hash_equikey_combined(j, 0, 2);
        assert_eq!(p.result_columns, vec!["a", "b", "c", "d"]);
    }

    #[test]
    fn nested_derived_tables_register_inner_cte_first() {
        // (SELECT a FROM (SELECT a, b FROM t) inner) outer : the INNER derived table
        // compiles and registers its plan (id 0) BEFORE the outer captures its own id
        // (1). Execution recursively inlines both bodies instead of scanning either CTE.
        let p = plan("SELECT a FROM (SELECT a FROM (SELECT a, b FROM t) inr) outr");
        assert_eq!(
            p.ctes.len(),
            2,
            "one CTE per derived table, inner then outer"
        );
        // ctes[0] is the inner (width 2: a,b); ctes[1] is the outer (width 1: a).
        match &p.ctes[0] {
            CtePlan::Materialized {
                name, column_count, ..
            } => {
                assert_eq!(name, "inr");
                assert_eq!(*column_count, 2);
            }
            other => panic!("ctes[0] should be the inner derived table, got {other:?}"),
        }
        match &p.ctes[1] {
            CtePlan::Materialized {
                name,
                column_count,
                body,
            } => {
                assert_eq!(name, "outr");
                assert_eq!(*column_count, 1);
                // The outer body contains the inlined inner projection.
                match under_project(body) {
                    PlanNode::Project { input, .. } => assert!(
                        matches!(input.as_ref(), PlanNode::SeqScan(s) if s.table == "t"),
                        "outer body reads the inlined base scan, got {input:?}"
                    ),
                    other => panic!("expected the inlined inner projection, got {other:?}"),
                }
            }
            other => panic!("ctes[1] should be the outer derived table, got {other:?}"),
        }
        // The top-level FROM leaf is the recursively inlined outer projection.
        match under_project(&p.root) {
            PlanNode::Project { input, .. } => assert!(
                matches!(input.as_ref(), PlanNode::Project { .. }),
                "top FROM contains the inlined outer projection, got {input:?}"
            ),
            other => panic!("expected the inlined outer projection, got {other:?}"),
        }
        assert_eq!(p.result_columns, vec!["a"]);
    }

    #[test]
    fn derived_table_where_pushes_into_the_inlined_scan() {
        // A WHERE over a pass-through derived projection is pushed into its base scan.
        let p = plan("SELECT a FROM (SELECT a, b FROM t) d WHERE a = 1");
        match under_project(&p.root) {
            PlanNode::Project { input, .. } => match input.as_ref() {
                PlanNode::Filter { input, predicate } => {
                    assert!(
                        matches!(input.as_ref(), PlanNode::SeqScan(s) if s.table == "t"),
                        "filter sits over the base scan, got {input:?}"
                    );
                    match predicate {
                        EvalExpr::Compare { left, .. } => assert_column(left, 0),
                        other => panic!("expected a Compare predicate, got {other:?}"),
                    }
                }
                other => panic!("expected a Filter over the base scan, got {other:?}"),
            },
            other => panic!("expected the inlined derived projection, got {other:?}"),
        }
    }

    // ----- Parenthesized joins in FROM: `( join-clause )` as a table-or-subquery -----
    //
    // The register bases are the #1 risk: a mis-based nested source silently reads the
    // wrong registers. These pin the Source bases (Phase 1) and the built `Join` tree's
    // `left_width` + each `on`'s register space (Phase 2). The KEY invariant is that a
    // parenthesization changes only the join-tree SHAPE, never the flat left-to-right
    // source order — and that a RIGHT-operand sub-join binds its own `on` in a LOCAL
    // 0-based space while the enclosing `on` binds in the absolute scope.

    #[test]
    fn resolve_from_paren_join_keeps_the_flat_source_bases() {
        // A parenthesization does NOT change the flat register order: whether the
        // sub-join sits on the left `(t JOIN u) JOIN v` or the right `t JOIN (u JOIN v)`,
        // the sources are t@0, u@3, v@6 — identical to the flat `t JOIN u JOIN v`.
        let cat = cat();
        for sql in [
            "SELECT * FROM t JOIN u ON t.a = u.c JOIN v ON u.d = v.f", // flat baseline
            "SELECT * FROM t JOIN (u JOIN v ON u.d = v.f) ON t.a = u.c", // paren on right
            "SELECT * FROM (t JOIN u ON t.a = u.c) JOIN v ON u.d = v.f", // paren on left
        ] {
            let (sources, _coalesced) = resolve_from(&cat, &from_of(sql), 0, None)
                .unwrap_or_else(|e| panic!("resolve {sql}: {e:?}"));
            let bases: Vec<usize> = sources.iter().map(|s| s.base()).collect();
            let names: Vec<&str> = sources.iter().map(|s| s.exposed_name()).collect();
            assert_eq!(
                bases,
                vec![0, 2, 4],
                "flat source bases unchanged for `{sql}`"
            );
            assert_eq!(
                names,
                vec!["t", "u", "v"],
                "flat source order unchanged for `{sql}`"
            );
        }
    }

    #[test]
    fn paren_join_on_right_binds_nested_on_local_and_outer_on_absolute() {
        // `t JOIN (u JOIN v ON u.d = v.f) ON t.a = v.e`. Absolute layout: t@0, u@3, v@6.
        // The OUTER `on` (t.a = v.e) binds in the ABSOLUTE scope: t.a = Column(0),
        // v.e = Column(6). The NESTED `on` (u.d = v.f) binds in the sub-join's own LOCAL
        // 0-based space (u@0, v@3): u.d = Column(1), v.f = Column(4) — NOT the absolute
        // Column(4)/Column(7). This is the crux: the executor evaluates the sub-join
        // standalone, so its `on` MUST read local registers.
        let p = plan("SELECT * FROM t JOIN (u JOIN v ON u.d = v.f) ON t.a = v.e");
        let top = expect_join(under_project(&p.root));
        assert_eq!(
            top.left_width, 2,
            "left operand is the single table t (width 3)"
        );
        assert_eq!(
            top.right_width, 4,
            "right operand is the (u JOIN v) sub-join (width 6)"
        );
        // Outer equi-key reads ABSOLUTE registers (t.a=Column(0), v.e=Column(6)); both
        // `t.a=v.e` and the nested `u.d=v.f` are hash keys, so each `on` is stripped to None
        // and the register binding is pinned through the hash keys instead.
        assert_hash_equikey_combined(top, 0, 4);
        // The right child IS the nested join, its equi-key in LOCAL registers (u.d=1, v.f=4).
        let inner = expect_join(top.right.as_ref());
        assert_eq!(inner.left_width, 2, "nested left u (width 3)");
        assert_eq!(inner.right_width, 2, "nested right v (width 3)");
        assert_hash_equikey_combined(inner, 1, 3);
        // A parenthesized right operand is a sub-join, never a single base table, so it

        // it takes a hash/nested strategy via choose_join_strategy.
        assert_eq!(p.result_columns, vec!["a", "b", "c", "d", "e", "f"]);
    }

    #[test]
    fn paren_join_under_right_join_threads_join_type_and_keeps_flat_bases() {
        // LEFT/RIGHT/FULL are the join types; the paren planner path is join-type-agnostic for

        // t.a=u.c) RIGHT JOIN v ON t.a=v.e`: left is the (t JOIN u) sub-join (width 6),
        // right is v (width 3), join_type is Right, and the outer ON is absolute
        // t.a=Column(0), v.e=Column(6). RIGHT/FULL never uses IndexNestedLoop (the executor
        // rejects it), so the strategy is hash/nested here too.
        let p = plan("SELECT * FROM (t JOIN u ON t.a = u.c) RIGHT JOIN v ON t.a = v.e");
        let top = expect_join(under_project(&p.root));
        assert!(
            matches!(top.join_type, JoinType::Right),
            "RIGHT threaded from op.kind, got {:?}",
            top.join_type
        );
        assert_eq!(top.left_width, 4, "left (t JOIN u) sub-join width 6");
        assert_eq!(top.right_width, 2, "right v width 3");
        // The RIGHT-join equi-key is a hash key too (Hash serves Right); its absolute
        // registers (t.a=Column(0), v.e=Column(6)) are pinned through the hash keys.
        assert_hash_equikey_combined(top, 0, 4);
        // The left child is the (t JOIN u) sub-join; its `t.a=u.c` equi-key is a hash key
        // in the sub-join's own local register space (t.a=Column(0), u.c=Column(3)).
        let inner = expect_join(top.left.as_ref());
        assert_eq!(inner.left_width, 2);
        assert_eq!(inner.right_width, 2);
        assert_hash_equikey_combined(inner, 0, 2);
    }

    #[test]
    fn paren_join_on_left_builds_a_left_child_subjoin() {
        // `(t JOIN u ON t.a = u.c) JOIN v ON u.d > v.f`. The left operand is the sub-join,
        // so the top join's `left_width` is the COMBINED t+u width (6), and its left child
        // is itself a Join. The outer `on` (u.d > v.f) is absolute: u.d = Column(4) (u@3,
        // col 1), v.f = Column(7). A left-position sub-join's local base is 0 (it is
        // leftmost), so its inner `on` (t.a = u.c) is Column(0) = Column(3).
        let p = plan("SELECT * FROM (t JOIN u ON t.a = u.c) JOIN v ON u.d > v.f");
        let top = expect_join(under_project(&p.root));
        assert_eq!(
            top.left_width, 4,
            "left operand is the (t JOIN u) sub-join (width 6)"
        );
        assert_eq!(
            top.right_width, 2,
            "right operand is the single table v (width 3)"
        );
        // The outer `u.d>v.f` is no equality, so it stays on the node in full.
        assert_col_cmp(
            top.on.as_ref().expect("outer ON"),
            ComparisonOp::Greater,
            3,
            5,
        );
        // The inner `t.a=u.c` IS a hash key, stripped into the strategy.
        let inner = expect_join(top.left.as_ref());
        assert_eq!(inner.left_width, 2);
        assert_eq!(inner.right_width, 2);
        assert_hash_equikey_combined(inner, 0, 2);
    }

    #[test]
    fn sole_paren_join_is_the_whole_from_and_matches_the_flat_join() {
        // `FROM (t JOIN u ON t.a = u.c)` — a parenthesized join as the ENTIRE FROM.
        // Wrapping the whole FROM changes nothing, so the plan equals `FROM t JOIN u`:
        // one Join, left_width 3, right_width 3, on Column(0) = Column(3).
        let p = plan("SELECT * FROM (t JOIN u ON t.a = u.c)");
        let j = expect_join(under_project(&p.root));
        assert_eq!(j.left_width, 2);
        assert_eq!(j.right_width, 2);
        assert_hash_equikey_combined(j, 0, 2);
        assert_eq!(p.result_columns, vec!["a", "b", "c", "d"]);
    }

    #[test]
    fn both_operands_parenthesized_builds_two_subjoin_children() {
        // `(t JOIN u ON t.a=u.c) JOIN (v JOIN w ON v.e=w.a) ON t.a = v.e`. Absolute:
        // t@0, u@3, v@6, w@9. BOTH operands are sub-joins: top.left_width = 6 (t+u),
        // top.right_width = 6 (v+w). The outer `on` (t.a = v.e) is absolute: Column(0) =
        // Column(6). The RIGHT sub-join's `on` (v.e = w.a) is LOCAL (v@0, w@3):
        // Column(0) = Column(3), NOT the absolute Column(6)=Column(9).
        let p =
            plan("SELECT * FROM (t JOIN u ON t.a = u.c) JOIN (v JOIN w ON v.e = w.a) ON t.a = v.e");
        let top = expect_join(under_project(&p.root));
        assert_eq!(top.left_width, 4, "left (t JOIN u) width 6");
        assert_eq!(top.right_width, 4, "right (v JOIN w) width 6");
        // All three equi-keys are integer = integer hash keys. The outer key is pinned in
        // ABSOLUTE registers (t.a=Column(0), v.e=Column(6)); each sub-join's key is pinned
        // in its own LOCAL 0-based space (Column(0)=Column(3)).
        assert_hash_equikey_combined(top, 0, 4);
        let left = expect_join(top.left.as_ref());
        assert_hash_equikey_combined(left, 0, 2);
        let right = expect_join(top.right.as_ref());
        assert_hash_equikey_combined(right, 0, 2);
    }

    #[test]
    fn derived_schema_inherits_bare_column_collation() {
        use super::derived_schema;
        use coordinator_types::Collation;

        let string_col = col("s", TEXT);
        let c = TestCatalog::single(
            coordinator_types::DatabaseId::DEFAULT,
            vec![
                tdef("t", vec![col("a", INT), col("b", TEXT)]),
                tdef("tc", vec![string_col]),
            ],
        );
        let schema = |sql: &str| {
            let ast = parse(sql).expect("parse ok");
            let stmt = ast.statements.into_iter().next().expect("one statement");
            let Statement::Select(sel) = stmt else {
                panic!("expected a SELECT: {sql}")
            };
            derived_schema(&c, &sel).expect("derived_schema ok")
        };

        let s = schema("SELECT a, b AS x FROM t");
        let names: Vec<&str> = s.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["a", "x"]);
        assert!(
            s.iter().all(|c| c.data_type == super::pending_type()),
            "types are pending"
        );

        let s = schema("SELECT * FROM tc");
        assert_eq!(
            s[0].collation,
            Collation::Binary,
            "`*` uses binary equality"
        );
        let s = schema("SELECT s FROM tc");
        assert_eq!(
            s[0].collation,
            Collation::Binary,
            "bare `s` uses binary equality"
        );
        let s = schema("SELECT concat(s, '') AS z FROM tc");
        assert_eq!(
            s[0].collation,
            Collation::Binary,
            "an expression's collation is BINARY"
        );
    }

    #[test]
    fn join_side_classification_handles_non_capturing_and_capturing_lambdas() {
        let c = TestCatalog::single(
            coordinator_types::DatabaseId::DEFAULT,
            vec![
                tdef("a", vec![col("id", "Int64"), col("arr", "Array(Int64)")]),
                tdef("b", vec![col("id", "Int64"), col("arr", "Array(Int64)")]),
            ],
        );
        let plan_with = |sql: &str| {
            let ast = parse(sql).expect("parse ok");
            let stmt = ast.statements.first().expect("one statement");
            QueryPlanner::new().plan(stmt, &c).expect("plan ok")
        };

        // Non-capturing lambda on the right side is RightOnly, so the join uses a hash
        // key and preserves the lambda parameter register (`Column(0)`) instead of
        // mistaking it for left-table column 0 or rebasing it.
        let p = plan_with("SELECT a.id FROM a JOIN b ON a.arr = array_map(x -> x + 1, b.arr)");
        let j = expect_join(under_project(&p.root));
        let JoinStrategy::Hash { right_keys, .. } = &j.strategy else {
            panic!("expected hash join, got {:?}", j.strategy);
        };
        let EvalExpr::HigherOrderFunc { args, lambdas, .. } = &right_keys[0] else {
            panic!(
                "expected HigherOrderFunc right key, got {:?}",
                right_keys[0]
            );
        };
        assert!(matches!(args[0], EvalExpr::Column(1)), "b.arr rebased to 1");
        assert!(!lambdas[0].captures);
        assert_eq!(lambdas[0].parameter_base, 0);

        // Capturing lambda whose body ignores its parameter still depends on the full
        // combined row width (`parameter_base`), so it must stay in the combined `on`
        // rather than rebasing onto a narrower standalone right row.
        let p = plan_with("SELECT a.id FROM a JOIN b ON a.arr = array_map(x -> b.id, b.arr)");
        let j = expect_join(under_project(&p.root));
        assert!(
            matches!(j.strategy, JoinStrategy::NestedLoop),
            "capturing lambda must not be rebased into a standalone right hash key"
        );
    }
}
