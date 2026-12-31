/*!
 * Phase 1: resolve the `FROM` clause tree into visible [`Source`] bindings and `USING` /
 * `NATURAL` coalesced columns.
 */

use std::cell::{Cell, RefCell};
use std::sync::Arc;

use coordinator_catalog::Catalog;
use coordinator_sql::{
    FromClause, JoinConstraint, JoinKind, JoinOperator, JoinTree, TableOrSubquery,
};
use coordinator_types::{
    Collation, DatabaseId, Error, ErrorCode, Result, SupertypeMode, least_supertype,
};

use crate::bind::scope::SynthCol;
use crate::bind::{Coalesced, ResolvedColumn, Scope, Source};
use crate::plan::{CtePlan, PlanNode};
use crate::plan_ctx::PlanCtx;

use super::build::natural_columns;
use super::derived_schema;
use super::lateral::{
    resolve_correlated_derived, resolve_lateral_subquery, resolve_lateral_table_function,
    resolve_sql_udtf,
};
use super::leaf::compile_derived;
use super::pivot::{resolve_pivot, resolve_unpivot};
use super::schema::{derived_schema_with, qualified_table_name, resolve_ref_db};
use super::table_function::{
    apply_table_function_column_aliases, bind_table_function, check_table,
};

pub(super) fn table_width(source: &Source) -> usize {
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
pub(super) const JOIN_FILL_NULLS: bool = true;

#[allow(clippy::too_many_arguments)]
pub(super) fn resolve_tree<'a>(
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
pub(super) fn resolve_leaf<'a>(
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
            column_aliases,
            lateral: true,
        } => {
            let src = resolve_lateral_table_function(
                catalog,
                ctx,
                name,
                args,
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
            final_,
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
                if *final_ {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "FINAL is only supported on base tables whose engine supports FINAL",
                    ));
                }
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
                if *final_ {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "FINAL is not supported on system tables",
                    ));
                }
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
                if *final_ {
                    table
                        .storage
                        .require(coordinator_catalog::Capability::FinalRead, &table.name)?;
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
                if *final_ {
                    target
                        .storage
                        .require(coordinator_catalog::Capability::FinalRead, &target.name)?;
                }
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
                if *final_ {
                    return Err(Error::new(
                        ErrorCode::UnsupportedFeature,
                        "FINAL is not supported on views",
                    ));
                }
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
            name,
            args,
            alias,
            column_aliases,
            ..
        } => {
            if name.schema.is_none()
                && let Some(udf) = catalog.user_function(&name.name)?
            {
                return resolve_sql_udtf(
                    catalog,
                    ctx,
                    udf,
                    args,
                    alias.as_deref(),
                    column_aliases,
                    base,
                );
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
            let mut columns: Vec<SynthCol> = bound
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
            apply_table_function_column_aliases(&mut columns, column_aliases)?;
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
