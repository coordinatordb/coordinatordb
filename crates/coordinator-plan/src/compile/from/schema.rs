/*!
 * Catalog reference resolution, system-write guards, and Phase-1 derived/view schema
 * inference.
 */

use std::sync::Arc;

use coordinator_catalog::Catalog;
use coordinator_sql::{Expr, QualifiedName, ResultColumn, Select, SelectBody, SelectCore};
use coordinator_types::{Collation, DataType, DatabaseId, Error, ErrorCode, Result};

use crate::bind::scope::SynthCol;
use crate::bind::{Scope, Source};
use crate::colname::output_column_name;
use crate::plan_ctx::PlanCtx;

use super::resolve_from;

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
pub(super) fn synth_col(name: String, data_type: DataType) -> SynthCol {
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
pub(super) fn synth_col_collated(name: String, collation: Collation) -> SynthCol {
    SynthCol {
        name,
        collation,
        data_type: pending_type(),
        hidden: false,
        register: None,
    }
}
