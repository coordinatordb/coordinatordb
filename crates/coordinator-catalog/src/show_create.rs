use coordinator_sql::{
    ColumnConstraint, ColumnConstraintKind, ColumnDef as SqlColumnDef, CreateMaterializedView,
    CreateTable, CreateTableBody, DefaultValue, EngineSpec, Expr, FrameBound, FunctionArgs,
    IdentitySpec, InRhs, JoinConstraint, JoinTree, Layout, OverClause, QualifiedName, ResultColumn,
    Select, SelectBody, SelectCore, Setting, Statement, StorageClause, StorageKey, TableConstraint,
    TableConstraintKind, TableOrSubquery, TypedColumn, WindowSpec, format_create_materialized_view,
    format_create_table, format_create_view, format_expr, format_select, format_storage_clause,
    parse,
};
use coordinator_types::{Error, Result};
use std::cell::RefCell;

use crate::def::{ColumnDef, MaterializedViewDef, TableDef, ViewDef};

#[derive(Debug, Clone)]
pub struct TableText {
    /** The definition as the statement that would create it. */
    create: CreateTable,
    /** The partitioning key (`PARTITION BY`), if declared. */
    partition_key: Option<StorageKey>,
    /** The sorting key: `ORDER BY`, else `PRIMARY KEY`; `None` without one. */
    sorting_key: Option<StorageKey>,
    /** The primary key: `PRIMARY KEY`, else the sorting key; `None` without one. */
    primary_key: Option<StorageKey>,
    /** The sampling key expression (`SAMPLE BY`), if declared. */
    sample_key: Option<Expr>,
}

impl TableText {
    /**
     * The text of table `def` of database `database` (`None` for a temporary table).
     * `recorded` are the settings the table's engine records in every table's storage
     * clause when the statement does not give them (ColumnStore records
     * `index_step`); they are appended to the clause's own settings.
     *
     * # Errors
     *
     * * `FORMAT_ERROR` `malformed column DEFAULT expression: ...` - a column's stored
     *   `DEFAULT` text does not parse as one expression (the stored definition is
     *   corrupt).
     */
    pub fn new(database: Option<&str>, def: &TableDef, recorded: &[Setting]) -> Result<TableText> {
        let columns = def
            .columns
            .iter()
            .map(|c| column_def(def, c))
            .collect::<Result<Vec<_>>>()?;
        let mut storage = def.storage.clause.clone().unwrap_or_default();
        if storage.engine.is_none() && !def.storage.engine.is_empty() {
            storage.engine = Some(EngineSpec {
                name: def.storage.engine.clone(),
                args: Vec::new(),
            });
        }
        for setting in recorded {
            if !storage.settings.iter().any(|s| s.name == setting.name) {
                storage.settings.push(setting.clone());
            }
        }
        // A table without a sorting key shows none, whatever its clause says. Either key
        // stands for the other when only one is written, as the storage resolves them;
        // The engine writes the `ORDER BY` a lone `PRIMARY KEY` implies into the text.
        let keyed = def.storage.sorting_key.is_some();
        if keyed && storage.order_by.is_none() {
            storage.order_by = storage.primary_key.clone();
        }
        if keyed && storage.order_by.is_none() {
            storage.order_by = Some(StorageKey {
                elements: Vec::new(),
                parenthesized: true,
            });
        }
        let partition_key = storage
            .partition_by
            .clone()
            .filter(|_| def.storage.partition_key.is_some());
        let sorting_key = storage.order_by.clone().filter(|_| keyed);
        let primary_key = storage
            .primary_key
            .clone()
            .or_else(|| sorting_key.clone())
            .filter(|_| keyed);
        let sample_key = storage.sample_by.clone().filter(|_| keyed);
        let create = CreateTable {
            uuid: None,
            temp: database.is_none(),
            if_not_exists: false,
            name: QualifiedName {
                schema: database.map(str::to_string),
                name: def.name.clone(),
            },
            body: CreateTableBody::Columns {
                columns,
                constraints: table_constraints(def),
            },
            storage: (storage != StorageClause::default()).then_some(storage),
        };
        Ok(TableText {
            create,
            partition_key,
            sorting_key,
            primary_key,
            sample_key,
        })
    }

    /** The `CREATE TABLE` statement: `SHOW CREATE TABLE` (multi-line) or `create_statement`. */
    pub fn create_query(&self, layout: Layout) -> String {
        format_create_table(&self.create, layout)
    }

    /**
     * The storage clause without `ENGINE = ` (`engine_clause`): `ColumnStore ORDER BY a
     * SETTINGS index_step = 8192`; empty for a table without an engine name.
     */
    pub fn engine_full(&self) -> String {
        self.create
            .storage
            .as_ref()
            .map(format_storage_clause)
            .unwrap_or_default()
    }

    /** The partitioning key's elements joined by `, ` (`partition_expression`); empty without one or for `PARTITION BY tuple()`. */
    pub fn partition_key(&self) -> String {
        key_text(self.partition_key.as_ref())
    }

    /**
     * The sorting key's elements joined by `, ` (`sorting_key`); empty without one or for
     * `ORDER BY tuple()`.
     */
    pub fn sorting_key(&self) -> String {
        key_text(self.sorting_key.as_ref())
    }

    /** The primary key's elements joined by `, ` (`primary_key`), as [`Self::sorting_key`]. */
    pub fn primary_key(&self) -> String {
        key_text(self.primary_key.as_ref())
    }

    /** The sampling key expression (`SAMPLE BY`), or empty when absent. */
    pub fn sample_key(&self) -> String {
        self.sample_key
            .as_ref()
            .map(format_expr)
            .unwrap_or_default()
    }
}

/**
 * The key `key` as the engine's `system.table_catalog` lists one: its items written one-line and
 * joined by `, ` (`ORDER BY (a, b)` and `ORDER BY tuple(a, b)` give `a, b`, `ORDER BY
 * tuple()` and no key nothing), except that one element written in parentheses keeps
 * them (`ORDER BY (a)` gives `(a)`).
 */
fn key_text(key: Option<&StorageKey>) -> String {
    match key {
        None => String::new(),
        Some(StorageKey {
            elements,
            parenthesized: true,
        }) if elements.len() == 1 => {
            format!("({})", format_expr(&elements[0]))
        }
        Some(key) => key
            .items()
            .iter()
            .map(format_expr)
            .collect::<Vec<_>>()
            .join(", "),
    }
}

/**
 * The kind and text of the column's default, as `system.column_catalog` shows them in
 * `default_clause_kind` and `default_sql`: `DEFAULT` with the default's expression,
 * `REALIZED` / `ALIAS` with a stored / virtual generated column's expression;
 * `None` for a column without either.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` `malformed column DEFAULT expression: ...` - the stored `DEFAULT`
 *   text does not parse as one expression.
 *
 * # Examples
 *
 * ```
 * use coordinator_catalog::{column_default, ColumnDef};
 * use coordinator_types::DataType;
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let mut c = ColumnDef::new("a", DataType::Int32);
 * assert_eq!(column_default(&c)?, None);
 * c.default = Some("1+2".into());
 * assert_eq!(column_default(&c)?, Some(("DEFAULT", "1 + 2".to_string())));
 * # Ok(())
 * # }
 * ```
 */
pub fn column_default(column: &ColumnDef) -> Result<Option<(&'static str, String)>> {
    if let Some(generated) = &column.generated {
        let kind = if generated.stored {
            "REALIZED"
        } else {
            "ALIAS"
        };
        return Ok(Some((kind, format_expr(&generated.expr))));
    }
    match &column.default {
        Some(text) => Ok(Some(("DEFAULT", format_expr(&parse_default(text)?)))),
        None => Ok(None),
    }
}

/**
 * The stored `DEFAULT` text `text` parsed as an expression: the single projection of
 * `SELECT <text>`, as the planner reads it.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` `malformed column DEFAULT expression: ...` - anything else.
 */
fn parse_default(text: &str) -> Result<Expr> {
    let malformed = || Error::format(format!("malformed column DEFAULT expression: {text}"));
    let ast = parse(&format!("SELECT {text}")).map_err(|_| malformed())?;
    let [Statement::Select(select)] = ast.statements.as_slice() else {
        return Err(malformed());
    };
    let SelectBody::Select(SelectCore::Query { columns, .. }) = &select.body else {
        return Err(malformed());
    };
    match columns.as_slice() {
        [ResultColumn::Expr { expr, .. }] => Ok(expr.clone()),
        _ => Err(malformed()),
    }
}

/** Format `def` as canonical `CREATE TABLE` with table UUID, `IF NOT EXISTS`, and identity sequence UUIDs (for replication/bootstrap). */
pub fn table_create_with_metadata(
    database: Option<&str>,
    def: &TableDef,
    layout: Layout,
) -> Result<String> {
    let mut text = TableText::new(database, def, &[])?;
    text.create.if_not_exists = true;
    text.create.uuid = Some(def.storage.table_id);
    if let CreateTableBody::Columns { columns, .. } = &mut text.create.body {
        for (sql_col, def_col) in columns.iter_mut().zip(&def.columns) {
            if let Some(identity) = &def_col.identity {
                for constraint in &mut sql_col.constraints {
                    if let ColumnConstraintKind::Identity(spec) = &mut constraint.kind {
                        spec.sequence_name = Some(identity.sequence_name.clone());
                        spec.sequence_uuid = Some(identity.sequence_uuid);
                    }
                }
            }
        }
    }
    Ok(format_create_table(&text.create, layout))
}

fn column_def(_def: &TableDef, c: &ColumnDef) -> Result<SqlColumnDef> {
    let mut constraints = Vec::new();
    let mut push = |kind| constraints.push(ColumnConstraint { name: None, kind });
    if let Some(generated) = &c.generated {
        push(ColumnConstraintKind::Generated {
            expr: generated.expr.clone(),
            stored: generated.stored,
        });
    } else if let Some(identity) = &c.identity {
        push(ColumnConstraintKind::Identity(IdentitySpec {
            kind: identity.kind,
            options: identity.options.clone(),
            sequence_name: None,
            sequence_uuid: None,
        }));
    } else if let Some(text) = &c.default {
        let expr = parse_default(text)?;
        push(ColumnConstraintKind::Default(DefaultValue::Expr {
            expr: Box::new(expr),
            sql: text.clone(),
        }));
    }
    if let Some(locale) = &c.collation {
        push(ColumnConstraintKind::Collate(locale.clone()));
    }
    if let Some(expr) = &c.ttl {
        push(ColumnConstraintKind::Ttl(expr.clone()));
    }
    if !c.codec.is_empty() {
        push(ColumnConstraintKind::Codec(c.codec.clone()));
    }
    Ok(SqlColumnDef {
        name: c.name.clone(),
        type_name: Some(c.data_type.to_string()),
        constraints,
    })
}

/** The table's CHECK expressions, preserving their optional constraint names. */
fn table_constraints(def: &TableDef) -> Vec<TableConstraint> {
    def.checks
        .iter()
        .map(|check| TableConstraint {
            name: check.name.clone(),
            kind: TableConstraintKind::Check(check.expr.clone()),
        })
        .chain(def.constraints.uniques.iter().map(|unique| {
            TableConstraint {
                name: unique.name.clone(),
                kind: TableConstraintKind::Unique {
                    columns: unique
                        .columns
                        .iter()
                        .map(|&position| coordinator_sql::IndexedColumn {
                            target: coordinator_sql::IndexedColumnTarget::Name(
                                def.columns[position].name.clone(),
                            ),
                            order: None,
                        })
                        .collect(),
                },
            }
        }))
        .chain(def.constraints.foreign_keys.iter().map(|key| {
            TableConstraint {
                name: key.name.clone(),
                kind: TableConstraintKind::ForeignKey(coordinator_sql::ForeignKey {
                    columns: key
                        .columns
                        .iter()
                        .map(|&position| def.columns[position].name.clone())
                        .collect(),
                    references: key.parent.clone(),
                    referenced_uuid: None,
                    referenced_columns: key.parent_columns.clone(),
                    on_delete: key.on_delete,
                    on_update: key.on_update,
                }),
            }
        }))
        .chain(def.projections().iter().map(|projection| {
            TableConstraint {
                name: None,
                kind: TableConstraintKind::Projection(coordinator_sql::ProjectionDeclaration {
                    name: projection.name.clone(),
                    keys: projection
                        .keys
                        .iter()
                        .map(|&i| def.columns[i].name.clone())
                        .collect(),
                    aggregates: projection
                        .aggregates
                        .iter()
                        .map(|agg| (agg.kind, agg.column.map(|i| def.columns[i].name.clone())))
                        .collect(),
                    id: None,
                }),
            }
        }))
        .chain(def.skipping_indexes().iter().map(|index| TableConstraint {
            name: None,
            kind: TableConstraintKind::Index(coordinator_sql::IndexDeclaration {
                name: index.name.clone(),
                expr: index.expr.clone(),
                kind: index.sql_kind.clone(),
                granularity: index.granularity,
                id: None,
            }),
        }))
        .collect()
}

/**
 * The database whose table or view an unqualified name in a view's query reads, as the
 * view's text names it: `Ok(Some(database))`, or `Ok(None)` to leave the name as written
 * (a temporary object, which has no database in the engine, or no object at all).
 *
 * Stored views qualify definite table references at creation. Ambiguous IN names
 * retain their spelling and use the creation-session database during binding.
 *
 * # Errors
 *
 * The catalog's errors while it looks the name up.
 */
pub type TableHome<'a> = dyn Fn(&str) -> Result<Option<String>> + 'a;

struct TableContext<'a> {
    home: &'a TableHome<'a>,
    references: Option<&'a RefCell<Vec<QualifiedName>>>,
}

/**
 * The text of view `view` of database `database` (`None` for a temporary view):
 * `CREATE VIEW db.v (typed columns) AS SELECT ...`, the tables the query reads
 * qualified by the database `home` names for each, as `SHOW CREATE VIEW` and
 * `create_statement` write it.
 *
 * # Arguments
 *
 * * `columns` - The view's columns with their types, as its query gives them; `None`
 *   for a view whose query no longer compiles (a table it reads was dropped), which is
 *   written with the column names its statement gives, if any.
 * * `home` - The database of an unqualified table name of the query ([`TableHome`]).
 *
 * # Errors
 *
 * * `FORMAT_ERROR` `malformed view definition: ...` - the stored text is not one
 *   `CREATE VIEW` statement.
 * * The errors of `home`.
 *
 * # Examples
 *
 * ```
 * use coordinator_catalog::{view_create_query, ViewDef};
 * use coordinator_sql::{Layout, TypedColumn};
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let view = ViewDef { uuid: 7, name: "v".into(), sql: "CREATE VIEW v AS SELECT id FROM t".into() };
 * let columns = [TypedColumn { name: "id".into(), type_name: "UInt64".into() }];
 * let home = |_: &str| Ok(Some("default".to_string()));
 * assert_eq!(
 *     view_create_query(Some("default"), &view, Some(&columns), &home, Layout::MultiLine)?,
 *     "CREATE VIEW default.v\n(\n    `id` UInt64\n)\nAS SELECT id\nFROM default.t",
 * );
 * # Ok(())
 * # }
 * ```
 */
pub fn view_create_query(
    database: Option<&str>,
    view: &ViewDef,
    columns: Option<&[TypedColumn]>,
    home: &TableHome<'_>,
    layout: Layout,
) -> Result<String> {
    let mut create = parse_view(view)?;
    create.temp = database.is_none();
    create.or_replace = false;
    create.if_not_exists = false;
    create.uuid = None;
    create.name = QualifiedName {
        schema: database.map(str::to_string),
        name: view.name.clone(),
    };
    qualify_select(
        &mut create.select,
        &TableContext {
            home,
            references: None,
        },
        &mut Vec::new(),
    )?;
    if let Some(names) = &create.columns {
        name_columns(&mut create.select.body, names);
    }
    Ok(format_create_view(&create, columns, layout))
}

/**
 * Qualify unqualified table references inside `select` using `home` (skipping CTE names).
 *
 * Used when storing persistent or temporary SQL user-defined table functions (`RETURNS TABLE`)
 * so unqualified table references stay bound to the creation session's database across `USE`,
 * restarts, and replication.
 *
 * # Errors
 *
 * Propagates any error returned by `home`.
 */
pub fn qualify_select_tables(select: &mut Select, home: &TableHome<'_>) -> Result<()> {
    qualify_select(
        select,
        &TableContext {
            home,
            references: None,
        },
        &mut Vec::new(),
    )
}

/**
 * The query of view `view` on one line, its tables qualified by the database `home`
 * names for each, as `system.table_catalog.view_query` shows it.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` `malformed view definition: ...` - the stored text is not one
 *   `CREATE VIEW` statement.
 * * The errors of `home`.
 *
 * # Examples
 *
 * ```
 * use coordinator_catalog::{view_as_select, ViewDef};
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let view = ViewDef { uuid: 7, name: "v".into(), sql: "CREATE VIEW v AS WITH c AS (SELECT 1) SELECT * FROM t, c".into() };
 * let home = |_: &str| Ok(Some("default".to_string()));
 * assert_eq!(view_as_select(&view, &home)?, "WITH c AS (SELECT 1) SELECT * FROM default.t, c");
 * # Ok(())
 * # }
 * ```
 */
pub fn view_as_select(view: &ViewDef, home: &TableHome<'_>) -> Result<String> {
    let mut create = parse_view(view)?;
    qualify_select(
        &mut create.select,
        &TableContext {
            home,
            references: None,
        },
        &mut Vec::new(),
    )?;
    if let Some(names) = &create.columns {
        name_columns(&mut create.select.body, names);
    }
    Ok(format_select(&create.select, Layout::OneLine))
}

/**
 * Give the result columns of every `SELECT` of `body` the names of a view's column list
 * (`CREATE VIEW v (p, q) AS SELECT 1, 2 AS z` shows `SELECT 1 AS p, 2 AS q`), as
 * The engine writes them into the query it keeps. A `SELECT` with `*` or a different
 * number of columns, and `VALUES`, keep their columns: the list then names the columns
 * of the result only.
 */
fn name_columns(body: &mut SelectBody, names: &[String]) {
    match body {
        SelectBody::Select(SelectCore::Query { columns, .. }) if columns.len() == names.len() => {
            if columns
                .iter()
                .all(|c| matches!(c, ResultColumn::Expr { .. }))
            {
                for (column, name) in columns.iter_mut().zip(names) {
                    if let ResultColumn::Expr { alias, .. } = column {
                        *alias = Some(name.clone());
                    }
                }
            }
        }
        SelectBody::Select(_) => {}
        SelectBody::Paren(select) => name_columns(&mut select.body, names),
        SelectBody::Compound { left, right, .. } => {
            name_columns(left, names);
            name_columns(right, names);
        }
    }
}

/**
 * The stored statement of `view`, parsed.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` `malformed view definition: ...` - it is not one `CREATE VIEW`.
 */
fn parse_view(view: &ViewDef) -> Result<coordinator_sql::CreateView> {
    let malformed = || Error::format(format!("malformed view definition: {}", view.sql));
    let mut ast = parse(&view.sql).map_err(|_| malformed())?;
    match ast.statements.pop() {
        Some(Statement::CreateView(create)) if ast.statements.is_empty() => Ok(*create),
        _ => Err(malformed()),
    }
}

/**
 * Definite named FROM dependencies, including nested subqueries and CTE bodies.
 * Reuse qualification's lexical CTE scopes; ambiguous IN identifiers require the
 * binder and must not become false table edges during metadata cycle checks.
 * Missing sources are recorded without trying to derive their columns.
 *
 * # Errors
 *
 * `FORMAT_ERROR` for malformed stored view SQL.
 */
pub(crate) fn view_table_references(view: &ViewDef) -> Result<Vec<QualifiedName>> {
    let mut create = parse_view(view)?;
    let home = |_: &str| Ok(create.name.schema.clone());
    let references = RefCell::new(Vec::new());
    qualify_select(
        &mut create.select,
        &TableContext {
            home: &home,
            references: Some(&references),
        },
        &mut Vec::new(),
    )?;
    Ok(references.into_inner())
}

/**
 * Parse the stored `CREATE MATERIALIZED VIEW` statement of `mv`.
 *
 * # Errors
 *
 * `FORMAT_ERROR` when `mv.sql` is not one `CREATE MATERIALIZED VIEW` statement.
 */
pub fn parse_mv(mv: &MaterializedViewDef) -> Result<CreateMaterializedView> {
    let malformed = || {
        Error::format(format!(
            "malformed materialized view definition: {}",
            mv.sql
        ))
    };
    let mut ast = parse(&mv.sql).map_err(|_| malformed())?;
    match ast.statements.pop() {
        Some(Statement::CreateMaterializedView(create)) if ast.statements.is_empty() => Ok(*create),
        _ => Err(malformed()),
    }
}

/**
 * Render `SHOW CREATE MATERIALIZED VIEW` for `mv`, qualifying tables via `home`
 * and hiding internal metadata UUIDs.
 *
 * # Errors
 *
 * `FORMAT_ERROR` for malformed stored SQL or any error from `home`.
 */
pub fn mv_create_query(
    database: Option<&str>,
    mv: &MaterializedViewDef,
    columns: Option<&[TypedColumn]>,
    home: &TableHome<'_>,
    layout: Layout,
) -> Result<String> {
    let mut create = parse_mv(mv)?;
    create.or_replace = false;
    create.if_not_exists = false;
    create.uuid = None;
    create.inner_uuid = None;
    create.populate = false;
    create.name = QualifiedName {
        schema: database.map(str::to_string),
        name: mv.name.clone(),
    };
    if let Some(to) = &mut create.to
        && to.schema.is_none()
        && let Some(db) = home(&to.name)?
    {
        to.schema = Some(db);
    }
    qualify_select(
        &mut create.select,
        &TableContext {
            home,
            references: None,
        },
        &mut Vec::new(),
    )?;
    if let Some(names) = &create.column_names {
        name_columns(&mut create.select.body, names);
    }
    Ok(format_create_materialized_view(&create, columns, layout))
}

/**
 * Render the defining `SELECT` of materialized view `mv` on one line with qualified
 * table names, as shown in `system.table_catalog.view_query`.
 */
pub fn mv_as_select(mv: &MaterializedViewDef, home: &TableHome<'_>) -> Result<String> {
    let mut create = parse_mv(mv)?;
    qualify_select(
        &mut create.select,
        &TableContext {
            home,
            references: None,
        },
        &mut Vec::new(),
    )?;
    if let Some(names) = &create.column_names {
        name_columns(&mut create.select.body, names);
    }
    Ok(format_select(&create.select, Layout::OneLine))
}

/** Collect all definite FROM table references in `select`, qualifying unqualified names with `home_db`. */
pub fn select_table_references(
    select: &Select,
    home_db: Option<&str>,
) -> Result<Vec<QualifiedName>> {
    let mut select = select.clone();
    let home = |_: &str| Ok(home_db.map(str::to_string));
    let references = RefCell::new(Vec::new());
    qualify_select(
        &mut select,
        &TableContext {
            home: &home,
            references: Some(&references),
        },
        &mut Vec::new(),
    )?;
    Ok(references.into_inner())
}

/** Collect all definite FROM table references of materialized view `mv`. */
pub fn mv_table_references(mv: &MaterializedViewDef) -> Result<Vec<QualifiedName>> {
    let create = parse_mv(mv)?;
    select_table_references(&create.select, create.name.schema.as_deref())
}

/**
 * Return the leftmost physical table reference in `select` (the triggering source of an
 * incremental materialized view), resolving through leftmost joins, subqueries, `PIVOT`/`UNPIVOT`,
 * and non-recursive CTEs defined in `select.with`.
 */
pub fn select_leftmost_source(select: &Select) -> Option<QualifiedName> {
    let mut visited_ctes = Vec::new();
    leftmost_in_select(select, &[], &mut visited_ctes)
}

/** Return the leftmost triggering source table of materialized view `mv`, qualified with its home DB if bare. */
pub fn mv_leftmost_source(mv: &MaterializedViewDef) -> Result<Option<QualifiedName>> {
    let create = parse_mv(mv)?;
    let mut found = select_leftmost_source(&create.select);
    if let Some(name) = &mut found
        && name.schema.is_none()
    {
        name.schema = create.name.schema.clone();
    }
    Ok(found)
}

fn leftmost_in_select<'a>(
    select: &'a Select,
    outer_ctes: &[(&'a coordinator_sql::Cte, usize)],
    visited_ctes: &mut Vec<*const coordinator_sql::Cte>,
) -> Option<QualifiedName> {
    let mut ctes: Vec<(&'a coordinator_sql::Cte, usize)> = outer_ctes.to_vec();
    if let Some(with) = &select.with {
        let base_len = ctes.len();
        let full_len = base_len + with.ctes.len();
        for (idx, cte) in with.ctes.iter().enumerate() {
            // Non-recursive CTEs only see outer CTEs and earlier siblings, never themselves
            // or later siblings; so `WITH t AS (SELECT * FROM t)` resolves the inner `t` to
            // the physical table `t` rather than treating it as a self-cycle.
            let visible = if with.recursive {
                full_len
            } else {
                base_len + idx
            };
            ctes.push((cte, visible));
        }
    }
    leftmost_in_body(&select.body, &ctes, visited_ctes)
}

fn leftmost_in_body<'a>(
    body: &'a SelectBody,
    ctes: &[(&'a coordinator_sql::Cte, usize)],
    visited_ctes: &mut Vec<*const coordinator_sql::Cte>,
) -> Option<QualifiedName> {
    match body {
        SelectBody::Select(SelectCore::Query { from, .. }) => from
            .as_ref()
            .and_then(|tree| leftmost_in_join(tree, ctes, visited_ctes)),
        SelectBody::Select(SelectCore::Values { .. }) => None,
        SelectBody::Paren(inner) => leftmost_in_select(inner, ctes, visited_ctes),
        SelectBody::Compound { left, .. } => leftmost_in_body(left, ctes, visited_ctes),
    }
}

fn leftmost_in_join<'a>(
    tree: &'a JoinTree,
    ctes: &[(&'a coordinator_sql::Cte, usize)],
    visited_ctes: &mut Vec<*const coordinator_sql::Cte>,
) -> Option<QualifiedName> {
    match tree {
        JoinTree::Table(src) => leftmost_in_source(src, ctes, visited_ctes),
        JoinTree::Join { left, .. } => leftmost_in_join(left, ctes, visited_ctes),
    }
}

fn leftmost_in_source<'a>(
    source: &'a TableOrSubquery,
    ctes: &[(&'a coordinator_sql::Cte, usize)],
    visited_ctes: &mut Vec<*const coordinator_sql::Cte>,
) -> Option<QualifiedName> {
    match source {
        TableOrSubquery::Table { name, .. } => {
            if name.schema.is_none()
                && let Some(&(cte, visible)) = ctes
                    .iter()
                    .rev()
                    .find(|(c, _)| c.name.eq_ignore_ascii_case(&name.name))
            {
                let ptr = std::ptr::from_ref(cte);
                if visited_ctes.contains(&ptr) {
                    return None;
                }
                visited_ctes.push(ptr);
                let res = leftmost_in_select(&cte.select, &ctes[..visible], visited_ctes);
                visited_ctes.pop();
                return res;
            }
            Some(name.clone())
        }
        TableOrSubquery::Subquery { select, .. } => leftmost_in_select(select, ctes, visited_ctes),
        TableOrSubquery::Pivot { source, .. } | TableOrSubquery::Unpivot { source, .. } => {
            leftmost_in_source(source, ctes, visited_ctes)
        }
        TableOrSubquery::Join(tree) => leftmost_in_join(tree, ctes, visited_ctes),
        TableOrSubquery::TableFunction { .. } => None,
    }
}

/**
 * Qualify definite FROM references with the database `home` supplies. Already
 * qualified names, table functions, CTEs in scope, and names `home` places nowhere
 * stay unchanged. Ambiguous IN identifiers retain their spelling: binding checks
 * columns and CTEs first, then uses the view's stored lexical database for a table.
 *
 * # Errors
 *
 * The errors of `home`.
 */
fn qualify_select(
    select: &mut Select,
    home: &TableContext<'_>,
    ctes: &mut Vec<String>,
) -> Result<()> {
    let scope = ctes.len();
    if let Some(with) = &mut select.with {
        // A recursive query sees its own name; a plain one, the names before it.
        if with.recursive {
            ctes.extend(with.ctes.iter().map(|c| c.name.clone()));
        }
        for cte in &mut with.ctes {
            qualify_select(&mut cte.select, home, ctes)?;
            if !with.recursive {
                ctes.push(cte.name.clone());
            }
        }
    }
    qualify_body(&mut select.body, home, ctes)?;
    ctes.truncate(scope);
    Ok(())
}

/** Qualify the tables of a query body (see [`qualify_select`]). */
fn qualify_body(
    body: &mut SelectBody,
    home: &TableContext<'_>,
    ctes: &mut Vec<String>,
) -> Result<()> {
    match body {
        SelectBody::Select(core) => qualify_core(core, home, ctes)?,
        SelectBody::Paren(select) => qualify_select(select, home, ctes)?,
        SelectBody::Compound { left, right, .. } => {
            qualify_body(left, home, ctes)?;
            qualify_body(right, home, ctes)?;
        }
    }
    Ok(())
}

/** Qualify the tables of one core: its `FROM` and the subqueries of its expressions. */
fn qualify_core(
    core: &mut SelectCore,
    home: &TableContext<'_>,
    ctes: &mut Vec<String>,
) -> Result<()> {
    match core {
        SelectCore::Query {
            distinct,
            columns,
            from,
            array_joins,
            where_clause,
            group_by,
            having,
            windows,
            qualify,
            order_by,
            limit_by,
            limit,
            ..
        } => {
            if let coordinator_sql::Distinct::On(exprs) = distinct {
                for expr in exprs {
                    qualify_expr(expr, home, ctes)?;
                }
            }
            for aj in array_joins {
                for item in &mut aj.items {
                    qualify_expr(&mut item.expr, home, ctes)?;
                }
            }
            for column in columns {
                match column {
                    ResultColumn::Expr { expr, .. } => qualify_expr(expr, home, ctes)?,
                    ResultColumn::Star(mods) | ResultColumn::TableStar(_, mods) => {
                        for (expr, _) in &mut mods.replace {
                            qualify_expr(expr, home, ctes)?;
                        }
                    }
                }
            }
            if let Some(from) = from {
                qualify_join(from, home, ctes)?;
            }
            for e in where_clause
                .iter_mut()
                .chain(having.iter_mut())
                .chain(qualify.iter_mut())
            {
                qualify_expr(e, home, ctes)?;
            }
            for elem in group_by {
                qualify_grouping_element(elem, home, ctes)?;
            }
            for (_, spec) in windows {
                qualify_window(spec, home, ctes)?;
            }
            for term in order_by {
                qualify_expr(&mut term.expr, home, ctes)?;
            }
            if let Some(lb) = limit_by {
                qualify_expr(&mut lb.limit, home, ctes)?;
                if let Some(off) = &mut lb.offset {
                    qualify_expr(off, home, ctes)?;
                }
                for expr in &mut lb.by {
                    qualify_expr(expr, home, ctes)?;
                }
            }
            if let Some(limit) = limit {
                for e in limit.limit.iter_mut().chain(limit.offset.iter_mut()) {
                    qualify_expr(e, home, ctes)?;
                }
            }
        }
        SelectCore::Values {
            rows,
            order_by,
            limit,
        } => {
            for e in rows.iter_mut().flatten() {
                qualify_expr(e, home, ctes)?;
            }
            for term in order_by {
                qualify_expr(&mut term.expr, home, ctes)?;
            }
            if let Some(limit) = limit {
                for e in limit.limit.iter_mut().chain(limit.offset.iter_mut()) {
                    qualify_expr(e, home, ctes)?;
                }
            }
        }
    }
    Ok(())
}

/** Qualify the tables of one grouping element. */
fn qualify_grouping_element(
    elem: &mut coordinator_sql::GroupingElement,
    home: &TableContext<'_>,
    ctes: &mut Vec<String>,
) -> Result<()> {
    match elem {
        coordinator_sql::GroupingElement::Expr(e) => qualify_expr(e, home, ctes),
        coordinator_sql::GroupingElement::Set(exprs) => {
            for e in exprs {
                qualify_expr(e, home, ctes)?;
            }
            Ok(())
        }
        coordinator_sql::GroupingElement::Rollup(items)
        | coordinator_sql::GroupingElement::Cube(items) => {
            for group in items {
                for e in group {
                    qualify_expr(e, home, ctes)?;
                }
            }
            Ok(())
        }
        coordinator_sql::GroupingElement::GroupingSets(elems) => {
            for inner in elems {
                qualify_grouping_element(inner, home, ctes)?;
            }
            Ok(())
        }
    }
}

/** Qualify the tables of a join tree. */
fn qualify_join(
    tree: &mut JoinTree,
    home: &TableContext<'_>,
    ctes: &mut Vec<String>,
) -> Result<()> {
    match tree {
        JoinTree::Table(source) => qualify_source(source, home, ctes)?,
        JoinTree::Join {
            left,
            right,
            constraint,
            ..
        } => {
            qualify_join(left, home, ctes)?;
            qualify_source(right, home, ctes)?;
            if let Some(JoinConstraint::On(e)) = constraint {
                qualify_expr(e, home, ctes)?;
            }
        }
    }
    Ok(())
}

/** Qualify one source of a `FROM`. */
fn qualify_source(
    source: &mut TableOrSubquery,
    home: &TableContext<'_>,
    ctes: &mut Vec<String>,
) -> Result<()> {
    match source {
        TableOrSubquery::Table { name, .. } => qualify_name(name, home, ctes)?,
        TableOrSubquery::Subquery { select, .. } => qualify_select(select, home, ctes)?,
        TableOrSubquery::TableFunction { args, .. } => {
            for arg in args {
                qualify_table_function_arg(arg, home, ctes)?;
            }
        }
        TableOrSubquery::Pivot { source, spec, .. } => {
            qualify_source(source, home, ctes)?;
            for agg in &mut spec.aggregates {
                qualify_expr(&mut agg.expr, home, ctes)?;
            }
            for val in &mut spec.values {
                for expr in &mut val.values {
                    qualify_expr(expr, home, ctes)?;
                }
            }
        }
        TableOrSubquery::Unpivot { source, .. } => {
            qualify_source(source, home, ctes)?;
        }
        TableOrSubquery::Join(tree) => qualify_join(tree, home, ctes)?,
    }
    Ok(())
}

/** Qualify table references nested inside a table-function argument. */
fn qualify_table_function_arg(
    arg: &mut coordinator_sql::TableFunctionArg,
    home: &TableContext<'_>,
    ctes: &mut Vec<String>,
) -> Result<()> {
    match arg {
        coordinator_sql::TableFunctionArg::Expr(expr) => qualify_expr(expr, home, ctes)?,
        coordinator_sql::TableFunctionArg::Select(select)
        | coordinator_sql::TableFunctionArg::Explain { select, .. } => {
            qualify_select(select, home, ctes)?;
        }
        coordinator_sql::TableFunctionArg::Settings(_) => {}
        coordinator_sql::TableFunctionArg::TableFunction { args, .. } => {
            for nested in args {
                qualify_table_function_arg(nested, home, ctes)?;
            }
        }
        coordinator_sql::TableFunctionArg::Else { query, fallback } => {
            qualify_table_function_arg(query, home, ctes)?;
            qualify_table_function_arg(fallback, home, ctes)?;
        }
    }
    Ok(())
}

/** Qualify a table name unless it is qualified or names a common table expression. */
fn qualify_name(name: &mut QualifiedName, home: &TableContext<'_>, ctes: &[String]) -> Result<()> {
    if name.schema.is_none() && ctes.iter().any(|c| c.eq_ignore_ascii_case(&name.name)) {
        return Ok(());
    }
    if name.schema.is_none() {
        name.schema = (home.home)(&name.name)?;
    }
    if let Some(references) = home.references {
        references.borrow_mut().push(name.clone());
    }
    Ok(())
}

/** Qualify the tables of the subqueries in a window definition. */
fn qualify_window(
    spec: &mut WindowSpec,
    home: &TableContext<'_>,
    ctes: &mut Vec<String>,
) -> Result<()> {
    for e in &mut spec.partition_by {
        qualify_expr(e, home, ctes)?;
    }
    for term in &mut spec.order_by {
        qualify_expr(&mut term.expr, home, ctes)?;
    }
    if let Some(frame) = &mut spec.frame {
        for bound in std::iter::once(&mut frame.start).chain(frame.end.iter_mut()) {
            if let FrameBound::Preceding(e) | FrameBound::Following(e) = bound {
                qualify_expr(e, home, ctes)?;
            }
        }
    }
    Ok(())
}

/** Qualify the tables of the subqueries in an expression. */
fn qualify_expr(e: &mut Expr, home: &TableContext<'_>, ctes: &mut Vec<String>) -> Result<()> {
    match e {
        Expr::Literal(_) | Expr::Param(_) | Expr::Default | Expr::Column { .. } => {}
        Expr::Unary { expr, .. }
        | Expr::Lambda { body: expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::IsNull(expr)
        | Expr::NotNull(expr)
        | Expr::Element { expr, .. }
        | Expr::Interval { expr, .. } => qualify_expr(expr, home, ctes)?,
        Expr::Binary { left, right, .. } => {
            qualify_expr(left, home, ctes)?;
            qualify_expr(right, home, ctes)?;
        }
        Expr::Function {
            args,
            order_by,
            filter,
            over,
            ..
        } => {
            if let FunctionArgs::List(args) = args {
                for a in args {
                    qualify_expr(a, home, ctes)?;
                }
            }
            for term in order_by {
                qualify_expr(&mut term.expr, home, ctes)?;
            }
            if let Some(f) = filter {
                qualify_expr(f, home, ctes)?;
            }
            if let Some(OverClause::Spec(spec)) = over {
                qualify_window(spec, home, ctes)?;
            }
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            qualify_expr(lhs, home, ctes)?;
            qualify_expr(rhs, home, ctes)?;
            if let Some(escape) = escape {
                qualify_expr(escape, home, ctes)?;
            }
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            qualify_expr(expr, home, ctes)?;
            qualify_expr(low, home, ctes)?;
            qualify_expr(high, home, ctes)?;
        }
        Expr::In { expr, rhs, .. } => {
            qualify_expr(expr, home, ctes)?;
            match rhs {
                InRhs::List(items) => {
                    for item in items {
                        qualify_expr(item, home, ctes)?;
                    }
                }
                InRhs::Select(select) => qualify_select(select, home, ctes)?,
                // A lone identifier may be a column or a table. Only the binder can
                // choose; stored views retain their creation database for the fallback.
                InRhs::Table { args, .. } if args.is_empty() => {}
                InRhs::Table { args, .. } => {
                    for a in args {
                        qualify_expr(a, home, ctes)?;
                    }
                }
            }
        }
        Expr::Exists { select, .. } | Expr::Subquery(select) => qualify_select(select, home, ctes)?,
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            if let Some(operand) = operand {
                qualify_expr(operand, home, ctes)?;
            }
            for (when, then) in whens {
                qualify_expr(when, home, ctes)?;
                qualify_expr(then, home, ctes)?;
            }
            if let Some(else_expr) = else_expr {
                qualify_expr(else_expr, home, ctes)?;
            }
        }
        Expr::Parenthesized(items) | Expr::Array(items) => {
            for item in items {
                qualify_expr(item, home, ctes)?;
            }
        }
        Expr::Subscript { expr, index } => {
            qualify_expr(expr, home, ctes)?;
            qualify_expr(index, home, ctes)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_select_stmt(sql: &str) -> Select {
        let ast = parse(sql).unwrap();
        let Statement::Select(select) = &ast.statements[0] else {
            unreachable!();
        };
        select.as_ref().clone()
    }

    #[test]
    fn select_leftmost_source_resolves_non_recursive_cte_shadowing_table() {
        let select = parse_select_stmt(
            "WITH events AS (SELECT * FROM events WHERE ok = 1) SELECT * FROM events",
        );
        let src = select_leftmost_source(&select).expect("must resolve physical table");
        assert_eq!(src.schema, None);
        assert_eq!(src.name, "events");
    }

    #[test]
    fn select_leftmost_source_resolves_nested_shadowed_cte_and_prevents_recursive_cycle() {
        let shadowed = parse_select_stmt(
            "WITH a AS (SELECT * FROM src), b AS (WITH a AS (SELECT * FROM a) SELECT * FROM a) SELECT * FROM b",
        );
        let src = select_leftmost_source(&shadowed).expect("must resolve outer CTE to src");
        assert_eq!(src.name, "src");

        let forward_ref = parse_select_stmt(
            "WITH a AS (SELECT * FROM b), b AS (SELECT * FROM src) SELECT * FROM a",
        );
        let tbl = select_leftmost_source(&forward_ref)
            .expect("non-recursive CTE cannot see later sibling CTE");
        assert_eq!(tbl.name, "b");

        let recursive = parse_select_stmt(
            "WITH RECURSIVE r AS (SELECT * FROM base UNION ALL SELECT * FROM r) SELECT * FROM r",
        );
        assert_eq!(select_leftmost_source(&recursive).unwrap().name, "base");

        let pure_cycle = parse_select_stmt("WITH RECURSIVE r AS (SELECT * FROM r) SELECT * FROM r");
        assert_eq!(select_leftmost_source(&pure_cycle), None);
    }
}
