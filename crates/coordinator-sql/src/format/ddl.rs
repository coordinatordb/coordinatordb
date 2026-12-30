/*!
 * `CREATE TABLE` and `CREATE VIEW` in the engine's text: the column block (each column
 * on its own line in the multi-line layout), the storage clause, and the query of a
 * view or of `CREATE TABLE ... AS SELECT`.
 *
 * A column is written `` `name` Type `` followed by its default or generation
 * expression. Sorting and primary keys use canonical tuple notation; the AST keeps
 * explicit parentheses where a storage key requires them.
 */

use super::{Layout, Writer, back_quote, quote_identifier, quote_string, type_text};
use crate::ast_ddl::{
    AlterCommand, AlterSequence, CodecSpec, ColumnConstraint, ColumnConstraintKind, ColumnDef,
    ColumnPosition, CreateFunction, CreateFunctionBody, CreateMaterializedView, CreateSequence,
    CreateTable, CreateTableBody, CreateTrigger, CreateView, DefaultValue, ForeignKey,
    FunctionParam, IdentityKind, IndexedColumn, IndexedColumnTarget, PartitionMoveTarget,
    PartitionTarget, ReferentialAction, RefreshInterval, RefreshMaterializedView, RefreshMode,
    RefreshSchedule, RefreshTrigger, SequenceOptions, StorageClause, StorageKey, TableConstraint,
    TableConstraintKind, TriggerAction, TriggerEvent, TriggerLevel, TriggerTiming, TtlAction,
    TtlRule,
};
use crate::ast_expr::Expr;
use crate::ast_select::SortOrder;

/**
 * A column given by its name and type, written as the column list of a view's
 * `SHOW CREATE` (`` `id` UInt64 ``), where the types come from the view's query.
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::TypedColumn;
 *
 * let column = TypedColumn { name: "id".into(), type_name: "UInt64".into() };
 * assert_eq!(column.name, "id");
 * ```
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedColumn {
    /** The column name. */
    pub name: String,
    /** The type, in any spelling the type parser reads (written as the engine spaces it). */
    pub type_name: String,
}

/**
 * The text of `create`.
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::{format_create_table, parse, Layout, Statement};
 *
 * let ast = parse("create table t (a Int32, b String) engine = MergeTree order by (a, b)").unwrap();
 * let Statement::CreateTable(create) = &ast.statements[0] else { unreachable!() };
 * assert_eq!(
 *     format_create_table(create, Layout::MultiLine),
 *     "CREATE TABLE t\n(\n    `a` Int32,\n    `b` String\n)\nENGINE = MergeTree\nORDER BY (a, b)",
 * );
 * ```
 */
/**
 * Format a `CREATE [OR REPLACE] [TEMPORARY] FUNCTION` statement in canonical SQL syntax.
 *
 * Covers scalar lambda UDFs, SQL table functions (`RETURNS TABLE (...) AS $$ ... $$`),
 * and SQL user-defined aggregate functions (`RETURNS R AGGREGATE (...)`) so persisted
 * definitions, `SHOW CREATE FUNCTION`, and system catalog metadata share one unambiguous
 * lossless representation.
 */
pub fn format_create_function(create: &CreateFunction, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.push("CREATE ");
    if create.or_replace {
        w.push("OR REPLACE ");
    }
    if create.temp {
        w.push("TEMPORARY ");
    }
    w.push("FUNCTION ");
    if create.if_not_exists {
        w.push("IF NOT EXISTS ");
    }
    w.push(&quote_identifier(&create.name));
    match &create.body {
        CreateFunctionBody::Scalar { parameters, body } => {
            w.push(" AS (");
            for (i, param) in parameters.iter().enumerate() {
                if i > 0 {
                    w.push(", ");
                }
                w.push(&quote_identifier(param));
            }
            w.push(") -> ");
            w.expr(body, false);
        }
        CreateFunctionBody::Table {
            parameters,
            returns,
            body,
        } => {
            write_function_params(&mut w, parameters);
            w.push(" RETURNS TABLE ");
            write_function_params(&mut w, returns);
            let select_sql = super::format_select(body, Layout::OneLine);
            let delim = dollar_quote_delimiter(&select_sql);
            w.push(" AS ");
            w.push(&delim);
            w.push(&select_sql);
            w.push(&delim);
        }
        CreateFunctionBody::Aggregate {
            parameters,
            return_type,
            init,
            step,
            merge,
            finalize,
        } => {
            write_function_params(&mut w, parameters);
            w.push(" RETURNS ");
            w.push(&type_text(return_type));
            w.push(" AGGREGATE (INIT = ");
            w.expr(init, false);
            w.push(", STEP = ");
            w.expr(step, false);
            w.push(", MERGE = ");
            w.expr(merge, false);
            if let Some(fin) = finalize {
                w.push(", FINALIZE = ");
                w.expr(fin, false);
            }
            w.push(")");
        }
    }
    w.finish()
}

fn write_function_params(w: &mut Writer, params: &[FunctionParam]) {
    w.push("(");
    for (i, param) in params.iter().enumerate() {
        if i > 0 {
            w.push(", ");
        }
        w.push(&quote_identifier(&param.name));
        w.push(" ");
        w.push(&type_text(&param.data_type));
    }
    w.push(")");
}

/**
 * Choose a dollar-quote delimiter (`$$`, `$fn$`, `$fn1$`, ...) that cannot match inside
 * `body` or across the `body + delim` closing boundary (for example, when `body` ends with
 * an identifier like `col$` or `col$fn` immediately before the closing delimiter).
 */
fn dollar_quote_delimiter(body: &str) -> String {
    if is_safe_dollar_delim(body, "$$") {
        return "$$".to_string();
    }
    let mut n = 0usize;
    loop {
        let tag = if n == 0 {
            "$fn$".to_string()
        } else {
            format!("$fn{n}$")
        };
        if is_safe_dollar_delim(body, &tag) {
            return tag;
        }
        n += 1;
    }
}

/**
 * Return `true` when `delim` neither occurs inside `body` nor forms a premature closing
 * match across the boundary between the end of `body` and the start of `delim`.
 */
fn is_safe_dollar_delim(body: &str, delim: &str) -> bool {
    if body.contains(delim) {
        return false;
    }
    for overlap in 1..delim.len() {
        if body.ends_with(&delim[..overlap]) && delim.starts_with(&delim[overlap..]) {
            return false;
        }
    }
    true
}

/** Format a `CREATE [TEMPORARY] SEQUENCE` statement in canonical SQL syntax. */
pub fn format_create_sequence(create: &CreateSequence, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.push(if create.temp {
        "CREATE TEMPORARY SEQUENCE "
    } else {
        "CREATE SEQUENCE "
    });
    if create.if_not_exists {
        w.push("IF NOT EXISTS ");
    }
    w.qualified(create.name.schema.as_deref(), &create.name.name);
    if let Some(uuid) = create.uuid {
        w.push(" UUID '");
        w.push(&coordinator_types::uuid_text(uuid));
        w.push("'");
    }
    w.sequence_options(&create.options);
    if let (Some(table_uuid), Some(col_name)) = (
        create.owned_by_table_uuid,
        create.owned_by_column.as_deref(),
    ) {
        w.push(" OWNED BY TABLE UUID '");
        w.push(&coordinator_types::uuid_text(table_uuid));
        w.push("' COLUMN ");
        w.push(&super::quote_string(col_name.as_bytes()));
    }
    w.finish()
}

/** Format an `ALTER SEQUENCE` statement in canonical SQL syntax. */
pub fn format_alter_sequence(alter: &AlterSequence, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.push("ALTER SEQUENCE ");
    if alter.if_exists {
        w.push("IF EXISTS ");
    }
    w.qualified(alter.name.schema.as_deref(), &alter.name.name);
    w.sequence_options(&alter.options);
    w.finish()
}

/** Format one persistent dictionary definition. */
pub fn format_create_dictionary(create: &crate::CreateDictionary, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.push("CREATE DICTIONARY ");
    if create.if_not_exists {
        w.push("IF NOT EXISTS ");
    }
    w.qualified(create.name.schema.as_deref(), &create.name.name);
    if let Some(uuid) = create.uuid {
        w.push(" UUID '");
        w.push(&coordinator_types::uuid_text(uuid));
        w.push("'");
    }
    w.clause_break();
    w.push("SOURCE ");
    w.qualified(create.source.schema.as_deref(), &create.source.name);
    if let Some(uuid) = create.source_uuid {
        w.push(" UUID '");
        w.push(&coordinator_types::uuid_text(uuid));
        w.push("'");
    }
    w.clause_break();
    w.push("KEY (");
    w.names(&create.key);
    w.push(")");
    w.finish()
}

pub fn format_create_table(create: &CreateTable, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.create_table(create);
    w.finish()
}

/**
 * The text of `view`; `columns`, when given, replaces the view's column-name list with
 * a typed column block, as the engine's `SHOW CREATE` of a view writes it.
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::{format_create_view, parse, Layout, Statement, TypedColumn};
 *
 * let ast = parse("create view main.v as select id from main.t").unwrap();
 * let Statement::CreateView(view) = &ast.statements[0] else { unreachable!() };
 * let columns = [TypedColumn { name: "id".into(), type_name: "UInt64".into() }];
 * assert_eq!(
 *     format_create_view(view, Some(&columns), Layout::MultiLine),
 *     "CREATE VIEW main.v\n(\n    `id` UInt64\n)\nAS SELECT id\nFROM main.t",
 * );
 * assert_eq!(
 *     format_create_view(view, Some(&columns), Layout::OneLine),
 *     "CREATE VIEW main.v (`id` UInt64) AS SELECT id FROM main.t",
 * );
 * ```
 */
pub fn format_create_view(
    view: &CreateView,
    columns: Option<&[TypedColumn]>,
    layout: Layout,
) -> String {
    let mut w = Writer::new(layout);
    w.create_view(view, columns);
    w.finish()
}

/** Format `CREATE [OR REPLACE] MATERIALIZED VIEW ...` in canonical SQL. */
pub fn format_create_materialized_view(
    view: &CreateMaterializedView,
    columns: Option<&[TypedColumn]>,
    layout: Layout,
) -> String {
    let mut w = Writer::new(layout);
    w.create_materialized_view(view, columns);
    w.finish()
}

/** Format `REFRESH MATERIALIZED VIEW [CONCURRENTLY] name [WITH [NO] DATA]`. */
pub fn format_refresh_materialized_view(refresh: &RefreshMaterializedView) -> String {
    let mut w = Writer::new(Layout::OneLine);
    w.refresh_materialized_view(refresh);
    w.finish()
}

/**
 * The storage clause on one line without the `ENGINE = ` before the engine, as the
 * `engine_clause` column of `system.table_catalog` shows it: `MergeTree PRIMARY KEY a ORDER BY
 * (a, b) SETTINGS index_step = 8192`.
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::{format_storage_clause, parse, Statement};
 *
 * let ast = parse("create table t (a Int32) engine = MergeTree() order by a settings x = 1").unwrap();
 * let Statement::CreateTable(create) = &ast.statements[0] else { unreachable!() };
 * assert_eq!(
 *     format_storage_clause(create.storage.as_ref().unwrap()),
 *     "MergeTree ORDER BY a SETTINGS x = 1",
 * );
 * ```
 */
pub fn format_storage_clause(storage: &StorageClause) -> String {
    let mut w = Writer::new(Layout::OneLine);
    w.storage(storage, false);
    w.finish()
}

impl Writer {
    /** Write `CREATE [TEMPORARY] TABLE ...`. */
    pub(super) fn create_table(&mut self, create: &CreateTable) {
        self.push(if create.temp {
            "CREATE TEMPORARY TABLE "
        } else {
            "CREATE TABLE "
        });
        if create.if_not_exists {
            self.push("IF NOT EXISTS ");
        }
        self.qualified(create.name.schema.as_deref(), &create.name.name);
        if let Some(uuid) = create.uuid {
            self.push(" UUID '");
            self.push(&coordinator_types::uuid_text(uuid));
            self.push("'");
        }
        if let CreateTableBody::Columns {
            columns,
            constraints,
        } = &create.body
        {
            self.column_block(columns.len() + constraints.len(), |w, i| {
                match columns.get(i) {
                    Some(column) => w.column_def(column),
                    None => w.table_constraint(&constraints[i - columns.len()]),
                }
            });
        }
        if let Some(storage) = &create.storage {
            self.clause_break();
            self.storage(storage, true);
        }
        if let CreateTableBody::AsSelect(select) = &create.body {
            self.clause_break();
            self.push("AS ");
            self.select(select);
        }
    }

    /**
     * Write `CREATE [TEMPORARY] VIEW ...`: the typed `columns` when given, then the
     * view's column-name list when it has one (the engine writes both), then `AS` and
     * the query.
     */
    pub(super) fn create_view(&mut self, view: &CreateView, columns: Option<&[TypedColumn]>) {
        self.push("CREATE ");
        if view.or_replace {
            self.push("OR REPLACE ");
        }
        if view.temp {
            self.push("TEMPORARY ");
        }
        self.push("VIEW ");
        if view.if_not_exists {
            self.push("IF NOT EXISTS ");
        }
        self.qualified(view.name.schema.as_deref(), &view.name.name);
        if let Some(uuid) = view.uuid {
            self.push(" UUID '");
            self.push(&coordinator_types::uuid_text(uuid));
            self.push("'");
        }
        if let Some(typed) = columns {
            self.column_block(typed.len(), |w, i| {
                w.push(&back_quote(&typed[i].name));
                w.push(" ");
                w.push(&type_text(&typed[i].type_name));
            });
        }
        // The engine's multi-line text of a name list closes it on the next line.
        if let Some(names) = &view.columns {
            self.clause_break();
            self.push("(");
            self.names(names);
            if self.multiline() {
                self.newline();
            }
            self.push(")");
        }
        self.clause_break();
        self.push("AS ");
        self.select(&view.select);
    }

    /** Write `CREATE [OR REPLACE] MATERIALIZED VIEW ...`. */
    pub(super) fn create_materialized_view(
        &mut self,
        mv: &CreateMaterializedView,
        columns: Option<&[TypedColumn]>,
    ) {
        self.push("CREATE ");
        if mv.or_replace {
            self.push("OR REPLACE ");
        }
        self.push("MATERIALIZED VIEW ");
        if mv.if_not_exists {
            self.push("IF NOT EXISTS ");
        }
        self.qualified(mv.name.schema.as_deref(), &mv.name.name);
        if let Some(uuid) = mv.uuid {
            self.push(" UUID '");
            self.push(&coordinator_types::uuid_text(uuid));
            self.push("'");
        }
        if let Some(inner_uuid) = mv.inner_uuid {
            self.push(" INNER UUID '");
            self.push(&coordinator_types::uuid_text(inner_uuid));
            self.push("'");
        }
        if let Some(typed) = columns {
            self.column_block(typed.len(), |w, i| {
                w.push(&back_quote(&typed[i].name));
                w.push(" ");
                w.push(&type_text(&typed[i].type_name));
            });
        } else if let Some(cols) = &mv.columns {
            self.column_block(cols.len(), |w, i| {
                w.column_def(&cols[i]);
            });
        } else if let Some(names) = &mv.column_names {
            self.clause_break();
            self.push("(");
            self.names(names);
            if self.multiline() {
                self.newline();
            }
            self.push(")");
        }
        if let Some(to) = &mv.to {
            self.clause_break();
            self.push("TO ");
            self.qualified(to.schema.as_deref(), &to.name);
        }
        if let Some(storage) = &mv.storage {
            self.clause_break();
            self.storage(storage, true);
        }
        if let Some(refresh) = &mv.refresh {
            self.clause_break();
            self.refresh_schedule(refresh);
        }
        if mv.populate {
            self.clause_break();
            self.push("POPULATE");
        }
        if let Some(with_data) = mv.with_data {
            self.clause_break();
            self.push(if with_data {
                "WITH DATA"
            } else {
                "WITH NO DATA"
            });
        }
        self.clause_break();
        self.push("AS ");
        self.select(&mv.select);
    }

    fn refresh_schedule(&mut self, schedule: &RefreshSchedule) {
        self.push("REFRESH ");
        self.push(match schedule.trigger {
            RefreshTrigger::Every => "EVERY ",
            RefreshTrigger::After => "AFTER ",
        });
        self.refresh_interval(&schedule.interval);
        if let Some(offset) = &schedule.offset {
            self.push(" OFFSET ");
            self.refresh_interval(offset);
        }
        if schedule.mode == RefreshMode::Append {
            self.push(" APPEND");
        }
    }

    fn refresh_interval(&mut self, interval: &RefreshInterval) {
        self.push(&interval.value.to_string());
        self.push(" ");
        self.push(&interval.unit.name().to_ascii_uppercase());
    }

    /** Write `REFRESH MATERIALIZED VIEW [CONCURRENTLY] name [WITH [NO] DATA]`. */
    pub(super) fn refresh_materialized_view(&mut self, refresh: &RefreshMaterializedView) {
        self.push("REFRESH MATERIALIZED VIEW ");
        if refresh.concurrently {
            self.push("CONCURRENTLY ");
        }
        self.qualified(refresh.name.schema.as_deref(), &refresh.name.name);
        if !refresh.with_data {
            self.push(" WITH NO DATA");
        }
    }

    /**
     * Write a parenthesized block of `count` items written by `each`: ` (a, b)` on one
     * line; in the multi-line layout `(` on a new line, each item on a line of its own
     * one level deeper, and `)` on a line of its own.
     */
    fn column_block(&mut self, count: usize, mut each: impl FnMut(&mut Writer, usize)) {
        if self.multiline() {
            self.newline();
            self.push("(");
            self.indent += 1;
            for i in 0..count {
                if i > 0 {
                    self.push(",");
                }
                self.newline();
                each(self, i);
            }
            self.indent -= 1;
            self.newline();
            self.push(")");
        } else {
            self.push(" (");
            for i in 0..count {
                if i > 0 {
                    self.push(", ");
                }
                each(self, i);
            }
            self.push(")");
        }
    }

    /**
     * Write one command of `ALTER TABLE`, as `system.table_changes` and a mutation's file show it:
     * `DELETE WHERE a = 1`, ``MODIFY COLUMN `b` UInt8``.
     */
    pub(crate) fn alter_command(&mut self, command: &AlterCommand) {
        let name_of = |name: &str| quote_identifier(name);
        match command {
            AlterCommand::AddProjection {
                projection,
                if_not_exists,
            } => {
                self.push(if *if_not_exists {
                    "ADD PROJECTION IF NOT EXISTS "
                } else {
                    "ADD PROJECTION "
                });
                self.projection_declaration(projection);
            }
            AlterCommand::AddIndex {
                index,
                if_not_exists,
            } => {
                self.push(if *if_not_exists {
                    "ADD INDEX IF NOT EXISTS "
                } else {
                    "ADD INDEX "
                });
                self.index_declaration(index);
            }
            AlterCommand::DropProjection { name, if_exists }
            | AlterCommand::RealizeProjection { name, if_exists }
            | AlterCommand::DropIndex { name, if_exists }
            | AlterCommand::ClearIndex { name, if_exists }
            | AlterCommand::RealizeIndex { name, if_exists } => {
                self.push(match command {
                    AlterCommand::DropProjection { .. } => "DROP PROJECTION ",
                    AlterCommand::RealizeProjection { .. } => "REALIZE PROJECTION ",
                    AlterCommand::DropIndex { .. } => "DROP INDEX ",
                    AlterCommand::ClearIndex { .. } => "CLEAR INDEX ",
                    _ => "REALIZE INDEX ",
                });
                if *if_exists {
                    self.push("IF EXISTS ");
                }
                if matches!(
                    command,
                    AlterCommand::DropProjection { .. } | AlterCommand::RealizeProjection { .. }
                ) {
                    self.push(&back_quote(name));
                } else {
                    self.push(&name_of(name));
                }
            }
            AlterCommand::RenameColumn {
                from,
                to,
                if_exists,
                ..
            } => {
                self.push(if *if_exists {
                    "RENAME COLUMN IF EXISTS "
                } else {
                    "RENAME COLUMN "
                });
                self.push(&name_of(from));
                self.push(" TO ");
                self.push(&name_of(to));
            }
            AlterCommand::AddColumn {
                def,
                if_not_exists,
                position,
                ..
            } => {
                self.push(if *if_not_exists {
                    "ADD COLUMN IF NOT EXISTS "
                } else {
                    "ADD COLUMN "
                });
                self.column_def(def);
                self.column_position(position.as_ref());
            }
            AlterCommand::DropColumn {
                name, if_exists, ..
            } => {
                self.push(if *if_exists {
                    "DROP COLUMN IF EXISTS "
                } else {
                    "DROP COLUMN "
                });
                self.push(&name_of(name));
            }
            AlterCommand::ModifyColumn {
                def,
                if_exists,
                position,
            } => {
                self.push(if *if_exists {
                    "MODIFY COLUMN IF EXISTS "
                } else {
                    "MODIFY COLUMN "
                });
                self.column_def(def);
                self.column_position(position.as_ref());
            }
            AlterCommand::Delete { selection } => {
                self.push("DELETE WHERE ");
                self.expr(selection, false);
            }
            AlterCommand::Update {
                assignments,
                selection,
                lightweight,
            } => {
                if *lightweight {
                    self.push("LIGHTWEIGHT ");
                }
                self.push("UPDATE ");
                for (i, (name, value)) in assignments.iter().enumerate() {
                    if i > 0 {
                        self.push(", ");
                    }
                    self.push(&name_of(name));
                    self.push(" = ");
                    self.expr(value, false);
                }
                self.push(" WHERE ");
                self.expr(selection, false);
            }
            AlterCommand::ModifySetting(settings) => {
                self.push("MODIFY SETTING ");
                for (i, setting) in settings.iter().enumerate() {
                    if i > 0 {
                        self.push(", ");
                    }
                    self.push(&name_of(&setting.name));
                    self.push(" = ");
                    self.push(&setting.value.sql());
                }
            }
            AlterCommand::ModifyTtl(rules) => {
                self.push("MODIFY TTL ");
                self.ttl_rules(rules);
            }
            AlterCommand::RemoveTtl => self.push("REMOVE TTL"),
            AlterCommand::RealizeTtl => self.push("REALIZE TTL"),
            AlterCommand::RemoveColumnTtl { name, if_exists } => {
                self.push(if *if_exists {
                    "MODIFY COLUMN IF EXISTS "
                } else {
                    "MODIFY COLUMN "
                });
                self.push(&name_of(name));
                self.push(" REMOVE TTL");
            }
            AlterCommand::EnableTrigger { name } => {
                self.push("ENABLE TRIGGER ");
                match name {
                    Some(n) => self.push(&name_of(n)),
                    None => self.push("ALL"),
                }
            }
            AlterCommand::DisableTrigger { name } => {
                self.push("DISABLE TRIGGER ");
                match name {
                    Some(n) => self.push(&name_of(n)),
                    None => self.push("ALL"),
                }
            }
            AlterCommand::DropPartition { partition } => {
                self.push("DROP PARTITION ");
                self.partition_target(partition);
            }
            AlterCommand::DetachPartition { partition } => {
                self.push("DETACH PARTITION ");
                self.partition_target(partition);
            }
            AlterCommand::AttachPartition { partition } => {
                self.push("ATTACH PARTITION ");
                self.partition_target(partition);
            }
            AlterCommand::AttachPart { name } => {
                self.push("ATTACH PART ");
                self.push(&quote_string(name.as_bytes()));
            }
            AlterCommand::MovePartition {
                partition,
                destination,
            } => {
                self.push("MOVE PARTITION ");
                self.partition_target(partition);
                match destination {
                    PartitionMoveTarget::Disk(disk) => {
                        self.push(" TO DISK ");
                        self.push(&quote_string(disk.as_bytes()));
                    }
                    PartitionMoveTarget::Volume(volume) => {
                        self.push(" TO VOLUME ");
                        self.push(&quote_string(volume.as_bytes()));
                    }
                }
            }
        }
    }

    /** Write a partition target (`ID '<id>'` or `<expr>`) without the leading `PARTITION`. */
    pub(super) fn partition_target(&mut self, target: &PartitionTarget) {
        match target {
            PartitionTarget::Id(id) => {
                self.push("ID ");
                self.push(&quote_string(id.as_bytes()));
            }
            PartitionTarget::Expr(expr) => self.expr(expr, false),
        }
    }

    /** Write ordered table lifecycle rules without the leading `TTL`. */
    fn ttl_rules(&mut self, rules: &[TtlRule]) {
        for (index, rule) in rules.iter().enumerate() {
            if index > 0 {
                self.push(", ");
            }
            self.expr(&rule.expr, false);
            match &rule.action {
                TtlAction::Delete { predicate } => {
                    self.push(" DELETE");
                    if let Some(predicate) = predicate {
                        self.push(" WHERE ");
                        self.expr(predicate, false);
                    }
                }
                TtlAction::Rollup { group_by, set } => {
                    self.push(" GROUP BY ");
                    let keys: Vec<&Expr> = group_by.iter().collect();
                    self.args(&keys);
                    self.push(" SET ");
                    for (index, (name, value)) in set.iter().enumerate() {
                        if index > 0 {
                            self.push(", ");
                        }
                        self.push(&quote_identifier(name));
                        self.push(" = ");
                        self.expr(value, false);
                    }
                }
                TtlAction::MoveDisk(disk) => {
                    self.push(" TO DISK ");
                    self.literal(&crate::ast_expr::Literal::Text(disk.clone()));
                }
                TtlAction::MoveVolume(volume) => {
                    self.push(" TO VOLUME ");
                    self.literal(&crate::ast_expr::Literal::Text(volume.clone()));
                }
                TtlAction::Recompress(codec) => {
                    self.push(" RECOMPRESS CODEC(");
                    self.codec(codec);
                    self.push(")");
                }
            }
        }
    }

    /** Write one codec name and its literal arguments. */
    fn codec(&mut self, codec: &CodecSpec) {
        self.push(&codec.name);
        if !codec.args.is_empty() {
            self.push("(");
            for (index, arg) in codec.args.iter().enumerate() {
                if index > 0 {
                    self.push(", ");
                }
                self.literal(arg);
            }
            self.push(")");
        }
    }

    /** Write `FIRST` or `AFTER name` after a space, when there is one. */
    fn column_position(&mut self, position: Option<&ColumnPosition>) {
        match position {
            Some(ColumnPosition::First) => self.push(" FIRST"),
            Some(ColumnPosition::After(name)) => {
                self.push(" AFTER ");
                self.push(&quote_identifier(name));
            }
            None => {}
        }
    }

    fn projection_declaration(&mut self, projection: &crate::ProjectionDeclaration) {
        self.push(&back_quote(&projection.name));
        let keys = projection
            .keys
            .iter()
            .map(|name| back_quote(name))
            .collect::<Vec<_>>()
            .join(", ");
        self.push(" (SELECT ");
        if projection.aggregates.is_empty() {
            self.push("*");
        } else {
            self.push(&keys);
        }
        for (kind, column) in &projection.aggregates {
            self.push(", ");
            self.push(kind.name());
            self.push("(");
            if let Some(column) = column {
                self.push(&back_quote(column));
            }
            self.push(")");
        }
        self.push(if projection.aggregates.is_empty() {
            " ORDER BY "
        } else {
            " GROUP BY "
        });
        self.push(&keys);
        self.push(")");
        if let Some(id) = projection.id {
            self.push(" UUID '");
            self.push(&coordinator_types::uuid_text(id));
            self.push("'");
        }
    }

    fn index_declaration(&mut self, index: &crate::IndexDeclaration) {
        self.push(&quote_identifier(&index.name));
        self.push(" ");
        self.expr(&index.expr, false);
        self.push(" TYPE ");
        if index.kind.name.eq_ignore_ascii_case("set") {
            self.push("set");
        } else {
            self.push(&quote_identifier(&index.kind.name));
        }
        if !index.kind.args.is_empty() {
            self.push("(");
            let args = index.kind.args.iter().collect::<Vec<_>>();
            self.args(&args);
            self.push(")");
        }
        self.push(" GRANULARITY ");
        self.push(&index.granularity.to_string());
        if let Some(id) = index.id {
            self.push(" UUID '");
            self.push(&coordinator_types::uuid_text(id));
            self.push("'");
        }
    }

    /** Write one column definition: `` `name` Type constraints ``. */
    pub(crate) fn column_def(&mut self, column: &ColumnDef) {
        self.push(&back_quote(&column.name));
        if let Some(type_name) = &column.type_name {
            self.push(" ");
            self.push(&type_text(type_name));
        }
        for constraint in &column.constraints {
            self.column_constraint(constraint);
        }
    }

    /** Write one column constraint after a space. */
    fn column_constraint(&mut self, constraint: &ColumnConstraint) {
        if let Some(name) = &constraint.name {
            self.push(" CONSTRAINT ");
            self.push(&quote_identifier(name));
        }
        match &constraint.kind {
            ColumnConstraintKind::PrimaryKey => self.push(" PRIMARY KEY"),
            ColumnConstraintKind::NotNull => self.push(" NOT NULL"),
            ColumnConstraintKind::Null => self.push(" NULL"),
            ColumnConstraintKind::Unique => self.push(" UNIQUE"),
            ColumnConstraintKind::Default(DefaultValue::Literal(lit)) => {
                self.push(" DEFAULT ");
                self.literal(lit);
            }
            ColumnConstraintKind::Default(DefaultValue::Expr { expr, .. }) => {
                self.push(" DEFAULT ");
                self.expr(expr, false);
            }
            ColumnConstraintKind::Generated { expr, stored } => {
                self.push(if *stored { " REALIZED " } else { " ALIAS " });
                self.expr(expr, false);
            }
            ColumnConstraintKind::Ttl(expr) => {
                self.push(" TTL ");
                self.expr(expr, false);
            }
            ColumnConstraintKind::Codec(codecs) => {
                self.push(" CODEC(");
                for (index, codec) in codecs.iter().enumerate() {
                    if index != 0 {
                        self.push(", ");
                    }
                    self.codec(codec);
                }
                self.push(")");
            }
            ColumnConstraintKind::Collate(locale) => {
                self.push(" COLLATE ");
                self.push(&quote_string(locale.as_bytes()));
            }
            ColumnConstraintKind::Identity(spec) => {
                match spec.kind {
                    IdentityKind::AutoIncrement => self.push(" AUTO_INCREMENT"),
                    IdentityKind::Always => {
                        self.push(" GENERATED ALWAYS AS IDENTITY");
                        if !spec.options.is_empty() {
                            self.push(" (");
                            let mut inner = Writer::new(Layout::OneLine);
                            inner.sequence_options(&spec.options);
                            self.push(inner.finish().trim_start());
                            self.push(")");
                        }
                    }
                    IdentityKind::ByDefault => {
                        self.push(" GENERATED BY DEFAULT AS IDENTITY");
                        if !spec.options.is_empty() {
                            self.push(" (");
                            let mut inner = Writer::new(Layout::OneLine);
                            inner.sequence_options(&spec.options);
                            self.push(inner.finish().trim_start());
                            self.push(")");
                        }
                    }
                }
                if let Some(seq_name) = &spec.sequence_name {
                    self.push(" SEQUENCE ");
                    self.push(&super::quote_string(seq_name.as_bytes()));
                    if let Some(seq_uuid) = spec.sequence_uuid {
                        self.push(" UUID '");
                        self.push(&coordinator_types::uuid_text(seq_uuid));
                        self.push("'");
                    }
                }
            }
        }
    }

    /** Write canonical sequence options, each preceded by a single space. */
    pub(super) fn sequence_options(&mut self, opts: &SequenceOptions) {
        if let Some(ty) = &opts.data_type {
            self.push(" AS ");
            self.push(&type_text(ty));
        }
        if let Some(inc) = opts.increment {
            self.push(&format!(" INCREMENT BY {inc}"));
        }
        if let Some(min) = opts.min_value {
            match min {
                Some(v) => self.push(&format!(" MINVALUE {v}")),
                None => self.push(" NO MINVALUE"),
            }
        }
        if let Some(max) = opts.max_value {
            match max {
                Some(v) => self.push(&format!(" MAXVALUE {v}")),
                None => self.push(" NO MAXVALUE"),
            }
        }
        if let Some(start) = opts.start {
            self.push(&format!(" START WITH {start}"));
        }
        if let Some(restart) = opts.restart {
            match restart {
                Some(v) => self.push(&format!(" RESTART WITH {v}")),
                None => self.push(" RESTART"),
            }
        }
        if let Some(cache) = opts.cache {
            self.push(&format!(" CACHE {cache}"));
        }
        if let Some(cycle) = opts.cycle {
            self.push(if cycle { " CYCLE" } else { " NO CYCLE" });
        }
    }

    /**
     * Write one table constraint. A `CHECK` is `CHECK (expr)`: this engine's grammar
     * requires the parentheses, and the engine keeps parentheses written around a
     * constraint's expression (`CONSTRAINT c CHECK (a > 0)`). The other constraints are
     * this engine's own.
     */
    fn table_constraint(&mut self, constraint: &TableConstraint) {
        if let Some(name) = &constraint.name {
            self.push("CONSTRAINT ");
            self.push(&quote_identifier(name));
            self.push(" ");
        }
        match &constraint.kind {
            TableConstraintKind::Projection(projection) => {
                self.push("PROJECTION ");
                self.projection_declaration(projection);
            }
            TableConstraintKind::Index(index) => {
                self.push("INDEX ");
                self.index_declaration(index);
            }
            TableConstraintKind::Check(cond) => {
                self.push("CHECK (");
                self.expr(cond, false);
                self.push(")");
            }
            TableConstraintKind::PrimaryKey { columns } => {
                self.push("PRIMARY KEY (");
                self.indexed_columns(columns);
                self.push(")");
            }
            TableConstraintKind::Unique { columns } => {
                self.push("UNIQUE (");
                self.indexed_columns(columns);
                self.push(")");
            }
            TableConstraintKind::ForeignKey(key) => self.foreign_key(key),
        }
    }

    /** Write one table-level FOREIGN KEY, including its stable parent UUID in metadata. */
    fn foreign_key(&mut self, key: &ForeignKey) {
        self.push("FOREIGN KEY (");
        self.names(&key.columns);
        self.push(") REFERENCES ");
        self.qualified(key.references.schema.as_deref(), &key.references.name);
        if let Some(uuid) = key.referenced_uuid {
            self.push(" UUID '");
            self.push(&coordinator_types::uuid_text(uuid));
            self.push("'");
        }
        self.push(" (");
        self.names(&key.referenced_columns);
        self.push(")");
        for (event, action) in [("DELETE", key.on_delete), ("UPDATE", key.on_update)] {
            if action == ReferentialAction::NoAction {
                continue;
            }
            self.push(" ON ");
            self.push(event);
            self.push(match action {
                ReferentialAction::NoAction => unreachable!(),
                ReferentialAction::Restrict => " RESTRICT",
                ReferentialAction::Cascade => " CASCADE",
                ReferentialAction::SetNull => " SET NULL",
                ReferentialAction::SetDefault => " SET DEFAULT",
            });
        }
    }

    /** Write the columns of a key constraint: `a, b DESC`. */
    fn indexed_columns(&mut self, columns: &[IndexedColumn]) {
        for (i, column) in columns.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            match &column.target {
                IndexedColumnTarget::Name(name) => self.push(&quote_identifier(name)),
                IndexedColumnTarget::Expr(expr) => self.expr(expr, false),
            }
            self.sort_order(column.order);
        }
    }

    /** Write ` ASC` or ` DESC` when given. */
    fn sort_order(&mut self, order: Option<SortOrder>) {
        match order {
            Some(SortOrder::Asc) => self.push(" ASC"),
            Some(SortOrder::Desc) => self.push(" DESC"),
            None => {}
        }
    }

    /**
     * Write the storage clause, each part after a clause break: `ENGINE = name[(args)]`
     * (without `ENGINE = ` when `engine_keyword` is false), `PRIMARY KEY`, `ORDER BY`,
     * `SETTINGS`. An engine without arguments is written without parentheses
     * (`MergeTree()` is `MergeTree`).
     */
    pub(super) fn storage(&mut self, storage: &StorageClause, engine_keyword: bool) {
        let mut first = true;
        let mut part = |w: &mut Writer| {
            if !first {
                w.clause_break();
            }
            first = false;
        };
        if let Some(engine) = &storage.engine {
            part(self);
            if engine_keyword {
                self.push("ENGINE = ");
            }
            self.push(&engine.name);
            if !engine.args.is_empty() {
                self.push("(");
                let refs: Vec<&Expr> = engine.args.iter().collect();
                self.args(&refs);
                self.push(")");
            }
        }
        if let Some(key) = &storage.partition_by {
            part(self);
            self.push("PARTITION BY ");
            self.key(key);
        }
        if let Some(key) = &storage.primary_key {
            part(self);
            self.push("PRIMARY KEY ");
            self.key(key);
        }
        if let Some(key) = &storage.order_by {
            part(self);
            self.push("ORDER BY ");
            self.key(key);
        }
        if let Some(sample_by) = &storage.sample_by {
            part(self);
            self.push("SAMPLE BY ");
            self.expr(sample_by, false);
        }
        if !storage.ttl.is_empty() {
            part(self);
            self.push("TTL ");
            self.ttl_rules(&storage.ttl);
        }
        if !storage.settings.is_empty() {
            part(self);
            self.push("SETTINGS ");
            self.settings(&storage.settings);
        }
    }

    /**
     * Write a key as it was written: `(a)`, `(a, b)`, `a`, `tuple(a, b)`; the empty `()`
     * as `tuple()`.
     */
    fn key(&mut self, key: &StorageKey) {
        match (key.parenthesized, key.elements.as_slice()) {
            (true, []) => self.push("tuple()"),
            (true, elements) => {
                self.push("(");
                let refs: Vec<&Expr> = elements.iter().collect();
                self.args(&refs);
                self.push(")");
            }
            (false, elements) => {
                let refs: Vec<&Expr> = elements.iter().collect();
                self.args(&refs);
            }
        }
    }

    /** Format a `CREATE [OR REPLACE] TRIGGER` statement. */
    pub(super) fn create_trigger(&mut self, create: &CreateTrigger) {
        self.push("CREATE ");
        if create.or_replace {
            self.push("OR REPLACE ");
        }
        self.push("TRIGGER ");
        if create.if_not_exists {
            self.push("IF NOT EXISTS ");
        }
        self.push(&quote_identifier(&create.name));
        if let Some(uuid) = create.uuid {
            self.push(" UUID '");
            self.push(&coordinator_types::uuid_text(uuid));
            self.push("'");
        }
        self.push(match create.timing {
            TriggerTiming::Before => " BEFORE ",
            TriggerTiming::After => " AFTER ",
        });
        for (i, event) in create.events.iter().enumerate() {
            if i > 0 {
                self.push(" OR ");
            }
            match event {
                TriggerEvent::Insert => self.push("INSERT"),
                TriggerEvent::Delete => self.push("DELETE"),
                TriggerEvent::Update { columns } => {
                    self.push("UPDATE");
                    if !columns.is_empty() {
                        self.push(" OF ");
                        for (j, col) in columns.iter().enumerate() {
                            if j > 0 {
                                self.push(", ");
                            }
                            self.push(&quote_identifier(col));
                        }
                    }
                }
            }
        }
        self.push(" ON ");
        self.qualified(create.table.schema.as_deref(), &create.table.name);
        if let Some(table_uuid) = create.table_uuid {
            self.push(" UUID '");
            self.push(&coordinator_types::uuid_text(table_uuid));
            self.push("'");
        }
        self.push(match create.level {
            TriggerLevel::Row => " FOR EACH ROW",
            TriggerLevel::Statement => " FOR EACH STATEMENT",
        });
        if let Some(when) = &create.when {
            self.push(" WHEN (");
            self.expr(when, false);
            self.push(")");
        }
        if !create.enabled {
            self.push(" DISABLED");
        }
        self.push(" EXECUTE BEGIN ");
        for action in &create.body {
            self.trigger_action(action);
            self.push("; ");
        }
        self.push("END");
    }

    /** Format one action inside a trigger body. */
    fn trigger_action(&mut self, action: &TriggerAction) {
        match action {
            TriggerAction::SetNew { column, value } => {
                self.push("SET NEW.");
                self.push(&quote_identifier(column));
                self.push(" = ");
                self.expr(value, false);
            }
            TriggerAction::ReturnNull => self.push("RETURN NULL"),
            TriggerAction::Return => self.push("RETURN"),
            TriggerAction::RaiseException(expr) => {
                self.push("RAISE EXCEPTION ");
                self.expr(expr, false);
            }
            TriggerAction::If {
                branches,
                else_branch,
            } => {
                for (i, (cond, body)) in branches.iter().enumerate() {
                    if i == 0 {
                        self.push("IF ");
                    } else {
                        self.push(" ELSIF ");
                    }
                    self.expr(cond, false);
                    self.push(" THEN ");
                    for stmt in body {
                        self.trigger_action(stmt);
                        self.push("; ");
                    }
                }
                if !else_branch.is_empty() {
                    self.push("ELSE ");
                    for stmt in else_branch {
                        self.trigger_action(stmt);
                        self.push("; ");
                    }
                }
                self.push("END IF");
            }
            TriggerAction::Insert(ins) => self.insert_stmt(ins),
            TriggerAction::Update(upd) => self.update_stmt(upd),
            TriggerAction::Delete(del) => self.delete_stmt(del),
            TriggerAction::Merge(m) => self.merge_stmt(m),
        }
    }
}

/** Format a [`CreateTrigger`] statement canonically so it round-trips through [`crate::parse`]. */
pub fn format_create_trigger(create: &CreateTrigger, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.create_trigger(create);
    w.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Statement, parse};

    #[test]
    fn table_function_dollar_quote_avoids_closing_boundary_collisions() {
        for sql in [
            "CREATE FUNCTION f1() RETURNS TABLE (x Int64) AS $$ SELECT 1 AS col$ $$",
            "CREATE FUNCTION f2() RETURNS TABLE (x Int64) AS $q$ SELECT '$$' AS s, 1 AS col$fn $q$",
            "CREATE FUNCTION f3() RETURNS TABLE (x Int64) AS $q$ SELECT '$$', '$fn$', 1 AS col$fn1 $q$",
        ] {
            let parsed = parse(sql).unwrap_or_else(|e| panic!("failed to parse `{sql}`: {e}"));
            let Statement::CreateFunction(create) = &parsed.statements[0] else {
                panic!("expected CreateFunction");
            };
            let formatted = format_create_function(create, Layout::OneLine);
            let reparsed = parse(&formatted)
                .unwrap_or_else(|e| panic!("round-trip failed for `{formatted}`: {e}"));
            assert_eq!(reparsed.statements[0], parsed.statements[0], "{formatted}");
        }
    }
}
