/*!
 * `CREATE TABLE` and `CREATE VIEW` in the engine's text: the column block (each column
 * on its own line in the multi-line layout), the storage clause, and the query of a
 * view or of `CREATE TABLE ... AS SELECT`.
 *
 * A column is written `` `name` Type `` followed by its default or generation
 * expression. Sorting and primary keys use canonical tuple notation; the AST keeps
 * explicit parentheses where a storage key requires them.
 */

use super::{Layout, Writer, back_quote, quote_identifier, type_text};
use crate::ast_ddl::{
    ChangeCommand, CodecSpec, ColumnConstraint, ColumnConstraintKind, ColumnDef, ColumnPosition,
    CreateFunction, CreateTable, CreateTableBody, CreateView, DefaultValue, ForeignKey,
    IndexedColumn, IndexedColumnTarget, ReferentialAction, StorageClause, StorageKey,
    TableConstraint, TableConstraintKind, TtlAction, TtlRule,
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
 * Format a `CREATE [OR REPLACE] FUNCTION` statement in canonical SQL syntax.
 *
 * Parameters are always written in parentheses (`() -> ...`, `(x) -> ...`, `(a, b) -> ...`)
 * so persisted definitions, `SHOW CREATE FUNCTION`, and `system.sql_functions.create_statement`
 * share one unambiguous representation.
 */
pub fn format_create_function(create: &CreateFunction, layout: Layout) -> String {
    let mut w = Writer::new(layout);
    w.push(if create.or_replace {
        "CREATE OR REPLACE FUNCTION "
    } else {
        "CREATE FUNCTION "
    });
    if create.if_not_exists {
        w.push("IF NOT EXISTS ");
    }
    w.push(&quote_identifier(&create.name));
    w.push(" AS (");
    for (i, param) in create.parameters.iter().enumerate() {
        if i > 0 {
            w.push(", ");
        }
        w.push(&quote_identifier(param));
    }
    w.push(") -> ");
    w.expr(&create.body, false);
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
        self.push(if view.temp {
            "CREATE TEMPORARY VIEW "
        } else {
            "CREATE VIEW "
        });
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
     * Write one command of `CHANGE TABLE`, as `system.table_changes` and a mutation's file show it:
     * `DELETE WHERE a = 1`, ``MODIFY COLUMN `b` UInt8``.
     */
    pub(crate) fn change_command(&mut self, command: &ChangeCommand) {
        let name_of = |name: &str| quote_identifier(name);
        match command {
            ChangeCommand::AddProjection {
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
            ChangeCommand::AddIndex {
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
            ChangeCommand::DropProjection { name, if_exists }
            | ChangeCommand::RealizeProjection { name, if_exists }
            | ChangeCommand::DropIndex { name, if_exists }
            | ChangeCommand::ClearIndex { name, if_exists }
            | ChangeCommand::RealizeIndex { name, if_exists } => {
                self.push(match command {
                    ChangeCommand::DropProjection { .. } => "DROP PROJECTION ",
                    ChangeCommand::RealizeProjection { .. } => "REALIZE PROJECTION ",
                    ChangeCommand::DropIndex { .. } => "DROP INDEX ",
                    ChangeCommand::ClearIndex { .. } => "CLEAR INDEX ",
                    _ => "REALIZE INDEX ",
                });
                if *if_exists {
                    self.push("IF EXISTS ");
                }
                if matches!(
                    command,
                    ChangeCommand::DropProjection { .. } | ChangeCommand::RealizeProjection { .. }
                ) {
                    self.push(&back_quote(name));
                } else {
                    self.push(&name_of(name));
                }
            }
            ChangeCommand::RenameColumn {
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
            ChangeCommand::AddColumn {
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
            ChangeCommand::DropColumn {
                name, if_exists, ..
            } => {
                self.push(if *if_exists {
                    "DROP COLUMN IF EXISTS "
                } else {
                    "DROP COLUMN "
                });
                self.push(&name_of(name));
            }
            ChangeCommand::ModifyColumn {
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
            ChangeCommand::Delete { selection } => {
                self.push("DELETE WHERE ");
                self.expr(selection, false);
            }
            ChangeCommand::Update {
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
            ChangeCommand::ModifySetting(settings) => {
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
            ChangeCommand::ModifyTtl(rules) => {
                self.push("MODIFY TTL ");
                self.ttl_rules(rules);
            }
            ChangeCommand::RemoveTtl => self.push("REMOVE TTL"),
            ChangeCommand::RealizeTtl => self.push("REALIZE TTL"),
            ChangeCommand::RemoveColumnTtl { name, if_exists } => {
                self.push(if *if_exists {
                    "MODIFY COLUMN IF EXISTS "
                } else {
                    "MODIFY COLUMN "
                });
                self.push(&name_of(name));
                self.push(" REMOVE TTL");
            }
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
}
