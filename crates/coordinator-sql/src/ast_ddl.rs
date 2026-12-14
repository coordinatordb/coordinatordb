/*! Native DDL AST for tables, views, indexes, and column changes. */

use crate::ast_dml::{Delete, Insert, Merge, Update};
use crate::ast_expr::{Expr, FunctionArgs, Literal};
use crate::ast_select::{Select, SortOrder};
use crate::ast_stmt::QualifiedName;

// ---------------------------------------------------------------------------
// CREATE TABLE
// ---------------------------------------------------------------------------

/** `CREATE [TEMP] TABLE [IF NOT EXISTS] name <body>`. */
#[derive(Debug, Clone, PartialEq)]
pub struct CreateTable {
    /** Stable identity written by Atomic metadata; allocated by CREATE when omitted. */
    pub uuid: Option<u128>,
    /** Whether `TEMP` / `TEMPORARY` was written. */
    pub temp: bool,
    /** Whether `IF NOT EXISTS` was written. */
    pub if_not_exists: bool,
    /** The table name, optionally schema-qualified. */
    pub name: QualifiedName,
    /** The column list or the `AS SELECT` source. */
    pub body: CreateTableBody,
    /**
     * The storage clause: which table engine stores the table, its sorting key, and its
     * settings. `None` when the statement has none; the engine registry then picks its
     * default engine.
     */
    pub storage: Option<StorageClause>,
}

/**
 * The storage clause of `CREATE TABLE`, after the column list or,
 * in `CREATE TABLE ... AS SELECT`, before `AS`, as the engine places it:
 *
 * ```text
 * [ENGINE [=] name[(arg, ...)]] [PRIMARY KEY key] [ORDER BY key] [SETTINGS name = literal, ...]
 * ```
 *
 * `ENGINE` comes first and `SETTINGS` last; `PRIMARY KEY` and `ORDER BY` come in either
 * order, each at most once. A key is one expression or a parenthesized list of them
 * ([`StorageKey`]).
 * None of the clause's words is a keyword (they are common column names), so the parser
 * reads them by spelling.
 *
 * The parser only reads the clause; the engine registry checks it against the engine
 * (its arguments, settings, and whether it has a sorting key).
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::{parse, Statement};
 *
 * let ast = parse("CREATE TABLE t(a Int64) ENGINE = Log ORDER BY a SETTINGS level = 3").unwrap();
 * let Statement::CreateTable(ct) = &ast.statements[0] else { unreachable!() };
 * let storage = ct.storage.as_ref().unwrap();
 * assert_eq!(storage.engine.as_ref().unwrap().name, "Log");
 * assert_eq!(storage.order_by.as_ref().unwrap().elements.len(), 1);
 * assert_eq!(storage.settings[0].name, "level");
 * assert_eq!(storage.source, "ENGINE = Log ORDER BY a SETTINGS level = 3");
 * ```
 */
#[derive(Debug, Clone, PartialEq, Default)]
pub struct StorageClause {
    /** `ENGINE [=] name[(args)]`, or `None` for the registry's default engine. */
    pub engine: Option<EngineSpec>,
    /** `PARTITION BY key`, or `None` when the clause has none. */
    pub partition_by: Option<StorageKey>,
    /** `PRIMARY KEY key`, or `None` when the clause has none. */
    pub primary_key: Option<StorageKey>,
    /** `ORDER BY key`, or `None` when the clause has none. */
    pub order_by: Option<StorageKey>,
    /** `SAMPLE BY expr`, or `None` when the clause has none. */
    pub sample_by: Option<Expr>,
    /** Table lifecycle rules in source order; empty when the clause has no `TTL`. */
    pub ttl: Vec<TtlRule>,
    /** `SETTINGS name = literal, ...` in source order; empty when the clause has none. */
    pub settings: Vec<Setting>,
    /**
     * The clause as written, from its first word to its last token. `CREATE TABLE ... AS
     * SELECT` stores a table definition of its own making and appends this to it, so a
     * reopened database reads the same clause back.
     */
    pub source: String,
}

/** One table lifecycle rule: when its rows expire and what happens to them. */
#[derive(Debug, Clone, PartialEq)]
pub struct TtlRule {
    /** A temporal expression whose value is the expiration instant of a row. */
    pub expr: Expr,
    /** The operation performed after that instant. */
    pub action: TtlAction,
}

/** The operation of one table lifecycle rule. */
#[derive(Debug, Clone, PartialEq)]
pub enum TtlAction {
    /** Physically remove expired rows, optionally restricted by a row predicate. */
    Delete { predicate: Option<Expr> },
    /** Combine expired rows by a primary-key prefix and aggregate the other values. */
    Rollup {
        /** Contiguous group keys, which validation requires to be a primary-key prefix. */
        group_by: Vec<Expr>,
        /** Output column assignments in source order. */
        set: Vec<(String, Expr)>,
    },
    /** Move a fully expired part to a configured disk. */
    MoveDisk(String),
    /** Move a fully expired part to a disk selected from a configured volume. */
    MoveVolume(String),
    /** Rewrite a fully expired part with another block codec. */
    Recompress(CodecSpec),
}

/** A block compression method and its literal writer arguments. */
#[derive(Debug, Clone, PartialEq)]
pub struct CodecSpec {
    /** The codec name, case-insensitive during validation. */
    pub name: String,
    /** Writer options such as the compression level. */
    pub args: Vec<Literal>,
}

/**
 * The key of `PRIMARY KEY` or `ORDER BY`: its elements, and whether they were written in
 * parentheses, so the key prints back as it was written
 * (`ORDER BY (a)` stays `(a)`, `ORDER BY a` stays `a`).
 *
 * | Written       | `elements`               | `parenthesized` |
 * |---------------|--------------------------|-----------------|
 * | `a`           | `a`                      | no              |
 * | `(a)`, `((a))`| `a`                      | yes             |
 * | `(a, b)`      | `a`, `b`                 | yes             |
 * | `()`          | none                     | yes             |
 * | `tuple(a, b)` | the call                 | no              |
 * | `(a,)`        | the one-element tuple    | no              |
 *
 * The parentheses of an element itself are not kept: `((a), b)` is the key `(a, b)`
 * (the engine prints `((a), b)`), as an expression keeps none anywhere.
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::{parse, Expr, Statement};
 *
 * let ast = parse("CREATE TABLE t(a Int64, b Int64) ORDER BY tuple(a, b) PRIMARY KEY (a)").unwrap();
 * let Statement::CreateTable(ct) = &ast.statements[0] else { unreachable!() };
 * let storage = ct.storage.as_ref().unwrap();
 * let order_by = storage.order_by.as_ref().unwrap();
 * assert!(!order_by.parenthesized);
 * assert_eq!(order_by.items().len(), 2);
 * let primary_key = storage.primary_key.as_ref().unwrap();
 * assert!(primary_key.parenthesized);
 * assert!(matches!(primary_key.items(), [Expr::Column { .. }]));
 * ```
 */
#[derive(Debug, Clone, PartialEq)]
pub struct StorageKey {
    /** The expressions of the key as written, outside its own parentheses. */
    pub elements: Vec<Expr>,
    /** Whether the key was written in parentheses: `(a)`, `(a, b)`, `()`. */
    pub parenthesized: bool,
}

impl StorageKey {
    /**
     * The items of the key, the expressions its columns come from: the elements, or the
     * arguments of a lone tuple, `tuple(a, b)` or `(a,)`, which the engine reads as the
     * key `(a, b)`. `tuple()` has none.
     */
    pub fn items(&self) -> &[Expr] {
        if self.parenthesized {
            return &self.elements;
        }
        match self.elements.as_slice() {
            [
                Expr::Function {
                    name,
                    distinct: false,
                    args,
                    order_by: _,
                    within_group: false,
                    null_treatment: None,
                    filter: None,
                    over: None,
                    params: _,
                },
            ] if name.eq_ignore_ascii_case("tuple") => match args {
                FunctionArgs::List(args) => args,
                FunctionArgs::Empty => &[],
                FunctionArgs::Star => &self.elements,
            },
            [Expr::Parenthesized(items)] => items,
            elements => elements,
        }
    }
}

/** `ENGINE [=] name[(args)]`: the table engine a storage clause names. */
#[derive(Debug, Clone, PartialEq)]
pub struct EngineSpec {
    /** The engine's name as written; engine names are case-sensitive. */
    pub name: String,
    /** The arguments in parentheses; empty for `name` and `name()` alike. */
    pub args: Vec<Expr>,
}

/** One `name = literal` of a `SETTINGS` list. */
#[derive(Debug, Clone, PartialEq)]
pub struct Setting {
    /** The setting's name as written. */
    pub name: String,
    /** The value: a number (optionally signed), a string, `true`, `false`, or `NULL`. */
    pub value: Literal,
}

/** The two shapes of a table definition. */
#[derive(Debug, Clone, PartialEq)]
pub enum CreateTableBody {
    /**
     * `(column-def, ..., table-constraint, ...)`. Column
     * definitions and table constraints are kept in two lists, each in source order.
     */
    Columns {
        columns: Vec<ColumnDef>,
        constraints: Vec<TableConstraint>,
    },
    /** `AS select-stmt`. */
    AsSelect(Box<Select>),
}

/** One column definition: `name [type] [constraints...]`. */
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnDef {
    /** The column name. */
    pub name: String,
    /**
     * The declared type name (affinity is derived later). The parser rebuilds it from
     * tokens: words joined by single spaces in their written case, and a size suffix
     * re-rendered from its numeric value (`VARCHAR ( 0x10 )` becomes `VARCHAR(16)`).
     * `None` when a DEFAULT or generated expression supplies the type.
     */
    pub type_name: Option<String>,
    /** The column constraints in source order. */
    pub constraints: Vec<ColumnConstraint>,
}

/** A column constraint, with its optional `CONSTRAINT name` label. */
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnConstraint {
    /** The `CONSTRAINT name` label, if any. */
    pub name: Option<String>,
    /** The constraint itself. */
    pub kind: ColumnConstraintKind,
}

/** The kinds of column-level constraint. */
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnConstraintKind {
    /** An inline sorting key, normalized into the table's storage clause. */
    PrimaryKey,
    /** The declared column is not nullable. */
    NotNull,
    /** The declared column is nullable. */
    Null,
    /** A single-column uniqueness constraint. */
    Unique,
    /** An expression supplying an omitted value. */
    Default(DefaultValue),
    /** A REALIZED or ALIAS expression. */
    Generated { expr: Expr, stored: bool },
    /** Replace this column with its data-type default after the temporal expression. */
    Ttl(Expr),
    /** Lossless transforms followed by the block compression method. */
    Codec(Vec<CodecSpec>),
    /** `AUTO_INCREMENT` or `GENERATED {ALWAYS | BY DEFAULT} AS IDENTITY [(options)]`. */
    Identity(IdentitySpec),
    /** `COLLATE 'locale'` specifying locale-aware string comparison/sorting for this column. */
    Collate(String),
}

/** How an identity or auto-increment column generates values on `INSERT`. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentityKind {
    /** `GENERATED ALWAYS AS IDENTITY`: rejects explicit non-`DEFAULT` values without `OVERRIDING SYSTEM VALUE`. */
    Always,
    /** `GENERATED BY DEFAULT AS IDENTITY`: generates when omitted or `DEFAULT`/`NULL`. */
    ByDefault,
    /** `AUTO_INCREMENT` / `AUTOINCREMENT` or `SMALLSERIAL`/`SERIAL`/`BIGSERIAL`. */
    AutoIncrement,
}

/** Identity/auto-increment specification attached to a column definition. */
#[derive(Debug, Clone, PartialEq)]
pub struct IdentitySpec {
    /** Generation mode (`ALWAYS`, `BY DEFAULT`, or `AUTO_INCREMENT`). */
    pub kind: IdentityKind,
    /** Optional sequence options from `AS IDENTITY ( ... )`. */
    pub options: SequenceOptions,
    /** Backing sequence name written in catalog metadata and replicated DDL. */
    pub sequence_name: Option<String>,
    /** Backing sequence UUID written in catalog metadata and replicated DDL. */
    pub sequence_uuid: Option<u128>,
}

/** Shared options for `CREATE SEQUENCE`, `CHANGE SEQUENCE`, and `AS IDENTITY (...)`. */
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SequenceOptions {
    /** Optional `AS Int16|Int32|Int64|UInt64` data type name. */
    pub data_type: Option<String>,
    /** `INCREMENT [BY] n`. */
    pub increment: Option<i128>,
    /** `MINVALUE n` (`Some(Some(n))`) or `NO MINVALUE` (`Some(None)`). */
    pub min_value: Option<Option<i128>>,
    /** `MAXVALUE n` (`Some(Some(n))`) or `NO MAXVALUE` (`Some(None)`). */
    pub max_value: Option<Option<i128>>,
    /** `START [WITH] n`. */
    pub start: Option<i128>,
    /** `RESTART` (`Some(None)`) or `RESTART [WITH] n` (`Some(Some(n))`) in `CHANGE SEQUENCE`. */
    pub restart: Option<Option<i128>>,
    /** `CACHE n` (`n >= 1`). */
    pub cache: Option<u64>,
    /** `CYCLE` (`Some(true)`) or `NO CYCLE` (`Some(false)`). */
    pub cycle: Option<bool>,
}

impl SequenceOptions {
    /** Whether no sequence option was explicitly specified. */
    pub fn is_empty(&self) -> bool {
        self.data_type.is_none()
            && self.increment.is_none()
            && self.min_value.is_none()
            && self.max_value.is_none()
            && self.start.is_none()
            && self.restart.is_none()
            && self.cache.is_none()
            && self.cycle.is_none()
    }
}

/** `CREATE [TEMPORARY] SEQUENCE [IF NOT EXISTS] name [options...]`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateSequence {
    /** Stable metadata identity; allocated by CREATE when omitted. */
    pub uuid: Option<u128>,
    /** Whether `TEMPORARY` was written. */
    pub temp: bool,
    /** Whether `IF NOT EXISTS` was written. */
    pub if_not_exists: bool,
    /** Sequence name, optionally schema-qualified. */
    pub name: QualifiedName,
    /** Sequence numeric options (`AS`, `INCREMENT`, `MINVALUE`, `MAXVALUE`, `START`, `CACHE`, `CYCLE`). */
    pub options: SequenceOptions,
    /** Owning table UUID persisted in Atomic metadata for identity/serial columns. */
    pub owned_by_table_uuid: Option<u128>,
    /** Owning column name persisted in Atomic metadata for identity/serial columns. */
    pub owned_by_column: Option<String>,
}

/** `CHANGE SEQUENCE [IF EXISTS] name <options...>`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeSequence {
    /** Whether `IF EXISTS` was written. */
    pub if_exists: bool,
    /** Sequence name, optionally schema-qualified. */
    pub name: QualifiedName,
    /** Sequence options to update (including optional `RESTART [WITH n]`). */
    pub options: SequenceOptions,
}

/** A column `DEFAULT` value. */
#[derive(Debug, Clone, PartialEq)]
pub enum DefaultValue {
    /**
     * A literal or signed number (sign already folded into the literal), also inside
     * parentheses (`DEFAULT (5)`). Also covers `NULL`, `TRUE`/`FALSE` and the
     * `CURRENT_*` keywords.
     */
    Literal(Literal),
    /**
     * Any other expression, parenthesized or not: `DEFAULT (1 + 2)`, `DEFAULT [1, 2]`,
     * `DEFAULT abs(-1)`.
     */
    Expr {
        /** The expression. */
        expr: Box<Expr>,
        /**
         * Its text as written in the statement, without the parentheses around the
         * whole of it: `1 + 2` for `DEFAULT (1 + 2)`. It is the column's default as the
         * planner reads it again and as `SHOW CREATE` formats it.
         */
        sql: String,
    },
}

/** A table-level constraint, with its optional `CONSTRAINT name` label. */
#[derive(Debug, Clone, PartialEq)]
pub struct TableConstraint {
    /** The `CONSTRAINT name` label, if any. */
    pub name: Option<String>,
    /** The constraint itself. */
    pub kind: TableConstraintKind,
}

/** The kinds of table-level constraint. */
#[derive(Debug, Clone, PartialEq)]
pub enum TableConstraintKind {
    /** An inline sparse primary key, normalized into the storage clause. */
    PrimaryKey { columns: Vec<IndexedColumn> },
    /** A block index declared alongside the columns. */
    Index(IndexDeclaration),
    /** An ordered row map or preaggregated groups stored with each part. */
    Projection(ProjectionDeclaration),
    /** A named constraint checked against inserted rows. */
    Check(Expr),
    /** Uniqueness over an ordered list of plain columns. */
    Unique { columns: Vec<IndexedColumn> },
    /** A reference from ordered local columns to a unique parent key. */
    ForeignKey(ForeignKey),
}

/** One table-level FOREIGN KEY declaration. */
#[derive(Debug, Clone, PartialEq)]
pub struct ForeignKey {
    pub columns: Vec<String>,
    pub references: QualifiedName,
    /** Stable parent identity written by Atomic metadata. */
    pub referenced_uuid: Option<u128>,
    pub referenced_columns: Vec<String>,
    pub on_delete: ReferentialAction,
    pub on_update: ReferentialAction,
}

/** What a parent-key UPDATE or DELETE does to referencing rows. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReferentialAction {
    #[default]
    NoAction,
    Restrict,
    Cascade,
    SetNull,
    SetDefault,
}

/**
 * One column in an index or inline primary key: a name or expression with optional
 * sort order.
 */
#[derive(Debug, Clone, PartialEq)]
pub struct IndexedColumn {
    /** The indexed column or expression. */
    pub target: IndexedColumnTarget,
    /** `ASC` / `DESC`; `None` when unspecified. */
    pub order: Option<SortOrder>,
}

/** An indexed column is either a plain column name or an expression. */
#[derive(Debug, Clone, PartialEq)]
pub enum IndexedColumnTarget {
    /** A bare, unqualified column name. */
    Name(String),
    /** Any other expression, including a qualified column. */
    Expr(Expr),
}

// ---------------------------------------------------------------------------
// CREATE INDEX
// ---------------------------------------------------------------------------

/** `CREATE INDEX [IF NOT EXISTS] name ON table (columns) TYPE kind`. */
#[derive(Debug, Clone, PartialEq)]
pub struct CreateIndex {
    /** Whether `IF NOT EXISTS` was written. */
    pub if_not_exists: bool,
    /** The index name, optionally schema-qualified. */
    pub name: QualifiedName,
    /** The indexed table, optionally qualified by its database. */
    pub table: QualifiedName,
    /** The indexed columns; never empty. */
    pub columns: Vec<IndexedColumn>,
    /**
     * `TYPE name[(args)]` after the column list: an index of a kind the engine registry
     * provides, such as a text index. The parser requires this clause.
     */
    pub kind: Option<IndexType>,
    /** Number of primary granules summarized by one index block. */
    pub granularity: usize,
    /** The partial-index `WHERE` filter, if any. */
    pub where_clause: Option<Expr>,
}

/** A projection uses ordered keys and optionally stores one aggregate value per group. */
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectionDeclaration {
    pub name: String,
    pub keys: Vec<String>,
    pub aggregates: Vec<(ProjectionAggregateKind, Option<String>)>,
    /** Durable identity written only into catalog metadata. */
    pub id: Option<u128>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProjectionAggregateKind {
    Count,
    Sum,
    Min,
    Max,
}

impl ProjectionAggregateKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::Sum => "sum",
            Self::Min => "min",
            Self::Max => "max",
        }
    }
}

/** The common definition used by inline indexes and index DDL. */
#[derive(Debug, Clone, PartialEq)]
pub struct IndexDeclaration {
    pub name: String,
    pub expr: Expr,
    pub kind: IndexType,
    pub granularity: usize,
    /** The durable identity in stored metadata. Public definitions omit it. */
    pub id: Option<u128>,
}

/** `TYPE name[(args)]` of `CREATE INDEX`: the kind of index and its arguments. */
#[derive(Debug, Clone, PartialEq)]
pub struct IndexType {
    /** The kind's name as written. */
    pub name: String,
    /** The arguments in parentheses; empty for `name` and `name()` alike. */
    pub args: Vec<Expr>,
}

// ---------------------------------------------------------------------------
// CREATE VIEW
// ---------------------------------------------------------------------------

/** `CREATE [OR REPLACE] [TEMPORARY] VIEW [IF NOT EXISTS] name [(columns)] AS select`. */
#[derive(Debug, Clone, PartialEq)]
pub struct CreateView {
    /** Stable metadata identity; allocated by CREATE when omitted. */
    pub uuid: Option<u128>,
    /** Whether `OR REPLACE` was written. */
    pub or_replace: bool,
    /** Whether `TEMP` / `TEMPORARY` was written. */
    pub temp: bool,
    /** Whether `IF NOT EXISTS` was written. */
    pub if_not_exists: bool,
    /** The view name, optionally schema-qualified. */
    pub name: QualifiedName,
    /** The optional column-name list; `None` takes names from the query. */
    pub columns: Option<Vec<String>>,
    /** The view's defining query. */
    pub select: Box<Select>,
}

// ---------------------------------------------------------------------------
// CREATE / REFRESH MATERIALIZED VIEW
// ---------------------------------------------------------------------------

/** Scheduling trigger for a refreshable materialized view. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshTrigger {
    /** Fixed-period wall-clock schedule (`REFRESH EVERY <interval>`). */
    Every,
    /** Delay after the previous refresh finishes (`REFRESH AFTER <interval>`). */
    After,
}

/** How a refreshable materialized view applies each refresh to its target table. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshMode {
    /** Atomically replace target data on each refresh (default). */
    Replace,
    /** Append newly computed rows on each refresh. */
    Append,
}

/** Positive integer interval (`<value> <unit>`) used in `REFRESH` schedules. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefreshInterval {
    pub value: u64,
    pub unit: coordinator_types::IntervalKind,
}

/** Periodic schedule clause of a refreshable materialized view. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefreshSchedule {
    pub trigger: RefreshTrigger,
    pub interval: RefreshInterval,
    pub offset: Option<RefreshInterval>,
    pub mode: RefreshMode,
}

/**
 * `CREATE [OR REPLACE] MATERIALIZED VIEW [IF NOT EXISTS] name [TO target]
 * [ENGINE = ... ORDER BY ...] [POPULATE] [REFRESH EVERY|AFTER ...] [WITH [NO] DATA] AS select`.
 */
#[derive(Debug, Clone, PartialEq)]
pub struct CreateMaterializedView {
    /** Stable metadata identity of the materialized view; allocated by CREATE when omitted. */
    pub uuid: Option<u128>,
    /**
     * Stable UUID of the catalog-owned hidden inner table (`.inner_id.<uuid>`), written into
     * persisted metadata and replicated DDL so restarts and replicas preserve exact identity.
     */
    pub inner_uuid: Option<u128>,
    /** Whether `OR REPLACE` was written. */
    pub or_replace: bool,
    /** Whether `IF NOT EXISTS` was written. */
    pub if_not_exists: bool,
    /** The materialized view name, optionally schema-qualified. */
    pub name: QualifiedName,
    /** Explicit destination table (`TO [db.]table`), or `None` for an owned inner table. */
    pub to: Option<QualifiedName>,
    /** Optional explicit typed column definitions for an owned inner table. */
    pub columns: Option<Vec<ColumnDef>>,
    /** Optional untyped column-name list renaming the query's output columns. */
    pub column_names: Option<Vec<String>>,
    /** Optional storage clause (`ENGINE = ... ORDER BY ...`) when `to` is `None`. */
    pub storage: Option<StorageClause>,
    /** Whether `POPULATE` was written to fill the target from existing rows at creation. */
    pub populate: bool,
    /** Explicit `WITH DATA` (`Some(true)`) or `WITH NO DATA` (`Some(false)`). */
    pub with_data: Option<bool>,
    /** Optional periodic refresh schedule (`REFRESH EVERY|AFTER ...`). */
    pub refresh: Option<RefreshSchedule>,
    /** The materialized view's defining query. */
    pub select: Box<Select>,
}

/** `REFRESH MATERIALIZED VIEW [CONCURRENTLY] name [WITH [NO] DATA]`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefreshMaterializedView {
    /** Whether `CONCURRENTLY` was written. */
    pub concurrently: bool,
    /** The materialized view name, optionally schema-qualified. */
    pub name: QualifiedName,
    /** `true` for default / `WITH DATA`; `false` for `WITH NO DATA`. */
    pub with_data: bool,
}

// ---------------------------------------------------------------------------
// DROP
// ---------------------------------------------------------------------------

/** A table, view, or index DROP, with its optional temporary, ON-table, and SYNC modifiers. */
#[derive(Debug, Clone, PartialEq)]
pub struct Drop {
    /** Restrict lookup to this connection's temporary tables. */
    pub temporary: bool,
    /** The target of DROP INDEX ... ON table. */
    pub table: Option<QualifiedName>,
    /** Wait for data removal instead of applying the normal drop delay. */
    pub sync: bool,
    /** The kind of object dropped. */
    pub kind: DropKind,
    /** Whether `IF EXISTS` was written. */
    pub if_exists: bool,
    /** The object name, optionally schema-qualified. */
    pub name: QualifiedName,
}

/** One typed parameter or result column `(name Type)` in a SQL UDTF or UDAF signature. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionParam {
    /** Parameter or output column name. */
    pub name: String,
    /** Declared SQL type text (validated when creating the function). */
    pub data_type: String,
}

/** Body and signature shape of a `CREATE [OR REPLACE] [TEMPORARY] FUNCTION` statement. */
#[derive(Debug, Clone, PartialEq)]
pub enum CreateFunctionBody {
    /** Scalar lambda UDF: `AS (params) -> body`. */
    Scalar {
        /** Declared parameter names in positional order; unique. */
        parameters: Vec<String>,
        /** Scalar SQL expression body evaluated against `parameters`. */
        body: Box<Expr>,
    },
    /** SQL table function (UDTF): `(p1 T1, ...) RETURNS TABLE (c1 R1, ...) AS $$ SELECT ... $$`. */
    Table {
        /** Declared typed parameters in positional order; unique. */
        parameters: Vec<FunctionParam>,
        /** Declared output table columns `(name Type, ...)`; non-empty. */
        returns: Vec<FunctionParam>,
        /** Defining SELECT query evaluated with parameters bound in scope. */
        body: Box<Select>,
    },
    /**
     * SQL user-defined aggregate function (UDAF):
     * `(p1 T1, ...) RETURNS R AGGREGATE (INIT = ..., STEP = ..., MERGE = ...[, FINALIZE = ...])`.
     */
    Aggregate {
        /** Declared typed aggregate argument parameters in positional order; unique. */
        parameters: Vec<FunctionParam>,
        /** Declared return SQL type text. */
        return_type: String,
        /** Constant initial accumulator state expression. */
        init: Box<Expr>,
        /** Per-row transition expression (lambda `(state, args...) -> ...` or expression over `state` and parameter names). */
        step: Box<Expr>,
        /** Parallel/spill state-merge expression (lambda `(s1, s2) -> ...` or expression over `state1`, `state2`). */
        merge: Box<Expr>,
        /** Optional finalization expression (lambda `(state) -> ...` or expression over `state`; defaults to `state`). */
        finalize: Option<Box<Expr>>,
    },
}

/** `CREATE [OR REPLACE] [TEMPORARY] FUNCTION [IF NOT EXISTS] name ...`. */
#[derive(Debug, Clone, PartialEq)]
pub struct CreateFunction {
    /** Whether `OR REPLACE` was written. */
    pub or_replace: bool,
    /** Whether `TEMPORARY` was written (session-local function). */
    pub temp: bool,
    /** Whether `IF NOT EXISTS` was written. */
    pub if_not_exists: bool,
    /** Function name (unqualified). */
    pub name: String,
    /** Function kind, signature, and body. */
    pub body: CreateFunctionBody,
}

/** A named read-only relation over a local table with a UNIQUE key. */
#[derive(Debug, Clone, PartialEq)]
pub struct CreateDictionary {
    pub uuid: Option<u128>,
    pub if_not_exists: bool,
    pub name: QualifiedName,
    pub source: QualifiedName,
    /** Stable source identity written by Atomic metadata. */
    pub source_uuid: Option<u128>,
    pub key: Vec<String>,
}

/** A server-wide Atomic database. */
#[derive(Debug, Clone, PartialEq)]
pub struct CreateDatabase {
    pub name: String,
    pub if_not_exists: bool,
    pub uuid: Option<u128>,
}

/** Remove a database and its objects. */
#[derive(Debug, Clone, PartialEq)]
pub struct DropDatabase {
    pub name: String,
    pub if_exists: bool,
    pub sync: bool,
}

/** The object kind a `DROP` targets. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropKind {
    /** `DROP TABLE`. */
    Table,
    /** `DROP DICTIONARY`. */
    Dictionary,
    /** `DROP INDEX`. */
    Index,
    /** `DROP VIEW`. */
    View,
    /** `DROP MATERIALIZED VIEW`. */
    MaterializedView,
    /** `DROP FUNCTION`. */
    Function,
    /** `DROP SEQUENCE`. */
    Sequence,
    /** `DROP TRIGGER`. */
    Trigger,
    /** `DROP PROCEDURE`. */
    Procedure,
}

// ---------------------------------------------------------------------------
// CREATE TRIGGER
// ---------------------------------------------------------------------------

/** When a trigger fires relative to the row or statement modification. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TriggerTiming {
    /** Fires before the write; `BEFORE ROW` triggers may modify `NEW` or skip the row. */
    Before,
    /** Fires after the write has been applied. */
    After,
}

/** One DML event that activates a trigger. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TriggerEvent {
    /** `INSERT` (including `REPLACE` and `MERGE ... INSERT`). */
    Insert,
    /** `UPDATE` (empty `columns`) or `UPDATE OF col1, col2, ...`. */
    Update { columns: Vec<String> },
    /** `DELETE` (including `REPLACE` deletions and `MERGE ... DELETE`). */
    Delete,
}

/** Granularity of a trigger: once per affected row or once per DML statement. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TriggerLevel {
    /** `FOR EACH ROW` — has access to `OLD` and/or `NEW`. */
    Row,
    /** `FOR EACH STATEMENT` — fires once per statement without `OLD`/`NEW`. */
    Statement,
}

/** One executable statement inside a `CREATE TRIGGER` body. */
#[derive(Debug, Clone, PartialEq)]
pub enum TriggerAction {
    /** `SET NEW.col = expr` — mutate a column of `NEW` in a `BEFORE ROW` trigger. */
    SetNew { column: String, value: Expr },
    /** `RETURN NULL` — skip the current row in a `BEFORE ROW` trigger. */
    ReturnNull,
    /** `RETURN [NEW | OLD]` — stop executing the current trigger and proceed with the row. */
    Return,
    /** `RAISE EXCEPTION expr` — abort the statement with the evaluated error message. */
    RaiseException(Expr),
    /** `IF cond THEN stmts [ELSIF cond THEN stmts]* [ELSE stmts] END IF`. */
    If {
        branches: Vec<(Expr, Vec<TriggerAction>)>,
        else_branch: Vec<TriggerAction>,
    },
    /** Nested `INSERT` or `REPLACE` statement. */
    Insert(Box<Insert>),
    /** Nested `UPDATE` statement. */
    Update(Box<Update>),
    /** Nested `DELETE` statement. */
    Delete(Box<Delete>),
    /** Nested `MERGE` statement. */
    Merge(Box<Merge>),
}

/**
 * `CREATE [OR REPLACE] TRIGGER [IF NOT EXISTS] name {BEFORE | AFTER}
 * {INSERT | UPDATE [OF cols] | DELETE} [OR ...] ON table
 * [FOR EACH {ROW | STATEMENT}] [WHEN (cond)] EXECUTE ...`.
 */
#[derive(Debug, Clone, PartialEq)]
pub struct CreateTrigger {
    /** Stable trigger UUID persisted in Atomic metadata. */
    pub uuid: Option<u128>,
    /** Whether `OR REPLACE` was written. */
    pub or_replace: bool,
    /** Whether `IF NOT EXISTS` was written. */
    pub if_not_exists: bool,
    /** Unqualified trigger name (scoped to the target table's database). */
    pub name: String,
    /** `BEFORE` or `AFTER`. */
    pub timing: TriggerTiming,
    /** Non-empty list of DML events activating this trigger. */
    pub events: Vec<TriggerEvent>,
    /** Target table, optionally schema-qualified. */
    pub table: QualifiedName,
    /** Stable target table UUID persisted in Atomic metadata. */
    pub table_uuid: Option<u128>,
    /** `FOR EACH ROW` or `FOR EACH STATEMENT`. */
    pub level: TriggerLevel,
    /** Optional `WHEN (cond)` guard expression. */
    pub when: Option<Expr>,
    /** Whether the trigger is enabled (`false` persisted as `DISABLED` in metadata). */
    pub enabled: bool,
    /** Ordered actions executed when the trigger fires. */
    pub body: Vec<TriggerAction>,
}

// ---------------------------------------------------------------------------
// CHANGE TABLE
// ---------------------------------------------------------------------------

/** `CHANGE TABLE name command [, command ...] [SETTINGS name = value [, ...]]`. */
#[derive(Debug, Clone, PartialEq)]
pub struct ChangeTable {
    /** The table altered, optionally schema-qualified. */
    pub name: QualifiedName,
    /** The commands, in the order written; never empty. */
    pub commands: Vec<ChangeCommand>,
    /** The statement's own query settings: `wait_for_mutations`, `wait_for_alter`. */
    pub settings: Vec<Setting>,
}

/** Where `ADD COLUMN` or `MODIFY COLUMN` puts a column. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnPosition {
    /** `FIRST`. */
    First,
    /** `AFTER name`. */
    After(String),
}

/** One command of `CHANGE TABLE`. */
#[derive(Debug, Clone, PartialEq)]
pub enum ChangeCommand {
    AddProjection {
        projection: ProjectionDeclaration,
        if_not_exists: bool,
    },
    DropProjection {
        name: String,
        if_exists: bool,
    },
    RealizeProjection {
        name: String,
        if_exists: bool,
    },
    AddIndex {
        index: IndexDeclaration,
        if_not_exists: bool,
    },
    DropIndex {
        name: String,
        if_exists: bool,
    },
    RealizeIndex {
        name: String,
        if_exists: bool,
    },
    ClearIndex {
        name: String,
        if_exists: bool,
    },
    /** `RENAME [COLUMN] [IF EXISTS] from TO to`. */
    RenameColumn {
        /** The column renamed. */
        from: String,
        /** Its new name. */
        to: String,
        /** `IF EXISTS`: no such column does nothing. */
        if_exists: bool,
        /** Whether `COLUMN` was written, which a table of `MergeColumns` or `Memory` requires. */
        keyword: bool,
    },
    /** `ADD [COLUMN] [IF NOT EXISTS] column-def [FIRST | AFTER name]`. */
    AddColumn {
        /** The column; a definition with no type and no `DEFAULT` is refused when it runs. */
        def: ColumnDef,
        /** `IF NOT EXISTS`: a column of that name does nothing. */
        if_not_exists: bool,
        /** Where it goes; the end of the columns when `None`. */
        position: Option<ColumnPosition>,
        /** Whether `COLUMN` was written, which a table of `MergeColumns` or `Memory` requires. */
        keyword: bool,
    },
    /** `DROP [COLUMN] [IF EXISTS] name`. */
    DropColumn {
        /** The column dropped. */
        name: String,
        /** `IF EXISTS`: no such column does nothing. */
        if_exists: bool,
        /** Whether `COLUMN` was written, which a table of `MergeColumns` or `Memory` requires. */
        keyword: bool,
    },
    /** `MODIFY COLUMN [IF EXISTS] column-def [FIRST | AFTER name]`. */
    ModifyColumn {
        /** The column: what it names changes, what it leaves out stays. */
        def: ColumnDef,
        /** `IF EXISTS`: no such column does nothing. */
        if_exists: bool,
        /** Where it moves to; it stays where it is when `None`. */
        position: Option<ColumnPosition>,
    },
    /** `DELETE WHERE selection`: remove the rows, as a mutation. */
    Delete {
        /** The rows removed. */
        selection: Expr,
    },
    /** `UPDATE name = value [, ...] WHERE selection`: change the rows, as a mutation. */
    Update {
        /** Each column changed and its new value, in the order written. */
        assignments: Vec<(String, Expr)>,
        /** The rows changed. */
        selection: Expr,
        /** Write a sparse patch instead of rewriting the changed columns. */
        lightweight: bool,
    },
    /**
     * `MODIFY SETTING name = value [, ...]`: the settings of the storage clause, in the
     * order written. A setting the clause already gives takes the new value; any other is
     * added.
     */
    ModifySetting(Vec<Setting>),
    /** Replace the table's ordered lifecycle rules. */
    ModifyTtl(Vec<TtlRule>),
    /** Stop applying table lifecycle rules without restoring expired data. */
    RemoveTtl,
    /** Apply the current table lifecycle rules to existing parts as a durable mutation. */
    RealizeTtl,
    /** Remove one column's expiration rule without changing its type or other constraints. */
    RemoveColumnTtl {
        /** The column whose rule is removed. */
        name: String,
        /** `IF EXISTS`: no such column does nothing. */
        if_exists: bool,
    },
    /** `ENABLE TRIGGER { name | ALL }`. */
    EnableTrigger {
        /** Trigger name, or `None` for `ALL`. */
        name: Option<String>,
    },
    /** `DISABLE TRIGGER { name | ALL }`. */
    DisableTrigger {
        /** Trigger name, or `None` for `ALL`. */
        name: Option<String>,
    },
    /** `DROP PARTITION <expr> | DROP PARTITION ID '<id>'`. */
    DropPartition {
        partition: PartitionTarget,
    },
    /** `DETACH PARTITION <expr> | DETACH PARTITION ID '<id>'`. */
    DetachPartition {
        partition: PartitionTarget,
    },
    /** `ATTACH PARTITION <expr> | ATTACH PARTITION ID '<id>'`. */
    AttachPartition {
        partition: PartitionTarget,
    },
    /** `ATTACH PART '<name>'`. */
    AttachPart {
        name: String,
    },
    /** `MOVE PARTITION <expr> | ID '<id>' TO { DISK | VOLUME } '<name>'`. */
    MovePartition {
        partition: PartitionTarget,
        destination: PartitionMoveTarget,
    },
}

/** How a partition DDL or `OPTIMIZE` identifies one partition. */
#[derive(Debug, Clone, PartialEq)]
pub enum PartitionTarget {
    /** `PARTITION <expr>` evaluated to a canonical partition identifier. */
    Expr(Expr),
    /** `PARTITION ID '<id>'` naming the canonical partition identifier directly. */
    Id(String),
}

/** Destination storage target for `CHANGE TABLE ... MOVE PARTITION`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionMoveTarget {
    /** Move all active parts of the partition to a named configured disk. */
    Disk(String),
    /** Move all active parts of the partition to a disk chosen from a named volume. */
    Volume(String),
}

impl ChangeCommand {
    /** Whether the command manages physical table partitions. */
    pub fn is_partition_command(&self) -> bool {
        matches!(
            self,
            ChangeCommand::DropPartition { .. }
                | ChangeCommand::DetachPartition { .. }
                | ChangeCommand::AttachPartition { .. }
                | ChangeCommand::AttachPart { .. }
                | ChangeCommand::MovePartition { .. }
        )
    }

    /** Whether the command changes a table's rows, not its definition. */
    pub fn changes_rows(&self) -> bool {
        matches!(
            self,
            ChangeCommand::Delete { .. }
                | ChangeCommand::Update { .. }
                | ChangeCommand::RealizeProjection { .. }
                | ChangeCommand::RealizeIndex { .. }
                | ChangeCommand::ClearIndex { .. }
                | ChangeCommand::RealizeTtl
        )
    }

    /**
     * The command's kind when a storage refuses it: `ADD_COLUMN`,
     * `DROP_COLUMN`, `RENAME_COLUMN`, `MODIFY_COLUMN`, `MODIFY_SETTING`, `RENAME`, `DELETE`,
     * `UPDATE`, or the corresponding lifecycle operation.
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::{parse, Statement};
     *
     * let ast = parse("CHANGE TABLE t DROP COLUMN c").unwrap();
     * let Statement::ChangeTable(alter) = &ast.statements[0] else { panic!() };
     * assert_eq!(alter.commands[0].kind(), "DROP_COLUMN");
     * ```
     */
    pub fn kind(&self) -> &'static str {
        match self {
            ChangeCommand::RenameColumn { .. } => "RENAME_COLUMN",
            ChangeCommand::AddProjection { .. } => "ADD_PROJECTION",
            ChangeCommand::DropProjection { .. } => "DROP_PROJECTION",
            ChangeCommand::RealizeProjection { .. } => "REALIZE_PROJECTION",
            ChangeCommand::AddIndex { .. } => "ADD_INDEX",
            ChangeCommand::DropIndex { .. } => "DROP_INDEX",
            ChangeCommand::RealizeIndex { .. } => "REALIZE_INDEX",
            ChangeCommand::ClearIndex { .. } => "CLEAR_INDEX",
            ChangeCommand::AddColumn { .. } => "ADD_COLUMN",
            ChangeCommand::DropColumn { .. } => "DROP_COLUMN",
            ChangeCommand::ModifyColumn { .. } => "MODIFY_COLUMN",
            ChangeCommand::Delete { .. } => "DELETE",
            ChangeCommand::Update { .. } => "UPDATE",
            ChangeCommand::ModifySetting(_) => "MODIFY_SETTING",
            ChangeCommand::ModifyTtl(_) => "MODIFY_TTL",
            ChangeCommand::RemoveTtl => "REMOVE_TTL",
            ChangeCommand::RealizeTtl => "REALIZE_TTL",
            ChangeCommand::RemoveColumnTtl { .. } => "MODIFY_COLUMN",
            ChangeCommand::EnableTrigger { .. } => "ENABLE_TRIGGER",
            ChangeCommand::DisableTrigger { .. } => "DISABLE_TRIGGER",
            ChangeCommand::DropPartition { .. } => "DROP_PARTITION",
            ChangeCommand::DetachPartition { .. } => "DETACH_PARTITION",
            ChangeCommand::AttachPartition { .. } => "ATTACH_PARTITION",
            ChangeCommand::AttachPart { .. } => "ATTACH_PART",
            ChangeCommand::MovePartition { .. } => "MOVE_PARTITION",
        }
    }

    /**
     * The mutation `DELETE FROM ... WHERE selection` is: `UPDATE _row_exists = 0 WHERE selection`,
     * which only marks the rows removed, as `system.table_changes` shows it in the engine.
     */
    pub fn lightweight_delete(selection: Expr) -> ChangeCommand {
        let zero = crate::ast_expr::NumberLiteral {
            text: "0".to_string(),
            value: crate::ast_expr::NumberValue::UInt64(0),
        };
        let assignments = vec![(
            "_row_exists".to_string(),
            Expr::Literal(crate::ast_expr::Literal::Number(zero)),
        )];
        ChangeCommand::Update {
            assignments,
            selection,
            lightweight: false,
        }
    }
}
