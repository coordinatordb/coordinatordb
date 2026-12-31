/*!
 * Top-level statement AST and shared names, common-table expressions, database
 * operations, transactions, and maintenance commands.
 */

use crate::ast_backup::{BackupStatement, RestoreStatement};
use crate::ast_ddl::{
    AlterSequence, AlterTable, CreateDictionary, CreateFunction, CreateIndex,
    CreateMaterializedView, CreateSequence, CreateTable, CreateTrigger, CreateView, Drop,
    PartitionTarget, RefreshMaterializedView, Setting,
};
use crate::ast_dml::{Delete, Insert, Merge, Update};
use crate::ast_expr::Expr;
use crate::ast_proc::{CallStatement, CreateProcedure, DoStatement};
use crate::ast_rbac::{
    AlterQuotaStmt, AlterRoleStmt, AlterRowPolicyStmt, AlterSettingsProfileStmt, AlterUserStmt,
    CreateQuotaStmt, CreateRoleStmt, CreateRowPolicyStmt, CreateSettingsProfileStmt,
    CreateUserStmt, DropQuotaStmt, DropRoleStmt, DropRowPolicyStmt, DropSettingsProfileStmt,
    DropUserStmt, GrantStmt, RevokeStmt, SetRoleStmt, UserTarget,
};
use crate::ast_select::Select;

/** Output rendering format requested for an `EXPLAIN` statement. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExplainFormat {
    /** Visual ASCII / Unicode tree layout (`FORMAT TREE`). */
    Tree,
    /** Compact indented text layout (`FORMAT TEXT`). */
    Text,
    /** Structured JSON document (`FORMAT JSON`). */
    Json,
}

impl ExplainFormat {
    /** Canonical uppercase spelling of this format (`"TREE"`, `"TEXT"`, or `"JSON"`). */
    pub const fn as_str(self) -> &'static str {
        match self {
            ExplainFormat::Tree => "TREE",
            ExplainFormat::Text => "TEXT",
            ExplainFormat::Json => "JSON",
        }
    }
}

/**
 * Execution and rendering options attached to an `EXPLAIN` statement.
 *
 * Plain `EXPLAIN <stmt>` uses [`ExplainOptions::default`] (`analyze: false`, `format: None`,
 * `io: false`), preserving legacy static plan output. `EXPLAIN ANALYZE <stmt>` sets
 * `analyze: true` and `io: true`.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ExplainOptions {
    /** Execute the query and attach runtime profiling metrics (`ANALYZE`). */
    pub analyze: bool,
    /** Explicit output format (`TREE`, `TEXT`, or `JSON`); `None` uses the default layout. */
    pub format: Option<ExplainFormat>,
    /** Collect and display storage I/O and cache telemetry (`IO` / `BUFFERS`). */
    pub io: bool,
}

impl ExplainOptions {
    /** Whether all options are at their plain `EXPLAIN <stmt>` defaults. */
    pub const fn is_default(self) -> bool {
        !self.analyze && self.format.is_none() && !self.io
    }
}

/** Access mode of a SQL transaction (`READ WRITE` or `READ ONLY`). */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionMode {
    /** Reads and writes are permitted (default). */
    ReadWrite,
    /** Only read statements are permitted; writes fail with `READ_ONLY`. */
    ReadOnly,
}

/** How `KILL MUTATION` runs. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KillMode {
    /** `SYNC`: wait until the mutations have stopped. */
    Sync,
    /** `ASYNC`, or nothing written: return once they are told to. */
    Async,
    /** `TEST`: list them and kill nothing. */
    Test,
}

/**
 * A parsed SQL program: the statements of the input, in order.
 *
 * `statement_sources` runs parallel to `statements`: `statement_sources[i]` is the
 * exact verbatim source text of `statements[i]` — the substring from the first token
 * of the statement through its last token, so it excludes any surrounding whitespace
 * and comments and the terminating `;`, and preserves everything between (internal
 * whitespace, newlines, comments, and case) byte-for-byte. This retains source locations
 * and diagnostics independently of canonical formatting, so
 * it is stored owned (not a byte range) to keep the `Ast` self-contained: a caller need
 * not retain the original input buffer to recover a statement's source.
 *
 * Invariant: `statement_sources.len() == statements.len()`.
 */
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Ast {
    /** The statements in source order; empty statements (`;;`) produce no entry. */
    pub statements: Vec<Statement>,
    /** The verbatim source of each statement, index-aligned with `statements`. */
    pub statement_sources: Vec<String>,
}

/** A formatted INSERT prefix and its raw inline payload. */
#[derive(Debug, Clone, PartialEq)]
pub struct FormattedInsert {
    pub prefix: String,
    pub format: String,
    pub data: String,
}

/** The first statement or empty statement of a script, with its byte boundary. */
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum StatementPrefix {
    Statement {
        statement: Statement,
        /** Verbatim SQL without surrounding trivia or the terminating semicolon. */
        source: String,
        /** Bytes the client may consume before looking for the next statement. */
        consumed: usize,
        /** Client-side output format written after the statement, if any. */
        output_format: Option<String>,
        /** Raw payload when this is INSERT FORMAT rather than an ordinary query. */
        formatted_insert: Option<FormattedInsert>,
    },
    /** A leading or standalone semicolon, which the engine reports as `Empty query`. */
    Empty { consumed: usize },
}

/**
 * One top-level SQL statement. The parser builds every variant; a statement kind
 * with no variant here (`CREATE VIRTUAL TABLE`) fails to parse with
 * `UNSUPPORTED_FEATURE`.
 */
#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    /** Create an Atomic database. */
    CreateDatabase(crate::CreateDatabase),
    /** Remove a database and its tables. */
    DropDatabase(crate::DropDatabase),
    /** Select the session's current database. */
    UseDatabase(String),
    /** Rename one table, including across databases. */
    RenameTable {
        from: QualifiedName,
        to: QualifiedName,
    },
    /** A `SELECT` or `VALUES` query, including its own optional `WITH`. */
    Select(Box<Select>),
    /** `INSERT` or `REPLACE`. */
    Insert(Box<Insert>),
    /** Remove every row while preserving the table definition. */
    Truncate {
        table: QualifiedName,
        if_exists: bool,
    },
    /** Lightweight or joined `UPDATE`. */
    Update(Box<Update>),
    /** Lightweight or joined `DELETE`. */
    Delete(Box<Delete>),
    /** `MERGE INTO target USING source ON ... WHEN ...`. */
    Merge(Box<Merge>),
    /** `CREATE [TEMP] TABLE`. */
    CreateTable(Box<CreateTable>),
    /** `CREATE [UNIQUE] INDEX`. */
    CreateIndex(Box<CreateIndex>),
    /** `CREATE [OR REPLACE] [TEMPORARY] VIEW`. */
    CreateView(Box<CreateView>),
    /** `CREATE [OR REPLACE] MATERIALIZED VIEW`. */
    CreateMaterializedView(Box<CreateMaterializedView>),
    /** `REFRESH MATERIALIZED VIEW [CONCURRENTLY]`. */
    RefreshMaterializedView(RefreshMaterializedView),
    /** `CREATE DICTIONARY`. */
    CreateDictionary(CreateDictionary),
    /** `CREATE [OR REPLACE] FUNCTION`. */
    CreateFunction(Box<CreateFunction>),
    /** `CREATE [TEMPORARY] SEQUENCE`. */
    CreateSequence(Box<CreateSequence>),
    /** `ALTER SEQUENCE`. */
    AlterSequence(Box<AlterSequence>),
    /** `CREATE [OR REPLACE] TRIGGER`. */
    CreateTrigger(Box<CreateTrigger>),
    /** `CREATE [OR REPLACE] PROCEDURE`. */
    CreateProcedure(Box<CreateProcedure>),
    /** `CALL [db.]name(args...)`. */
    Call(Box<CallStatement>),
    /** `DO $$ BEGIN ... END $$` or `DO BEGIN ... END`. */
    Do(Box<DoStatement>),
    /** `DROP {TABLE|INDEX|VIEW|DICTIONARY|FUNCTION|SEQUENCE|TRIGGER|PROCEDURE}`. */
    Drop(Drop),
    /** `ALTER TABLE`. */
    AlterTable(Box<AlterTable>),
    /**
     * `KILL MUTATION WHERE selection [SYNC | ASYNC | TEST]`: forget the
     * mutations of `system.table_changes` the selection holds for. It parses `kill` by spelling.
     */
    KillMutation {
        /** Which rows of `system.table_changes`. */
        selection: Expr,
        /** How it runs. */
        mode: KillMode,
    },
    /**
     * `BEGIN [TRANSACTION] [READ WRITE | READ ONLY]` or
     * `START TRANSACTION [READ WRITE | READ ONLY]`.
     */
    Begin {
        /** Optional access mode requested at transaction start (`None` defaults to `ReadWrite`). */
        mode: Option<TransactionMode>,
    },
    /** `COMMIT [TRANSACTION]`: atomically publish all changes of the active transaction. */
    Commit,
    /** `ROLLBACK [TRANSACTION]`: discard all changes of the active transaction. */
    Rollback,
    /** `SAVEPOINT name`: capture a rollback point inside the active transaction. */
    Savepoint(String),
    /** `ROLLBACK [TRANSACTION] TO [SAVEPOINT] name`: undo changes made after `name`. */
    RollbackToSavepoint(String),
    /** `RELEASE [SAVEPOINT] name`: discard savepoint `name` and any nested savepoints. */
    ReleaseSavepoint(String),
    /** `SET TRANSACTION READ WRITE | READ ONLY`: change the active transaction's access mode. */
    SetTransaction {
        /** Requested access mode for the active transaction. */
        mode: TransactionMode,
    },
    /**
     * `OPTIMIZE TABLE [schema.]name [PARTITION <expr> | PARTITION ID '<id>'] [FINAL]`:
     * run the table engine's maintenance on the table (or one partition) now. `final_` is
     * whether `FINAL` was written: finish the maintenance even when there is little to do.
     */
    Optimize {
        table: QualifiedName,
        partition: Option<PartitionTarget>,
        final_: bool,
    },
    /**
     * `SYSTEM {STOP | START} MERGES [[schema.]name]`: stop the
     * background maintenance of a table (its merges, and every step its engine runs in
     * the background), or let it run again; of every table of the connection's databases
     * when `table` is `None`.
     */
    System {
        action: SystemAction,
        table: Option<QualifiedName>,
    },
    /**
     * `SET name = value[, ...]`: set query settings for the
     * rest of the connection's session (a `SELECT`'s own `SETTINGS` still override
     * them for that statement). Never empty.
     */
    Set(Vec<Setting>),
    /**
     * `SHOW [TEMPORARY] TABLES [{FROM | IN} database] [[NOT] LIKE 'pattern'] [LIMIT n]`,
     *: the names of the tables and views of a database, or of the
     * temporary objects.
     */
    ShowTables(Box<ShowTables>),
    /**
     * `SHOW DATABASES [[NOT] LIKE 'pattern'] [LIMIT n]`: the
     * names of the databases.
     */
    ShowDatabases(Box<ShowDatabases>),
    /**
     * `SHOW CREATE [TEMPORARY] [TABLE | VIEW] name` or `SHOW CREATE DATABASE name`, as
     * The engine writes them: the statement that creates the object. A database's name
     * is `name.name`, with no `schema`.
     */
    ShowCreate(ObjectRef),
    /**
     * `DESCRIBE [TABLE] name` or `DESC [TABLE] name`: the
     * columns of a table or view.
     */
    Describe(QualifiedName),
    /**
     * `EXISTS [TEMPORARY] [TABLE | VIEW | DATABASE] name`:
     * whether the object exists. A database's name is `name.name`, with no `schema`.
     */
    Exists(ObjectRef),
    /** `EXPLAIN [ANALYZE] [(options...)] stmt`. */
    Explain {
        /** Execution and output formatting options. */
        options: ExplainOptions,
        /** The inner statement being explained or analyzed. */
        statement: Box<Statement>,
    },
    /** `PREPARE name [(type, ...)] AS stmt`. */
    Prepare {
        /** Session-local prepared statement name. */
        name: String,
        /** Optional declared parameter types (`Int64`, `String`, ...). */
        param_types: Vec<String>,
        /** The prepared inner SQL statement. */
        statement: Box<Statement>,
    },
    /** `EXECUTE name [(arg, ...)]`. */
    Execute {
        /** Name of the session-local prepared statement to run. */
        name: String,
        /** Positional argument expressions evaluated at execute time. */
        args: Vec<Expr>,
    },
    /** `DEALLOCATE [PREPARE] { name | ALL }`. */
    Deallocate {
        /** Prepared statement name, or `None` for `DEALLOCATE ALL`. */
        name: Option<String>,
    },
    /** `BACKUP {TABLE | DATABASE | ALL} ... TO <destination> [SETTINGS ...]`. */
    Backup(Box<BackupStatement>),
    /** `RESTORE {TABLE | DATABASE | ALL} ... FROM <destination> [SETTINGS ...]`. */
    Restore(Box<RestoreStatement>),
    /** `KILL BACKUP <expr>`: cancel an active backup or restore job by ID. */
    KillBackup {
        /** Job ID expression (typically a string literal or bind parameter). */
        id: Expr,
    },
    /** `CREATE USER [IF NOT EXISTS] <name> ...`. */
    CreateUser(Box<CreateUserStmt>),
    /** `ALTER USER <name | CURRENT_USER> ...`. */
    AlterUser(Box<AlterUserStmt>),
    /** `DROP USER [IF EXISTS] <name>`. */
    DropUser(DropUserStmt),
    /** `CREATE ROLE [IF NOT EXISTS] <name>`. */
    CreateRole(CreateRoleStmt),
    /** `ALTER ROLE <name> RENAME TO <new_name>`. */
    AlterRole(AlterRoleStmt),
    /** `DROP ROLE [IF EXISTS] <name>`. */
    DropRole(DropRoleStmt),
    /** `GRANT <privileges> ON <target> TO <grantees>` or `GRANT <roles> TO <grantees>`. */
    Grant(Box<GrantStmt>),
    /** `REVOKE ... FROM <grantees>`. */
    Revoke(Box<RevokeStmt>),
    /** `SET ROLE { ALL | DEFAULT | NONE | <role>, ... }`. */
    SetRole(SetRoleStmt),
    /** `SHOW USERS`. */
    ShowUsers,
    /** `SHOW ROLES`. */
    ShowRoles,
    /** `SHOW GRANTS [FOR <name | CURRENT_USER>]`. */
    ShowGrants {
        /** Explicit grantee or `CURRENT_USER`; `None` inspects the current session user. */
        target: Option<UserTarget>,
    },
    /** `CREATE ROW POLICY [IF NOT EXISTS] <name> ON [db.]<table> ...`. */
    CreateRowPolicy(Box<CreateRowPolicyStmt>),
    /** `ALTER ROW POLICY [IF EXISTS] <name> ON [db.]<table> ...`. */
    AlterRowPolicy(Box<AlterRowPolicyStmt>),
    /** `DROP ROW POLICY [IF EXISTS] <name> ON [db.]<table>`. */
    DropRowPolicy(DropRowPolicyStmt),
    /** `SHOW ROW POLICIES [ON [db.]<table>]`. */
    ShowRowPolicies {
        /** Optional table filter (`ON [db.]<table>`). */
        target: Option<QualifiedName>,
    },
    /** `SHOW CREATE ROW POLICY <name> ON [db.]<table>`. */
    ShowCreateRowPolicy {
        /** Policy name. */
        name: String,
        /** Target table (`[db.]<table>`). */
        target: QualifiedName,
    },
    /** `CREATE SETTINGS PROFILE [IF NOT EXISTS] <name> ...`. */
    CreateSettingsProfile(Box<CreateSettingsProfileStmt>),
    /** `ALTER SETTINGS PROFILE [IF EXISTS] <name> ...`. */
    AlterSettingsProfile(Box<AlterSettingsProfileStmt>),
    /** `DROP SETTINGS PROFILE [IF EXISTS] <name>`. */
    DropSettingsProfile(DropSettingsProfileStmt),
    /** `SHOW SETTINGS PROFILES`. */
    ShowSettingsProfiles,
    /** `SHOW CREATE SETTINGS PROFILE <name>`. */
    ShowCreateSettingsProfile {
        /** Settings profile name. */
        name: String,
    },
    /** `CREATE QUOTA [IF NOT EXISTS] <name> ...`. */
    CreateQuota(Box<CreateQuotaStmt>),
    /** `ALTER QUOTA [IF EXISTS] <name> ...`. */
    AlterQuota(Box<AlterQuotaStmt>),
    /** `DROP QUOTA [IF EXISTS] <name>`. */
    DropQuota(DropQuotaStmt),
    /** `SHOW QUOTAS`. */
    ShowQuotas,
    /** `SHOW CREATE QUOTA <name>`. */
    ShowCreateQuota {
        /** Quota name. */
        name: String,
    },
    /** `SHOW QUOTA [CURRENT]`. */
    ShowQuotaCurrent,
}

/** `SHOW [TEMPORARY] TABLES ...`: see [`Statement::ShowTables`]. */
#[derive(Debug, Clone, PartialEq)]
pub struct ShowTables {
    /** `TEMPORARY`: list the temporary objects instead of a database's. */
    pub temporary: bool,
    /** The database of `FROM` or `IN`; `None` for the current one (`main`). */
    pub database: Option<String>,
    /** The `[NOT] LIKE` filter on the names, if any. */
    pub like: Option<LikeFilter>,
    /** The `LIMIT` expression, if any. */
    pub limit: Option<Expr>,
}

/** `SHOW DATABASES ...`: see [`Statement::ShowDatabases`]. */
#[derive(Debug, Clone, PartialEq)]
pub struct ShowDatabases {
    /** The `[NOT] LIKE` filter on the names, if any. */
    pub like: Option<LikeFilter>,
    /** The `LIMIT` expression, if any. */
    pub limit: Option<Expr>,
}

/**
 * The `[NOT] LIKE 'pattern'` of a `SHOW` statement. the engine takes only a string
 * literal here, not an expression.
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LikeFilter {
    /** `NOT LIKE`: keep the names that do not match. */
    pub negated: bool,
    /** The pattern. */
    pub pattern: String,
}

/**
 * The object `SHOW CREATE` and `EXISTS` name: its kind, whether `TEMPORARY` was
 * written, and its name.
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectRef {
    /** What the statement asks for. */
    pub kind: ObjectKind,
    /** `TEMPORARY`: a temporary table or view, never a database's. */
    pub temporary: bool,
    /** The name; for a database, `name` alone. */
    pub name: QualifiedName,
    /** Optional target table for `SHOW CREATE TRIGGER name ON table` / `EXISTS TRIGGER name ON table`. */
    pub table: Option<QualifiedName>,
}

/** The kind of object `SHOW CREATE` or `EXISTS` asks for. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectKind {
    /** `TABLE` or no keyword: a table, a view, or a system table. */
    Table,
    /** `VIEW`: a view only. */
    View,
    /** `MATERIALIZED VIEW`: a materialized view only. */
    MaterializedView,
    /** `DICTIONARY`: a dictionary only. */
    Dictionary,
    /** `DATABASE`. */
    Database,
    /** `FUNCTION`: a user-defined SQL function. */
    Function,
    /** `SEQUENCE`: a persistent or temporary sequence. */
    Sequence,
    /** `TRIGGER`: a table trigger. */
    Trigger,
    /** `PROCEDURE`: a stored procedure. */
    Procedure,
    /** `USER`: a SQL RBAC user account. */
    User,
    /** `ROLE`: a SQL RBAC role. */
    Role,
}

/** What a `SYSTEM` statement does. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SystemAction {
    /** `STOP MERGES`. */
    StopMerges,
    /** `START MERGES`. */
    StartMerges,
    /** `FLUSH LOGS` (flush buffered system log tables to disk). */
    FlushLogs,
    /** `FLUSH ASYNC INSERT QUEUE [[db.]table]` (synchronously flush pending async insert buckets). */
    FlushAsyncInsertQueue,
    /** `SYNC REPLICA` (wait until replicas catch up to the current primary LSN). */
    SyncReplica,
    /** `PAUSE REPLICATION` (temporarily pause outgoing primary->replica streaming). */
    PauseReplication,
    /** `RESUME REPLICATION` (resume outgoing primary->replica streaming). */
    ResumeReplication,
    /** `PROMOTE REPLICA` (promote a read-only replica to writable primary with epoch + 1). */
    PromoteReplica,
    /** `PAUSE REFRESH [db.]mv` (pause scheduled materialized view refreshes). */
    PauseRefresh,
    /** `RESUME REFRESH [db.]mv` (resume scheduled materialized view refreshes). */
    ResumeRefresh,
    /** `ADD NODE '<id>' ADDRESS '<addr>' [SHARD '<shard>'] [ROLE PRIMARY|REPLICA] [WEIGHT <n>]`. */
    AddNode {
        node_id: String,
        address: String,
        shard_id: Option<String>,
        role: Option<String>,
        weight: Option<u32>,
        max_disk_usage_percent: Option<u8>,
        tls: bool,
    },
    /** `REMOVE NODE '<id>'` (remove a node from dynamic cluster topology and Raft membership). */
    RemoveNode { node_id: String },
    /** `FAILOVER SHARD '<shard_id>' [TO '<replica_id>']` (planned failover via Raft metastore). */
    FailoverShard {
        shard_id: String,
        target_replica_id: Option<String>,
    },
    /** `STEP DOWN METASTORE` (gracefully transfer Raft metastore leadership to another voter). */
    StepDownMetastore,
    /** `DROP FILESYSTEM CACHE ['<disk>']` (evict local block cache for all or one object disk). */
    DropFilesystemCache { disk: Option<String> },
    /** `SYNC STORAGE METADATA ['<disk>']` (upload remote `_meta/` snapshot for all or one object disk). */
    SyncStorageMetadata { disk: Option<String> },
    /** `RELOAD CONFIG` (validate and hot-reload reloadable server configuration and TLS certificates). */
    ReloadConfig,
    /** `RELOAD TLS` (validate and hot-reload native TLS certificate chain and private key). */
    ReloadTls,
    /** `UPGRADE CLUSTER FINALIZE [TO '<major>.<minor>']` (commit cluster compatibility version via Raft). */
    UpgradeClusterFinalize { target: Option<String> },
    /** `DRAIN` (mark this node draining and proactively transfer Raft/shard leadership). */
    Drain,
}

/**
 * A possibly schema-qualified object name (`schema.name` or just `name`). Both parts
 * keep the spelling the user wrote: original case, quotes removed.
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QualifiedName {
    /** The database qualifier, or `None` when absent. */
    pub schema: Option<String>,
    /** The object name. */
    pub name: String,
}

impl QualifiedName {
    /** A name with no schema qualifier. */
    pub fn bare(name: impl Into<String>) -> Self {
        QualifiedName {
            schema: None,
            name: name.into(),
        }
    }
}

/** A leading `WITH [RECURSIVE] ...` clause. */
#[derive(Debug, Clone, PartialEq)]
pub struct With {
    /** Whether the clause was written `WITH RECURSIVE`. */
    pub recursive: bool,
    /** The common table expressions in source order; never empty. */
    pub ctes: Vec<Cte>,
}

/** One common table expression within a `WITH` clause. */
#[derive(Debug, Clone, PartialEq)]
pub struct Cte {
    /** The CTE's table name. */
    pub name: String,
    /** The optional column-name list `name(a, b)`; `None` when omitted. */
    pub columns: Option<Vec<String>>,
    /** `Some(true)` for an explicit REALIZED clause; `None` when omitted. */
    pub materialized: Option<bool>,
    /** The CTE body. */
    pub select: Box<Select>,
}
