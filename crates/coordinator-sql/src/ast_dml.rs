/*! INSERT, REPLACE, UPDATE, DELETE, and MERGE statement AST. */
use crate::{
    Expr, JoinTree, QualifiedName, ResultColumn, Select, Setting, TableFunctionArg,
    TableOrSubquery, With,
};

/** Override policy for identity columns in `INSERT`. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertOverriding {
    /** `OVERRIDING SYSTEM VALUE`: permit explicit values for `GENERATED ALWAYS AS IDENTITY`. */
    SystemValue,
    /** `OVERRIDING USER VALUE`: ignore supplied values for identity columns and generate from their sequence. */
    UserValue,
}

/** Conflict handling clause: `ON CONFLICT [(col, ...)] DO { NOTHING | UPDATE SET ... [WHERE ...] }`. */
#[derive(Debug, Clone, PartialEq)]
pub struct OnConflict {
    /** Optional explicit conflict target columns (`ON CONFLICT (a, b)`). Empty when omitted. */
    pub columns: Vec<String>,
    /** Action taken when an incoming row conflicts with an existing or earlier-batch row. */
    pub action: ConflictAction,
}

/** Action performed for a conflicting row in `INSERT ... ON CONFLICT`. */
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum ConflictAction {
    /** `DO NOTHING`: discard the conflicting row. */
    DoNothing,
    /** `DO UPDATE SET col = expr, ... [WHERE cond]`: update the existing conflicting row. */
    DoUpdate {
        assignments: Vec<(String, Expr)>,
        where_clause: Option<Expr>,
    },
}

/** Destination of an `INSERT` statement: either a table or a writable table function (`s3`/`r2`). */
#[derive(Debug, Clone, PartialEq)]
pub enum InsertTarget {
    /** Regular, temporary, or qualified table name (`INSERT INTO db.tbl ...`). */
    Table(QualifiedName),
    /** Writable external table function (`INSERT INTO FUNCTION s3(...) ...`). */
    Function {
        name: QualifiedName,
        args: Vec<TableFunctionArg>,
    },
}

impl InsertTarget {
    /** Return the target table name when this is a table insert, or `None` for function targets. */
    pub fn as_table(&self) -> Option<&QualifiedName> {
        match self {
            Self::Table(name) => Some(name),
            Self::Function { .. } => None,
        }
    }

    /** Whether this insert targets a table function (`INSERT INTO FUNCTION ...`). */
    pub fn is_function(&self) -> bool {
        matches!(self, Self::Function { .. })
    }
}

/** Append or upsert rows from `VALUES`, `DEFAULT VALUES`, a `SELECT`, or streaming `FORMAT`. */
#[derive(Debug, Clone, PartialEq)]
pub struct Insert {
    pub with: Option<With>,
    pub target: InsertTarget,
    pub columns: Option<Vec<String>>,
    pub overriding: Option<InsertOverriding>,
    pub source: InsertSource,
    /** Optional `ON CONFLICT` clause (mutually exclusive with `replace`). */
    pub on_conflict: Option<OnConflict>,
    /** `true` for `REPLACE [INTO] ...`: delete conflicting rows and insert replacements. */
    pub replace: bool,
    /** Optional `RETURNING` projection emitted for each inserted or updated row. */
    pub returning: Option<Vec<ResultColumn>>,
    /** Optional statement-scoped `SETTINGS` clause (`INSERT ... SETTINGS ...`). */
    pub settings: Vec<Setting>,
}

/** Source rows, preserving their expression types. */
#[derive(Debug, Clone, PartialEq)]
pub enum InsertSource {
    Values(Vec<Vec<Expr>>),
    /** `DEFAULT VALUES`: insert one row filled entirely from column defaults and identity generators. */
    DefaultValues,
    Select(Box<Select>),
    /** A SELECT whose trailing FORMAT supplies rows to its `input(...)` source. */
    SelectWithFormat(Box<Select>, String),
    /** A format name parsed by the client; execution receives the payload separately. */
    Format(String),
}

/** Update rows in a target table, optionally joined with `FROM` sources and returning rows. */
#[derive(Debug, Clone, PartialEq)]
pub struct Update {
    pub with: Option<With>,
    pub table: QualifiedName,
    pub alias: Option<String>,
    pub assignments: Vec<(String, Expr)>,
    pub from: Option<JoinTree>,
    pub selection: Option<Expr>,
    pub returning: Option<Vec<ResultColumn>>,
    pub settings: Vec<Setting>,
}

/** Delete rows from a target table, optionally joined with `USING` sources and returning rows. */
#[derive(Debug, Clone, PartialEq)]
pub struct Delete {
    pub with: Option<With>,
    pub table: QualifiedName,
    pub alias: Option<String>,
    pub using: Option<JoinTree>,
    pub where_clause: Option<Expr>,
    pub returning: Option<Vec<ResultColumn>>,
    pub settings: Vec<Setting>,
}

/**
 * `MERGE INTO target [[AS] alias] USING source ON cond WHEN ... [RETURNING ...] [SETTINGS ...]`.
 */
#[derive(Debug, Clone, PartialEq)]
pub struct Merge {
    pub with: Option<With>,
    pub target: QualifiedName,
    pub target_alias: Option<String>,
    pub source: TableOrSubquery,
    pub on: Expr,
    pub clauses: Vec<MergeClause>,
    pub returning: Option<Vec<ResultColumn>>,
    pub settings: Vec<Setting>,
}

/** Which match state activates one `WHEN` branch of a `MERGE` statement. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeMatchKind {
    /** `WHEN MATCHED` */
    Matched,
    /** `WHEN NOT MATCHED [BY TARGET]` */
    NotMatchedByTarget,
    /** `WHEN NOT MATCHED BY SOURCE` */
    NotMatchedBySource,
}

/** One `WHEN ... [AND cond] THEN action` branch of a `MERGE` statement. */
#[derive(Debug, Clone, PartialEq)]
pub struct MergeClause {
    pub match_kind: MergeMatchKind,
    pub condition: Option<Expr>,
    pub action: MergeAction,
}

/** Action executed by a matching [`MergeClause`]. */
#[derive(Debug, Clone, PartialEq)]
pub enum MergeAction {
    /** `UPDATE SET col = expr, ...` */
    Update(Vec<(String, Expr)>),
    /** `DELETE` */
    Delete,
    /** `INSERT [(cols)] [OVERRIDING {SYSTEM|USER} VALUE] { VALUES (expr, ...) | DEFAULT VALUES }` */
    Insert {
        columns: Option<Vec<String>>,
        overriding: Option<InsertOverriding>,
        /** `None` represents `DEFAULT VALUES`. */
        values: Option<Vec<Expr>>,
    },
    /** `DO NOTHING` */
    DoNothing,
}
