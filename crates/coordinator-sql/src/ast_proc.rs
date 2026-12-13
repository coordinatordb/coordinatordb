/*!
 * Procedural SQL AST: stored procedures (`CREATE PROCEDURE`, `CALL`), anonymous `DO`
 * blocks, local variable declarations, control flow (`IF`, `WHILE`, `LOOP`, `FOR`,
 * `EXIT`, `CONTINUE`, `RETURN`), `SELECT ... INTO`, `RAISE EXCEPTION`, and
 * `BEGIN ... EXCEPTION WHEN ... THEN ... END` blocks.
 */

use crate::ast_expr::Expr;
use crate::ast_select::Select;
use crate::ast_stmt::{QualifiedName, Statement};

/** Parameter passing direction of a stored procedure parameter. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcedureParamMode {
    /** Input-only parameter (default when no direction keyword is written). */
    In,
    /** Output-only parameter returned to the caller. */
    Out,
    /** Input/output parameter initialized from the caller and returned on exit. */
    InOut,
}

impl ProcedureParamMode {
    /** Canonical uppercase SQL keyword for this mode. */
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::In => "IN",
            Self::Out => "OUT",
            Self::InOut => "INOUT",
        }
    }
}

/** One parameter in `CREATE PROCEDURE name([IN|OUT|INOUT] p T [= default], ...)`. */
#[derive(Debug, Clone, PartialEq)]
pub struct ProcedureParam {
    /** Passing direction (`IN` by default). */
    pub mode: ProcedureParamMode,
    /** Parameter name in its declared case. */
    pub name: String,
    /** Declared SQL data type spelling (validated via `DataType::from_name`). */
    pub type_name: String,
    /** Optional default value expression (`= expr` or `DEFAULT expr`). */
    pub default: Option<Expr>,
}

/** Local variable declaration (`DECLARE name Type [= expr | := expr | DEFAULT expr];`). */
#[derive(Debug, Clone, PartialEq)]
pub struct ProcVarDecl {
    /** Variable name in its declared case. */
    pub name: String,
    /** Declared SQL data type spelling. */
    pub type_name: String,
    /** Optional initializer expression; defaults to `NULL` (if Nullable) or type default. */
    pub default: Option<Expr>,
}

/** One `WHEN cond1 [OR cond2 ...] THEN stmts` clause inside an `EXCEPTION` section. */
#[derive(Debug, Clone, PartialEq)]
pub struct ExceptionHandler {
    /**
     * Error condition names (e.g. `OTHERS`, `UNIQUE_VIOLATION`, `PROCEDURE_EXCEPTION`,
     * `DIVISION_BY_ZERO`, `NO_DATA_FOUND`, `TOO_MANY_ROWS`, or a numeric error code).
     */
    pub conditions: Vec<String>,
    /** Statements executed when this handler matches a raised error. */
    pub body: Vec<ProcStmt>,
}

/** A procedural `[DECLARE ...] BEGIN ... [EXCEPTION ...] END` block. */
#[derive(Debug, Clone, PartialEq)]
pub struct ProcBlock {
    /** Declarations written in a leading `DECLARE` section before `BEGIN`. */
    pub declarations: Vec<ProcVarDecl>,
    /** Ordered statements inside `BEGIN ... END`. */
    pub body: Vec<ProcStmt>,
    /** Optional `EXCEPTION WHEN ... THEN ...` handlers protecting `body` via MVCC `SAVEPOINT`. */
    pub exceptions: Vec<ExceptionHandler>,
}

/** One statement inside a stored procedure or anonymous `DO` block. */
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum ProcStmt {
    /** Inline `DECLARE name Type [= expr | := expr | DEFAULT expr]`. */
    Declare(ProcVarDecl),
    /** Variable assignment: `SET name = expr` or `name := expr`. */
    Assign {
        /** Target variable or parameter name. */
        name: String,
        /** Value expression evaluated in the current procedural scope. */
        value: Expr,
    },
    /** `SELECT ... INTO [STRICT] var1, var2, ...`. */
    SelectInto {
        /** The underlying SELECT query (without the `INTO` targets). */
        query: Box<Select>,
        /** Target variable names receiving the selected columns. */
        targets: Vec<String>,
        /** Whether `STRICT` requires exactly one returned row. */
        strict: bool,
    },
    /** `IF cond THEN ... [ELSIF cond THEN ...]* [ELSE ...] END IF`. */
    If {
        /** Ordered `(condition, statements)` pairs for `IF` and each `ELSIF`. */
        branches: Vec<(Expr, Vec<ProcStmt>)>,
        /** Optional `ELSE` statements (empty when omitted). */
        else_branch: Vec<ProcStmt>,
    },
    /** `[<<label>>] WHILE cond LOOP ... END LOOP [label]` (or `WHILE cond DO ... END WHILE`). */
    While {
        label: Option<String>,
        condition: Expr,
        body: Vec<ProcStmt>,
    },
    /** `[<<label>>] LOOP ... END LOOP [label]`. */
    Loop {
        label: Option<String>,
        body: Vec<ProcStmt>,
    },
    /** `[<<label>>] FOR var IN [REVERSE] start .. end [BY step] LOOP ... END LOOP [label]`. */
    ForRange {
        label: Option<String>,
        var: String,
        reverse: bool,
        start: Expr,
        end: Expr,
        step: Option<Expr>,
        body: Vec<ProcStmt>,
    },
    /** `[<<label>>] FOR rec IN (SELECT ...) LOOP ... END LOOP [label]`. */
    ForQuery {
        label: Option<String>,
        var: String,
        query: Box<Select>,
        body: Vec<ProcStmt>,
    },
    /** `EXIT [label] [WHEN cond]`. */
    Exit {
        label: Option<String>,
        when: Option<Expr>,
    },
    /** `CONTINUE [label] [WHEN cond]`. */
    Continue {
        label: Option<String>,
        when: Option<Expr>,
    },
    /** `RETURN`: exit the current stored procedure or `DO` block immediately. */
    Return,
    /** `RAISE EXCEPTION expr [, arg1, ...]`. */
    RaiseException {
        /** Message expression (or format template containing `%` placeholders when `args` is non-empty). */
        message: Expr,
        /** Optional format arguments substituted sequentially for `%` placeholders. */
        args: Vec<Expr>,
    },
    /** Nested `[DECLARE ...] BEGIN ... [EXCEPTION ...] END` block. */
    Block(Box<ProcBlock>),
    /** Nested `CALL [db.]name(arg1, ...)`. */
    Call(Box<CallStatement>),
    /** Any embedded SQL statement (`INSERT`, `UPDATE`, `DELETE`, `MERGE`, `SELECT`, DDL, etc.). */
    Sql(Box<Statement>),
}

/** `CREATE [OR REPLACE] PROCEDURE [IF NOT EXISTS] [db.]name [UUID '...'] (params...) AS body`. */
#[derive(Debug, Clone, PartialEq)]
pub struct CreateProcedure {
    /** Stable procedure UUID persisted in Atomic metadata. */
    pub uuid: Option<u128>,
    /** Whether `OR REPLACE` was specified. */
    pub or_replace: bool,
    /** Whether `IF NOT EXISTS` was specified. */
    pub if_not_exists: bool,
    /** Possibly database-qualified procedure name. */
    pub name: QualifiedName,
    /** Parameter list in declaration order. */
    pub params: Vec<ProcedureParam>,
    /** Root procedural block executed on `CALL`. */
    pub body: ProcBlock,
}

/** `CALL [db.]name([arg1, ...])`. */
#[derive(Debug, Clone, PartialEq)]
pub struct CallStatement {
    /** Possibly database-qualified procedure name. */
    pub name: QualifiedName,
    /** Argument expressions passed to the procedure. */
    pub args: Vec<Expr>,
}

/** `DO $$ [DECLARE ...] BEGIN ... END $$` or `DO [DECLARE ...] BEGIN ... END`. */
#[derive(Debug, Clone, PartialEq)]
pub struct DoStatement {
    /** Root procedural block executed immediately. */
    pub body: ProcBlock,
}
