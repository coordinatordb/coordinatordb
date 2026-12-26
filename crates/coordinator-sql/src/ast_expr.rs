/*!
 * Native SQL expression AST, including typed literals, scalar and aggregate calls,
 * subqueries, and window specifications. Binding resolves names and operator types.
 */

use coordinator_types::{DataType, IntervalKind, Value};

use crate::ast_select::{OrderingTerm, Select};
use crate::ast_stmt::QualifiedName;

/** A query bind parameter placeholder inside an expression. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryParam {
    /** 1-based positional placeholder: `$1`, `$2`, or `?` (numbered `1..N` in source order). */
    Positional(u32),
    /** Named placeholder (`:name`, `@name`), optionally typed (`{name:Type}`). */
    Named {
        name: String,
        type_name: Option<String>,
    },
}

/** A scalar SQL expression. */
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    /** A constant: number, string, blob, NULL, boolean, or a `CURRENT_*` value. */
    Literal(Literal),
    /** A bind parameter placeholder (`?`, `$1`, `:name`, `@name`, `{name:Type}`). */
    Param(QueryParam),
    /** The SQL `DEFAULT` placeholder in `INSERT ... VALUES (DEFAULT, ...)`. */
    Default,
    /**
     * A column reference, optionally qualified by table and schema (`None` when the
     * qualifier is absent). a double-quoted name (`"foo"`) is an
     * identifier like a backtick one, never a string.
     */
    Column {
        schema: Option<String>,
        table: Option<String>,
        name: String,
    },
    /** A prefix unary operator applied to an operand. */
    Unary { op: UnaryOp, expr: Box<Expr> },
    /** A binary operator applied to two operands. */
    Binary {
        op: BinaryOp,
        left: Box<Expr>,
        right: Box<Expr>,
    },
    /** A higher-order lambda: `x -> body` or `(x, y, ...) -> body`. */
    Lambda {
        parameters: Vec<String>,
        body: Box<Expr>,
    },
    /**
     * A function call, possibly aggregate (`DISTINCT`, `FILTER`, aggregate `ORDER BY`)
     * or window (`OVER`).
     */
    Function {
        /** The function name as written (original case). */
        name: String,
        /** Literal parameters before the argument list, as in `quantile(0.9)(x)`. */
        params: Vec<Literal>,
        /** Whether `DISTINCT` opened the argument list. */
        distinct: bool,
        /** The arguments. */
        args: FunctionArgs,
        /** `ORDER BY` terms inside the argument list or `WITHIN GROUP (ORDER BY ...)`. */
        order_by: Vec<OrderingTerm>,
        /** `true` when `order_by` was written via `WITHIN GROUP (ORDER BY ...)`. */
        within_group: bool,
        /** Optional `IGNORE NULLS` or `RESPECT NULLS` modifier on window navigation calls. */
        null_treatment: Option<NullTreatment>,
        /** The `FILTER (WHERE expr)` condition, if any. */
        filter: Option<Box<Expr>>,
        /** The `OVER` clause; `Some` makes the call a window function. */
        over: Option<OverClause>,
    },
    /**
     * `CAST(expr AS type-name)`, `CAST(expr, 'type-name')`, or `expr::type-name`.
     * `type_name` is rebuilt from tokens the same way as
     * [`ColumnDef::type_name`](crate::ColumnDef::type_name), or is the string's text
     * in the `CAST(expr, 'type-name')` form.
     *
     * `::` applied to a literal casts the literal's source text:
     * `-1::UInt8` is `CAST('-1' AS UInt8)` and `[1, 2]::Array(UInt8)` is
     * `CAST('[1, 2]' AS Array(UInt8))`, so the text is read as the target type rather
     * than converted from the literal's own type.
     */
    Cast { expr: Box<Expr>, type_name: String },
    /** A LIKE or regular-expression match, with an optional escape expression. */
    Like {
        negated: bool,
        kind: LikeKind,
        lhs: Box<Expr>,
        rhs: Box<Expr>,
        escape: Option<Box<Expr>>,
    },
    /** `expr [NOT] BETWEEN low AND high`. */
    Between {
        negated: bool,
        expr: Box<Expr>,
        low: Box<Expr>,
        high: Box<Expr>,
    },
    /** `expr [NOT] IN (...)`. */
    In {
        negated: bool,
        expr: Box<Expr>,
        rhs: InRhs,
    },
    /**
     * `[NOT] EXISTS (select)`. The parser always sets `negated` to `false`:
     * `NOT EXISTS (...)` parses as a [`UnaryOp::Not`] around this node.
     */
    Exists { negated: bool, select: Box<Select> },
    /** A scalar subquery `(SELECT ...)`. */
    Subquery(Box<Select>),
    /**
     * `CASE [operand] WHEN ... THEN ... [ELSE ...] END`. `whens` holds the
     * `(WHEN, THEN)` pairs in order and is never empty.
     */
    Case {
        operand: Option<Box<Expr>>,
        whens: Vec<(Expr, Expr)>,
        else_expr: Option<Box<Expr>>,
    },
    /** `expr IS NULL`. */
    IsNull(Box<Expr>),
    /** `expr IS NOT NULL`. */
    NotNull(Box<Expr>),
    /**
     * A tuple in parentheses: `(a, b, c)`, the one-element `(a,)`, or the empty `()`.
     * A tuple of two or more elements is also a row value. A single parenthesized
     * expression without a trailing comma, `(a)`, parses as `a` itself.
     */
    Parenthesized(Vec<Expr>),
    /** An array literal `[a, b, c]`, possibly empty. */
    Array(Vec<Expr>),
    /** `expr[index]`: an element of an array or the value of a map's key. */
    Subscript { expr: Box<Expr>, index: Box<Expr> },
    /**
     * A step after a dot into the value of `expr`: a tuple element, a subcolumn, or a
     * JSON path. A dotted chain of one to three names is an [`Expr::Column`]; each
     * further step, and every step after anything that is not a name (`f(x).1`,
     * `a[1].b`, `t.1.2`), is an `Element` around what precedes it, so `a.b.c.d` is
     * the step `.d` into the column `a.b.c`.
     */
    Element { expr: Box<Expr>, step: ElementStep },
    /**
     * `INTERVAL expr unit`, and each part of `INTERVAL 'n unit'`: `expr` units of time
     * as an interval value.
     */
    Interval { expr: Box<Expr>, unit: IntervalKind },
}

/** One step of an [`Expr::Element`]. */
#[derive(Debug, Clone, PartialEq)]
pub enum ElementStep {
    /**
     * `.name`: an element of a named tuple, a subcolumn such as `.null` or `.keys`, or
     * one part of a JSON path.
     */
    Name(String),
    /** `.N`: the tuple element at position `N`, counting from 1. */
    Index(u64),
    /** `.:T`: the values of type `T` at a JSON path, `T` as written. */
    Typed(String),
    /** `.^name`: the JSON sub-object at the path part `name`. */
    SubObject(String),
}

impl Drop for Expr {
    /**
     * Tear the expression down iteratively instead of via the compiler-derived
     * recursion.
     *
     * The parser folds left-associative operators in a *loop* (`a + a + a + …`),
     * so an `Expr::Binary` chain — and, composed through subqueries, the other
     * recursive variants — can grow far taller than the parse-recursion depth
     * guard bounds. A derived recursive `Drop` of such a chain would overflow the
     * native stack (a SIGSEGV/SIGABRT, not a recoverable `Error`). Instead, move
     * each node's owned child `Expr`s onto an explicit worklist (leaving a trivial
     * `NULL` behind) and drop them one at a time, so teardown uses O(1) call-stack
     * depth for any tree height. Subquery bodies (`Box<Select>`) are left to
     * `Select`'s own drop, bounded by the parser's nesting-depth guard.
     */
    fn drop(&mut self) {
        let mut stack: Vec<Expr> = Vec::new();
        take_expr_children(self, &mut stack);
        while let Some(mut e) = stack.pop() {
            take_expr_children(&mut e, &mut stack);
        }
    }
}

impl Expr {
    /**
     * Whether this node owns any child `Expr` worth moving onto the teardown
     * worklist. The trivial leaves (and the `NULL` left behind by
     * [`take_expr_children`]) own none, so skipping them keeps a re-entrant drop
     * of an already-emptied node from allocating a worklist at all.
     */
    fn has_expr_children(&self) -> bool {
        !matches!(
            self,
            Expr::Literal(_)
                | Expr::Param(_)
                | Expr::Default
                | Expr::Column { .. }
                | Expr::Exists { .. }
                | Expr::Subquery(_)
        )
    }
}

/**
 * Move every owned child `Expr` of `e` onto `out`, replacing each in place with a
 * trivial `NULL`. Exhaustive on purpose: adding a recursive `Expr` variant without
 * handling it here is a compile error, so the iterative teardown can't silently
 * fall back to recursion for a new shape.
 */
fn take_expr_children(e: &mut Expr, out: &mut Vec<Expr>) {
    /** Move one boxed child onto `out` (if it has children), leaving `NULL`. */
    fn take(slot: &mut Box<Expr>, out: &mut Vec<Expr>) {
        let child = std::mem::replace(slot.as_mut(), Expr::Literal(Literal::Null));
        if child.has_expr_children() {
            out.push(child);
        }
    }
    /** `take` for an optional child. */
    fn take_opt(slot: &mut Option<Box<Expr>>, out: &mut Vec<Expr>) {
        if let Some(b) = slot.as_mut() {
            take(b, out);
        }
    }
    /** Drain a child list onto `out`, skipping leaves (they drop here). */
    fn take_vec(v: &mut Vec<Expr>, out: &mut Vec<Expr>) {
        for child in std::mem::take(v) {
            if child.has_expr_children() {
                out.push(child);
            }
        }
    }
    match e {
        // Leaves and cross-type children: `Exists`/`Subquery` hold only a
        // `Box<Select>`, which drops via `Select` (nesting-bounded), not here.
        Expr::Literal(_)
        | Expr::Param(_)
        | Expr::Default
        | Expr::Column { .. }
        | Expr::Exists { .. }
        | Expr::Subquery(_) => {}
        Expr::Unary { expr, .. } => take(expr, out),
        Expr::Lambda { body, .. } => take(body, out),
        Expr::Binary { left, right, .. } => {
            take(left, out);
            take(right, out);
        }
        Expr::Function {
            args,
            order_by,
            filter,
            ..
        } => {
            if let FunctionArgs::List(v) = args {
                take_vec(v, out);
            }
            for term in std::mem::take(order_by) {
                if term.expr.has_expr_children() {
                    out.push(term.expr);
                }
                if let Some(fill) = term.with_fill {
                    for expr in [fill.from, fill.to, fill.step, fill.staleness]
                        .into_iter()
                        .flatten()
                    {
                        if expr.has_expr_children() {
                            out.push(expr);
                        }
                    }
                }
            }
            take_opt(filter, out);
        }
        Expr::Cast { expr, .. } | Expr::Element { expr, .. } | Expr::Interval { expr, .. } => {
            take(expr, out)
        }
        Expr::Subscript { expr, index } => {
            take(expr, out);
            take(index, out);
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            take(lhs, out);
            take(rhs, out);
            take_opt(escape, out);
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            take(expr, out);
            take(low, out);
            take(high, out);
        }
        Expr::In { expr, rhs, .. } => {
            take(expr, out);
            match rhs {
                InRhs::List(v) | InRhs::Table { args: v, .. } => take_vec(v, out),
                InRhs::Select(_) => {}
            }
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            take_opt(operand, out);
            for (w, t) in std::mem::take(whens) {
                if w.has_expr_children() {
                    out.push(w);
                }
                if t.has_expr_children() {
                    out.push(t);
                }
            }
            take_opt(else_expr, out);
        }
        Expr::IsNull(e) | Expr::NotNull(e) => take(e, out),
        Expr::Parenthesized(v) | Expr::Array(v) => take_vec(v, out),
    }
}

/** A literal constant value. */
#[derive(Debug, Clone, PartialEq)]
pub enum Literal {
    /** `NULL`. */
    Null,
    /** A numeric literal, with a `-` written right before it folded in. */
    Number(NumberLiteral),
    /** A string literal, decoded (`''` collapsed to `'`). */
    Text(String),
    /** A blob literal `x'...'`, decoded to raw bytes. */
    Blob(Vec<u8>),
    /** `CURRENT_DATE` */
    CurrentDate,
    /** `CURRENT_TIMESTAMP` */
    CurrentTimestamp,
    /** The Boolean literal `TRUE`. */
    True,
    /** `FALSE` (value 0). */
    False,
}

impl Literal {
    /**
     * The numeric literal of the unsigned integer `value`, as if written in decimal.
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::{Literal, NumberValue};
     *
     * let Literal::Number(one) = Literal::number(1) else { unreachable!() };
     * assert_eq!((one.text.as_str(), one.value), ("1", NumberValue::UInt64(1)));
     * ```
     */
    pub fn number(value: u64) -> Literal {
        Literal::Number(NumberLiteral {
            text: value.to_string(),
            value: NumberValue::UInt64(value),
        })
    }

    /**
     * The literal's type, as the engine types a literal: an integer takes the smallest
     * of `UInt8`, `UInt16`, `UInt32`, `UInt64` that holds it (`Int8` to `Int64` when
     * negative), any other number `Float64`; a string or a blob is a `String`, `TRUE` and
     * `FALSE` a `Bool`, `NULL` a `Nullable(Nothing)`; `CURRENT_DATE` and
     * `CURRENT_TIMESTAMP` are a `Date` and a `DateTime`.
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::Literal;
     *
     * assert_eq!(Literal::number(255).data_type().to_string(), "UInt8");
     * assert_eq!(Literal::number(256).data_type().to_string(), "UInt16");
     * assert_eq!(Literal::Null.data_type().to_string(), "Nullable(Nothing)");
     * ```
     */
    pub fn data_type(&self) -> DataType {
        match self {
            Literal::Null => DataType::Nothing.make_nullable(),
            Literal::Number(n) => n.value.data_type(),
            Literal::Text(_) | Literal::Blob(_) => DataType::String,
            Literal::True | Literal::False => DataType::Bool,
            Literal::CurrentDate => DataType::Date,
            Literal::CurrentTimestamp => DataType::DateTime(None),
        }
    }

    /**
     * The literal's value, a value of [`Literal::data_type`]; `None` for `CURRENT_DATE`,
     * and `CURRENT_TIMESTAMP`, whose value is the statement's clock.
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::Literal;
     * use coordinator_types::Value;
     *
     * assert_eq!(Literal::number(7).constant_value(), Some(Value::UInt64(7)));
     * assert_eq!(Literal::True.constant_value(), Some(Value::UInt64(1)));
     * assert_eq!(Literal::Text("a".into()).constant_value(), Some(Value::string("a")));
     * assert_eq!(Literal::CurrentDate.constant_value(), None);
     * ```
     */
    pub fn constant_value(&self) -> Option<Value> {
        Some(match self {
            Literal::Null => Value::Null,
            Literal::Number(n) => n.value.to_value(),
            Literal::Text(s) => Value::string(s),
            Literal::Blob(b) => Value::string(b),
            Literal::True => Value::UInt64(1),
            Literal::False => Value::UInt64(0),
            Literal::CurrentDate | Literal::CurrentTimestamp => return None,
        })
    }

    /**
     * The literal as SQL writes it, so that it parses back to the same literal: a number
     * as its source text, a string quoted with each `'` doubled, a blob as `x'...'` in
     * uppercase hexadecimal, and the keywords in uppercase but `true` and `false`.
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::Literal;
     *
     * assert_eq!(Literal::number(42).sql(), "42");
     * assert_eq!(Literal::Text("it's".into()).sql(), "'it''s'");
     * assert_eq!(Literal::Blob(vec![0xAB, 1]).sql(), "x'AB01'");
     * assert_eq!(Literal::Null.sql(), "NULL");
     * assert_eq!(Literal::True.sql(), "true");
     * ```
     */
    pub fn sql(&self) -> String {
        match self {
            Literal::Null => "NULL".to_string(),
            Literal::Number(n) => n.text.clone(),
            Literal::Text(text) => {
                let mut out = String::with_capacity(text.len() + 2);
                out.push('\'');
                for ch in text.chars() {
                    match ch {
                        '\'' => out.push_str("''"),
                        '\\' => out.push_str("\\\\"),
                        '\0' => out.push_str("\\0"),
                        '\n' => out.push_str("\\n"),
                        '\r' => out.push_str("\\r"),
                        '\t' => out.push_str("\\t"),
                        _ => out.push(ch),
                    }
                }
                out.push('\'');
                out
            }
            Literal::Blob(bytes) => format!(
                "x'{}'",
                bytes.iter().map(|b| format!("{b:02X}")).collect::<String>()
            ),
            Literal::CurrentDate => "CURRENT_DATE".to_string(),
            Literal::CurrentTimestamp => "CURRENT_TIMESTAMP".to_string(),
            Literal::True => "true".to_string(),
            Literal::False => "false".to_string(),
        }
    }
}

/**
 * A numeric literal: its text as written and its value.
 *
 * A `-` written right before the number is part of the literal:
 * `-1` and `- 1` are the literal `-1`, while `-(1)` and `- -1` negate a literal.
 */
#[derive(Debug, Clone, PartialEq)]
pub struct NumberLiteral {
    /**
     * The number's source text, `_` separators included, after a `-` if one was
     * folded in: `-1`, `0x1F`, `1_000`, `2.5e-3`. Whitespace and comments between the
     * sign and the number are not kept.
     */
    pub text: String,
    /** The number's value. */
    pub value: NumberValue,
}

impl NumberLiteral {
    /** Whether a `-` was folded into the literal (`-0` included). */
    pub fn is_negative(&self) -> bool {
        self.text.starts_with('-')
    }
}

/**
 * The value of a numeric literal: the first of `UInt64`, `Int64`, and `Float64` that
 * holds it, as the engine reads a number literal.
 *
 * An integer without a sign is `UInt64` up to `u64::MAX`, and a negative one is
 * `Int64` down to `i64::MIN`; `-0` is `UInt64(0)`. Any other number, one with a
 * fraction or an exponent or an integer beyond those ranges, is the nearest
 * `Float64`. A token never holds `Int64`: the sign is a separate token until the
 * parser folds it in.
 */
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum NumberValue {
    /** A non-negative integer. */
    UInt64(u64),
    /** A negative integer. */
    Int64(i64),
    /** A number with a fraction or an exponent, or an integer out of range. */
    Float64(f64),
}

impl NumberValue {
    /**
     * The value with its sign flipped, by the rules above: `UInt64(0)` stays itself, a
     * magnitude up to 2^63 becomes `Int64`, a larger one `Float64`, and an `Int64`
     * becomes the `UInt64` of its magnitude.
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::NumberValue;
     *
     * assert_eq!(NumberValue::UInt64(1 << 63).negated(), NumberValue::Int64(i64::MIN));
     * assert_eq!(NumberValue::UInt64((1 << 63) + 1).negated(), NumberValue::Float64(-9223372036854775809.0));
     * assert_eq!(NumberValue::UInt64(0).negated(), NumberValue::UInt64(0));
     * ```
     */
    pub fn negated(self) -> NumberValue {
        match self {
            NumberValue::UInt64(0) => NumberValue::UInt64(0),
            NumberValue::UInt64(v) if v <= 1 << 63 => {
                NumberValue::Int64(0i64.wrapping_sub_unsigned(v))
            }
            NumberValue::UInt64(v) => NumberValue::Float64(-(v as f64)),
            NumberValue::Int64(v) => NumberValue::UInt64(v.unsigned_abs()),
            NumberValue::Float64(v) => NumberValue::Float64(-v),
        }
    }

    /**
     * The value as a [`Value`] of the literal's type: the `UInt64`, `Int64`, or `Float64`
     * representation, which every narrower type of the same kind shares (the type
     * itself is [`NumberValue::data_type`]).
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::NumberValue;
     * use coordinator_types::Value;
     *
     * assert_eq!(NumberValue::UInt64(300).to_value(), Value::UInt64(300));
     * assert_eq!(NumberValue::Int64(-1).to_value(), Value::Int64(-1));
     * assert_eq!(NumberValue::Float64(1.5).to_value(), Value::Float64(1.5));
     * ```
     */
    pub fn to_value(self) -> Value {
        match self {
            NumberValue::UInt64(v) => Value::UInt64(v),
            NumberValue::Int64(v) => Value::Int64(v),
            NumberValue::Float64(v) => Value::Float64(v),
        }
    }

    /**
     * The type of a literal of this value: the smallest of `UInt8` to `UInt64` (`Int8`
     * to `Int64` for a negative integer) that holds it, `Float64` for any other number.
     *
     * # Examples
     *
     * ```
     * use coordinator_sql::NumberValue;
     *
     * assert_eq!(NumberValue::UInt64(65_536).data_type().to_string(), "UInt32");
     * assert_eq!(NumberValue::Int64(-129).data_type().to_string(), "Int16");
     * assert_eq!(NumberValue::Float64(1.5).data_type().to_string(), "Float64");
     * ```
     */
    pub fn data_type(self) -> DataType {
        match self {
            NumberValue::UInt64(v) if v <= u64::from(u8::MAX) => DataType::UInt8,
            NumberValue::UInt64(v) if v <= u64::from(u16::MAX) => DataType::UInt16,
            NumberValue::UInt64(v) if v <= u64::from(u32::MAX) => DataType::UInt32,
            NumberValue::UInt64(_) => DataType::UInt64,
            NumberValue::Int64(v) if v >= i64::from(i8::MIN) => DataType::Int8,
            NumberValue::Int64(v) if v >= i64::from(i16::MIN) => DataType::Int16,
            NumberValue::Int64(v) if v >= i64::from(i32::MIN) => DataType::Int32,
            NumberValue::Int64(_) => DataType::Int64,
            NumberValue::Float64(_) => DataType::Float64,
        }
    }
}

/** A prefix unary operator. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    /** `-expr` */
    Negative,
    /** `+expr`, a unary numeric identity */
    Positive,
    /** `NOT expr` */
    Not,
    /** `~expr`, bitwise NOT */
    BitNot,
}

/** A binary operator. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOp {
    /** `||` */
    Concat,
    /** `*` */
    Mul,
    /** `/` */
    Div,
    /** `//`, truncating integer division */
    IntDiv,
    /** `%` */
    Mod,
    /** `^` / `**`, exponentiation */
    Pow,
    /** `+` */
    Add,
    /** `-` */
    Sub,
    /** `<<` */
    Shl,
    /** `>>` */
    Shr,
    /** `&` */
    BitAnd,
    /** `|` */
    BitOr,
    /** `<` */
    Lt,
    /** `<=` */
    Le,
    /** `>` */
    Gt,
    /** `>=` */
    Ge,
    /** `=` / `==` */
    Eq,
    /** `!=` / `<>` */
    Ne,
    /** `IS NOT DISTINCT FROM` / `<=>` — NULL-safe equality; also Boolean IS tests. */
    Is,
    /** `IS DISTINCT FROM` — NULL-safe inequality; also negated Boolean IS tests. */
    IsNot,
    /** `AND` */
    And,
    /** `OR` */
    Or,
}

/** The argument list of a function call. */
#[derive(Debug, Clone, PartialEq)]
pub enum FunctionArgs {
    /**
     * `f(a, b, c)` — one or more explicit arguments. The parser never builds an
     * empty list: `f()` is [`FunctionArgs::Empty`].
     */
    List(Vec<Expr>),
    /** `f(*)` — e.g. `count(*)`. */
    Star,
    /** `f()` — no arguments. */
    Empty,
}

/** The pattern operator family in a `LIKE`-style expression. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LikeKind {
    /** `LIKE`. */
    Like,
    /** `REGEXP`. */
    Regexp,
}

/** The right-hand side of an `IN` expression. */
#[derive(Debug, Clone, PartialEq)]
pub enum InRhs {
    /** `IN (a, b, c)` — an explicit value list (empty list allowed: `IN ()`). */
    List(Vec<Expr>),
    /** `IN (SELECT ...)`. */
    Select(Box<Select>),
    /**
     * `IN table` / `IN schema.table` / `IN table(args)` — a table or table-valued
     * function reference. Table-function arguments are carried in `args`.
     */
    Table {
        name: QualifiedName,
        args: Vec<Expr>,
    },
}

/** The `OVER` clause of a window function: either a named window or an inline spec. */
#[derive(Debug, Clone, PartialEq)]
pub enum OverClause {
    /** `OVER window-name`. */
    WindowName(String),
    /** `OVER (window-defn)`. */
    Spec(WindowSpec),
}

/**
 * A window definition (`PARTITION BY`, `ORDER BY`, frame). Also used by the
 * `WINDOW` clause of a `SELECT`.
 */
#[derive(Debug, Clone, PartialEq, Default)]
pub struct WindowSpec {
    /** A base window name this spec extends (`OVER (base PARTITION BY ...)`). */
    pub base: Option<String>,
    /** The `PARTITION BY` terms; empty when absent. */
    pub partition_by: Vec<Expr>,
    /** The `ORDER BY` terms; empty when absent. */
    pub order_by: Vec<OrderingTerm>,
    /** The explicit frame; `None` means the default frame. */
    pub frame: Option<WindowFrame>,
}

/** How a window navigation function handles NULL values. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NullTreatment {
    /** `IGNORE NULLS`: skip NULL values when navigating or selecting from the frame. */
    IgnoreNulls,
    /** `RESPECT NULLS`: include NULL values normally. */
    RespectNulls,
}

/** A window frame specification. */
#[derive(Debug, Clone, PartialEq)]
pub struct WindowFrame {
    /** `RANGE`, `ROWS`, or `GROUPS`. */
    pub units: FrameUnits,
    /** The start bound (the only bound in the short, non-`BETWEEN` form). */
    pub start: FrameBound,
    /** `None` for the implicit `AND CURRENT ROW` short form. */
    pub end: Option<FrameBound>,
    /** Optional `EXCLUDE {CURRENT ROW | GROUP | TIES | NO OTHERS}` clause. */
    pub exclude: Option<FrameExclude>,
}

/** Which rows to exclude from an otherwise-bounded window frame. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameExclude {
    /** `EXCLUDE CURRENT ROW`: omit the current row from the frame. */
    CurrentRow,
    /** `EXCLUDE GROUP`: omit the current row and all its `ORDER BY` peers. */
    Group,
    /** `EXCLUDE TIES`: omit the current row's `ORDER BY` peers while keeping the current row. */
    Ties,
    /** `EXCLUDE NO OTHERS`: omit nothing (the SQL default). */
    NoOthers,
}

/** The unit a window frame counts in. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameUnits {
    /** `RANGE`: offsets measured in `ORDER BY` key values. */
    Range,
    /** `ROWS`: offsets measured in rows. */
    Rows,
    /** `GROUPS`: offsets measured in peer groups. */
    Groups,
}

/** One bound of a window frame. */
#[derive(Debug, Clone, PartialEq)]
pub enum FrameBound {
    /** `UNBOUNDED PRECEDING`. */
    UnboundedPreceding,
    /** `expr PRECEDING`. */
    Preceding(Box<Expr>),
    /** `CURRENT ROW`. */
    CurrentRow,
    /** `expr FOLLOWING`. */
    Following(Box<Expr>),
    /** `UNBOUNDED FOLLOWING`. */
    UnboundedFollowing,
}
