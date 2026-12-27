/*!
 * Operator lowering: the arithmetic, bitwise, comparison, and logical operators,
 * `BETWEEN`, `IN`, `CASE` and the conditional functions, `LIKE`/`REGEXP`, `CAST`, and the
 * composite literals and accessors (tuples, arrays, `x[i]`, `t.1`, `INTERVAL`).
 *
 * Every operator is planned for its operand types here, once: the kernel source in
 * `coordinator-types` checks the types (an incompatible pair is an error when the
 * statement is planned), gives the result type, and the planned kernel
 * goes into the IR. A branch of a conditional is converted to the conditional's result
 * type, so the evaluator only ever moves values.
 *
 * Two the engine rules shape the comparisons:
 *
 * * A constant string compared with a value of another type (`d = '2024-01-01'`,
 *   `n < '10'`) is read as a value of that type when the statement is planned. A string
 *   that is no value of the type is `TYPE_MISMATCH`; an integer out of the type's range
 *   is a value no row equals, which folds the comparison to a constant (`=` false, `!=`
 *   true, the orderings false), NULL for a NULL row. In an `IN` list such an element is
 *   skipped.
 * * Tuples are values (`(a, b) = (1, 2)`, `(a, b) IN ((1, 2), (3, 4))`), compared by the
 *   tuple comparison kernels; a row value is no special form.
 *
 * A constant operator over constants the planner knows is folded to its value, as
 * The engine folds constant expressions. One whose evaluation fails (`1 % 0`) is left to
 * the executor, which raises the error where the expression is evaluated, so a branch that
 * a constant condition skips (`if(0, 1 % 0, 1)`) raises none.
 */

use std::cmp::Ordering;
use std::sync::Arc;

use coordinator_expr::{CaseWhen, EvalExpr, InSet, LikeKind, ScalarFunction};
use coordinator_sql::{
    BinaryOp, Distinct, Expr, InRhs, JoinTree, LikeKind as SqlLikeKind, QualifiedName,
    ResultColumn, Select, SelectBody, SelectCore, TableOrSubquery, UnaryOp as SqlUnaryOp,
};
use coordinator_types::{
    ArgType, ArithSource, ArithmeticOp, CastMode, Caster, Collation, CompareCollation,
    CompareSource, ComparisonOp, ConditionalOp, DataType, Error, ErrorCode, IntervalKind,
    LikeSource, LogicSource, LogicalOp, NullOrder, Result, SupertypeMode, UnaryOp, UnarySource,
    Value, and3, compare_values, conditional_result_type, in_result_type, least_supertype,
    logical_result_type, or3, read_text_constant, read_text_or_null, truth, truth_value,
};

use coordinator_functions::FunctionRegistry;

use crate::bind::expr::{bind_typed, call_function};
use crate::bind::fold::{constant_failed, in_skipped_branch};
use crate::bind::scope::Scope;
use crate::bind::typed::{Bound, all_constant, exprs};
use crate::compile::select::{compile_row_subquery, compile_value_subquery, set_in_subquery_key};
use crate::plan_ctx::PlanCtx;

// ---------------------------------------------------------------------------
// Unary, arithmetic, and logical operators
// ---------------------------------------------------------------------------

/**
 * Lower a prefix operator: `-x` (`negate`), `~x` (`bit_not`), `NOT x` (`not`), and
 * `+x`, which is `x` itself.
 *
 * # Errors
 *
 * The operand's binding errors; `ILLEGAL_TYPE_OF_ARGUMENT` when the operator does not
 * take the operand's type.
 */
pub(crate) fn bind_unary(
    scope: &Scope,
    ctx: &mut PlanCtx,
    op: SqlUnaryOp,
    operand: &Expr,
) -> Result<Bound> {
    let operand = bind_typed(scope, ctx, operand)?;
    match op {
        SqlUnaryOp::Positive => Ok(operand),
        SqlUnaryOp::Negative => unary(UnaryOp::Negate, operand),
        SqlUnaryOp::BitNot => unary(UnaryOp::BitNot, operand),
        SqlUnaryOp::Not => logic_not(operand),
    }
}

/**
 * The unary arithmetic operator `op` over `operand`, folded when its value is known.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when `op` does not take the operand's type; the operator's
 * error for a known value it fails on ([`constant_failed`]).
 */
fn unary(op: UnaryOp, operand: Bound) -> Result<Bound> {
    let call = UnarySource::dispatch(op, operand.arg())?;
    let ty = call.result_type().clone();
    if let Some(v) = &operand.value {
        match call.apply(v) {
            Ok(folded) => return Ok(Bound::known(folded, ty)),
            Err(e) => constant_failed(e)?,
        }
    }
    let expr = EvalExpr::Unary {
        op,
        call: Arc::new(call),
        operand: Box::new(operand.expr),
    };
    Ok(Bound::with_constness(expr, ty, operand.constant))
}

/**
 * `NOT operand`, folded when the operand's value is known.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for an operand that is no truth value (a string, a date);
 * the operator's error for a known value it fails on ([`constant_failed`]).
 */
fn logic_not(operand: Bound) -> Result<Bound> {
    let call = LogicSource::dispatch(LogicalOp::Not, &[operand.arg()])?;
    let ty = call.result_type().clone();
    if let Some(v) = &operand.value {
        match call.apply(std::slice::from_ref(v)) {
            Ok(folded) => return Ok(Bound::known(folded, ty)),
            Err(e) => constant_failed(e)?,
        }
    }
    let constant = operand.constant;
    let expr = EvalExpr::Logic {
        op: LogicalOp::Not,
        call: Arc::new(call),
        args: vec![operand.expr],
    };
    Ok(Bound::with_constness(expr, ty, constant))
}

/**
 * Lower a binary operator: arithmetic and bitwise operators by their kernels, the
 * comparisons under the operands' collation, `AND`/`OR` with short-circuiting, `||` as
 * The engine's `concat`, and the JSON `->`/`->>` as their functions.
 *
 * # Errors
 *
 * The operands' binding errors, and the type errors of the operator: `ILLEGAL_TYPE_OF_
 * ARGUMENT`, `NO_COMMON_TYPE`, `TYPE_MISMATCH` (a string that is no value of the type it
 * is compared with), ... .
 */
pub(crate) fn bind_binary(
    scope: &Scope,
    ctx: &mut PlanCtx,
    op: BinaryOp,
    left: &Expr,
    right: &Expr,
) -> Result<Bound> {
    use BinaryOp::*;
    // The comparison's collation reads only the AST, before the operands are bound.
    let collation: Option<CompareCollation> = match op {
        Lt | Le | Gt | Ge | Eq | Ne | Is | IsNot => {
            Some(crate::bind::scope::compare_collation(scope, left, right)?)
        }
        _ => None,
    };
    let l = bind_typed(scope, ctx, left)?;
    let r = bind_typed(scope, ctx, right)?;
    match op {
        Add | Sub | Mul | Div | IntDiv | Mod | BitAnd | BitOr | Shl | Shr => {
            arithmetic(arithmetic_op(op), l, r)
        }
        Pow => call_function(scope, ctx, "pow", vec![l, r], Collation::Binary),
        Concat => call_function(scope, ctx, "concat", vec![l, r], Collation::Binary),
        Lt | Le | Gt | Ge | Eq | Ne => compare(
            comparison_op(op),
            false,
            collation.unwrap_or_default(),
            l,
            r,
        ),
        // `IS` / `IS NOT` are the engine's `isNotDistinctFrom` / `isDistinctFrom`.
        Is => compare(
            ComparisonOp::Equals,
            true,
            collation.unwrap_or_default(),
            l,
            r,
        ),
        IsNot => compare(
            ComparisonOp::NotEquals,
            true,
            collation.unwrap_or_default(),
            l,
            r,
        ),
        And => logic(LogicalOp::And, l, r),
        Or => logic(LogicalOp::Or, l, r),
    }
}

/**
 * The arithmetic or bitwise operator `op` over `l` and `r`, folded when both values are
 * known.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when `op` does not take the operand types; the operator's
 * error for known values it fails on ([`constant_failed`]): `1 % 0` is
 * `ILLEGAL_DIVISION`.
 */
fn arithmetic(op: ArithmeticOp, l: Bound, r: Bound) -> Result<Bound> {
    let call = ArithSource::dispatch(op, l.arg(), r.arg())?;
    let ty = call.result_type().clone();
    if let (Some(a), Some(b)) = (&l.value, &r.value) {
        match call.apply(&[a.clone(), b.clone()]) {
            Ok(folded) => return Ok(Bound::known(folded, ty)),
            Err(e) => constant_failed(e)?,
        }
    }
    let constant = l.constant && r.constant;
    let expr = EvalExpr::Arith {
        op,
        call: Arc::new(call),
        left: Box::new(l.expr),
        right: Box::new(r.expr),
    };
    Ok(Bound::with_constness(expr, ty, constant))
}

/**
 * `l AND r` / `l OR r` in three-valued logic, short-circuiting, folded when both values
 * are known.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for an operand that is no truth value.
 */
fn logic(op: LogicalOp, l: Bound, r: Bound) -> Result<Bound> {
    let ty = logical_result_type(op, &[l.arg(), r.arg()])?;
    if let (Some(a), Some(b)) = (&l.value, &r.value) {
        let combine = if op == LogicalOp::And { and3 } else { or3 };
        return Ok(Bound::known(truth_value(combine(truth(a), truth(b))), ty));
    }
    let constant = l.constant && r.constant;
    if op == LogicalOp::Or
        && let Some(range) = outside_unsigned_range(&l.expr, &r.expr)
    {
        return Ok(Bound::with_constness(range, ty, constant));
    }
    let (l, r) = (Box::new(l.expr), Box::new(r.expr));
    let expr = if op == LogicalOp::And {
        EvalExpr::And(l, r)
    } else {
        EvalExpr::Or(l, r)
    };
    Ok(Bound::with_constness(expr, ty, constant))
}

/** Evaluate a repeated unsigned function once when two comparisons select
 * values outside an interval. Leave bare columns available for index analysis. */
fn outside_unsigned_range(left: &EvalExpr, right: &EvalExpr) -> Option<EvalExpr> {
    fn endpoint(expr: &EvalExpr) -> Option<(&EvalExpr, &DataType, bool, u64)> {
        let EvalExpr::Compare {
            op,
            null_safe: false,
            call,
            left,
            right,
        } = expr
        else {
            return None;
        };
        let subject = left.as_ref();
        let EvalExpr::Literal(Value::UInt64(bound)) = right.as_ref() else {
            return None;
        };
        let [ty, literal_type] = call.arg_types() else {
            return None;
        };
        if !matches!(subject, EvalExpr::Func { .. })
            || !matches!(
                ty,
                DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
            )
            || !literal_type.is_integer()
        {
            return None;
        }
        // Return the inclusive endpoint of the interval excluded by the OR.
        let (lower, value) = match op {
            ComparisonOp::Less => (true, *bound),
            ComparisonOp::LessOrEquals => (true, bound.checked_add(1)?),
            ComparisonOp::Greater => (false, *bound),
            ComparisonOp::GreaterOrEquals => (false, bound.checked_sub(1)?),
            _ => return None,
        };
        Some((subject, ty, lower, value))
    }

    let (subject, ty, lower, a) = endpoint(left)?;
    let (other, other_ty, other_lower, b) = endpoint(right)?;
    if lower == other_lower
        || ty != other_ty
        || !coordinator_expr::same_expression(subject, other)
        || !crate::bind::higher_order::deterministic(subject)
    {
        return None;
    }
    let (low, high) = if lower { (a, b) } else { (b, a) };
    let compare = |op| {
        CompareSource::dispatch(
            op,
            Collation::Binary,
            ArgType::column(ty),
            ArgType::constant(&DataType::UInt64),
        )
        .ok()
        .map(Arc::new)
    };
    Some(EvalExpr::Between {
        negated: true,
        subject: Box::new(subject.clone()),
        low: Box::new(EvalExpr::Literal(Value::UInt64(low))),
        high: Box::new(EvalExpr::Literal(Value::UInt64(high))),
        ge: compare(ComparisonOp::GreaterOrEquals)?,
        le: compare(ComparisonOp::LessOrEquals)?,
    })
}

/** The [`ArithmeticOp`] of the arithmetic or bitwise operator `op`. */
fn arithmetic_op(op: BinaryOp) -> ArithmeticOp {
    match op {
        BinaryOp::Add => ArithmeticOp::Plus,
        BinaryOp::Sub => ArithmeticOp::Minus,
        BinaryOp::Mul => ArithmeticOp::Multiply,
        BinaryOp::Div => ArithmeticOp::Divide,
        BinaryOp::IntDiv => ArithmeticOp::IntDiv,
        BinaryOp::Mod => ArithmeticOp::Modulo,
        BinaryOp::BitAnd => ArithmeticOp::BitAnd,
        BinaryOp::BitOr => ArithmeticOp::BitOr,
        BinaryOp::Shl => ArithmeticOp::BitShiftLeft,
        BinaryOp::Shr => ArithmeticOp::BitShiftRight,
        other => unreachable!("{other:?} is not an arithmetic operator"),
    }
}

/** The [`ComparisonOp`] of the comparison operator `op`. */
fn comparison_op(op: BinaryOp) -> ComparisonOp {
    match op {
        BinaryOp::Lt => ComparisonOp::Less,
        BinaryOp::Le => ComparisonOp::LessOrEquals,
        BinaryOp::Gt => ComparisonOp::Greater,
        BinaryOp::Ge => ComparisonOp::GreaterOrEquals,
        BinaryOp::Eq => ComparisonOp::Equals,
        BinaryOp::Ne => ComparisonOp::NotEquals,
        other => unreachable!("{other:?} is not a comparison operator"),
    }
}

// ---------------------------------------------------------------------------
// Comparisons
// ---------------------------------------------------------------------------

/**
 * The comparison `l op r` under `collation`; `null_safe` for `IS` (`op` is `Equals`) and
 * `IS NOT` (`NotEquals`), which are never NULL. A constant string compared with a value
 * of another type is read as that type first (see the module documentation); the
 * comparison is folded when both values are known.
 *
 * # Errors
 *
 * The errors of [`CompareSource::dispatch`] for the operand types, and those of reading
 * a string as the other operand's type (`TYPE_MISMATCH`, `DECIMAL_OVERFLOW`).
 */
pub(crate) fn compare(
    op: ComparisonOp,
    null_safe: bool,
    collation: impl Into<CompareCollation>,
    l: Bound,
    r: Bound,
) -> Result<Bound> {
    let collation = collation.into();
    let equality = matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals);
    let (l, r) = match (
        string_operand(&r.ty, &l, equality)?,
        string_operand(&l.ty, &r, equality)?,
    ) {
        (Some(StringOperand::Never), _) => return never_matches(op, null_safe, collation, r),
        (_, Some(StringOperand::Never)) => return never_matches(op, null_safe, collation, l),
        (Some(StringOperand::Value(b)), _) => (b, r),
        (_, Some(StringOperand::Value(b))) => (l, b),
        (None, None) => (l, r),
    };
    let call = CompareSource::dispatch(op, collation, l.arg(), r.arg())?;
    if null_safe {
        let constant = l.constant && r.constant;
        let expr = EvalExpr::Compare {
            op,
            null_safe,
            call: Arc::new(call),
            left: Box::new(l.expr),
            right: Box::new(r.expr),
        };
        return Ok(Bound::with_constness(expr, DataType::UInt8, constant));
    }
    let ty = call.result_type().clone();
    if let (Some(a), Some(b)) = (&l.value, &r.value) {
        match call.apply(&[a.clone(), b.clone()]) {
            Ok(folded) => return Ok(Bound::known(folded, ty)),
            Err(e) => constant_failed(e)?,
        }
    }
    let constant = l.constant && r.constant;
    let expr = EvalExpr::Compare {
        op,
        null_safe,
        call: Arc::new(call),
        left: Box::new(l.expr),
        right: Box::new(r.expr),
    };
    Ok(Bound::with_constness(expr, ty, constant))
}

/** What a constant string compared with a value of another type reads as. */
enum StringOperand {
    /** The string's value as the other operand's type (without `Nullable`/`LowCardinality`). */
    Value(Bound),
    /** An integer out of the type's range, or no element of an `Enum`: no value equals it. */
    Never,
}

/**
 * Read `operand`, when it is a constant `String` whose value the planner knows, as a
 * value of `other`'s type — the engine's conversion of a string compared with a number,
 * a date, a UUID, an IP, an Enum, an array, or a tuple. `None` when no such conversion
 * applies: `operand` is no known string, or `other` is itself a string, NULL, a `Variant`,
 * `Dynamic`, or `JSON`.
 *
 * # Errors
 *
 * See [`read_string_literal`].
 */
fn string_operand(
    other: &DataType,
    operand: &Bound,
    equality: bool,
) -> Result<Option<StringOperand>> {
    let (Some(Value::String(text)), DataType::String) = (&operand.value, &operand.ty) else {
        return Ok(None);
    };
    let target = other.base();
    // Ordering an Enum against a string compares member names lexicographically, not enum codes.
    if !equality && target.is_enum() {
        return Ok(None);
    }
    if matches!(
        target,
        DataType::String
            | DataType::FixedString(_)
            | DataType::Nothing
            | DataType::Variant(_)
            | DataType::Dynamic { .. }
            | DataType::Json(_)
            | DataType::AggregateFunction(_)
            | DataType::Bitmap
    ) {
        return Ok(None);
    }
    Ok(Some(match read_string_literal(target, text)? {
        Some(v) => StringOperand::Value(Bound::known(v, target.clone())),
        None => StringOperand::Never,
    }))
}

/**
 * Read `text` as a value of `target` the way the engine reads a string compared with
 * that type: an integer of up to 32 bits is read as a 64-bit one of its signedness and
 * must then fit the type, every other type reads its own whole text
 * ([`read_text_constant`]: a `Date` takes no time after it).
 *
 * # Returns
 *
 * The value, or `None` for an integer out of `target`'s range or a name that is no
 * element of an `Enum`, which no value of the type equals.
 *
 * # Errors
 *
 * * `TYPE_MISMATCH` `Cannot convert string 's' to type T` - `text` is no integer of the
 *   type (`'a'`, `'-1'` or `'1.0'`), or the type's reader reports it as
 *   `CANNOT_PARSE_TEXT`: a decimal that is not one (`'x'`), or a value followed by more
 *   text (`'1.5x'` for a float, `'2020-01-01 10:00:00'` for a `Date`).
 * * `ATTEMPT_TO_READ_AFTER_EOF` - empty text compared with an integer, or `'-'` with a
 *   signed one.
 * * `DECIMAL_OVERFLOW` - a decimal with more integer digits than the type holds.
 * * The other errors of [`read_text_constant`] for the type, as the engine keeps them:
 *   `CANNOT_PARSE_DATE` for `'x'` compared with a `Date`, `CANNOT_PARSE_NUMBER` with a
 *   float, `CANNOT_READ_ARRAY_FROM_TEXT` with an array, `TOO_LARGE_STRING_SIZE`.
 */
pub(crate) fn read_string_literal(target: &DataType, text: &[u8]) -> Result<Option<Value>> {
    let read_as = match target {
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 => DataType::UInt64,
        DataType::Int8 | DataType::Int16 | DataType::Int32 => DataType::Int64,
        t => t.clone(),
    };
    let mismatch = || {
        Error::new(
            ErrorCode::TypeMismatch,
            format!(
                "Cannot convert string '{}' to type {target}",
                String::from_utf8_lossy(text)
            ),
        )
    };
    let value = if read_as.is_integer() {
        // The engine's reader of the constant reaches the end of the text before a digit
        // on empty text and on a lone `-` for a signed type (`ATTEMPT_TO_READ_AFTER_EOF`);
        // any other text that is no integer is a mismatch.
        if text.is_empty() || (text == b"-" && !read_as.is_unsigned_integer()) {
            return Err(Error::new(
                ErrorCode::AttemptToReadAfterEof,
                format!(
                    "Attempt to read after eof: while converting '{}' to {target}",
                    String::from_utf8_lossy(text)
                ),
            ));
        }
        // The strict reader: `'-1'` is no unsigned integer, rather than wrapping as a
        // CAST would.
        read_text_or_null(&read_as, text)?.ok_or_else(mismatch)?
    } else {
        match read_text_constant(&read_as, text) {
            Ok(v) => v,
            Err(e) if e.error_code() == ErrorCode::CannotParseText => return Err(mismatch()),
            Err(e) if e.error_code() == ErrorCode::UnknownElementOfEnum => return Ok(None),
            Err(e) => return Err(e),
        }
    };
    if read_as == *target {
        return Ok(Some(value));
    }
    let narrowed = Caster::new(&read_as, target, CastMode::AccurateOrNull)?.cast(value)?;
    Ok((!narrowed.is_null()).then_some(narrowed))
}

/**
 * The comparison `other op s` where `s` is a string no value of `other`'s type equals:
 * the constant the engine folds it to — true for `!=`, false for `=` and the orderings —
 * NULL where `other` is NULL. `IS` / `IS NOT` are never NULL: false and true.
 *
 * # Errors
 *
 * The errors of [`CompareSource::dispatch`] for `other`'s type compared with itself,
 * which checks that the comparison takes the type.
 */
fn never_matches(
    op: ComparisonOp,
    null_safe: bool,
    collation: CompareCollation,
    other: Bound,
) -> Result<Bound> {
    let base = other.ty.base().clone();
    let call = CompareSource::dispatch(op, collation, other.arg(), ArgType::constant(&base))?;
    let result = Value::UInt64(u64::from(op == ComparisonOp::NotEquals));
    if null_safe {
        return Ok(Bound::known(result, DataType::UInt8));
    }
    let ty = call.result_type().clone();
    if !other.ty.holds_null() {
        return Ok(Bound::known(result, ty));
    }
    let null_row = CaseWhen {
        when: EvalExpr::IsNull(Box::new(other.expr)),
        cmp: None,
        then: EvalExpr::Literal(Value::Null),
    };
    let expr = EvalExpr::Case {
        return_type: ty.clone(),
        operand: None,
        whens: vec![null_row],
        else_expr: Some(Box::new(EvalExpr::Literal(result))),
    };
    Ok(Bound::with_constness(expr, ty, other.constant))
}

/**
 * Lower `subject [NOT] BETWEEN low AND high`: `subject >= low AND subject <= high`
 * (`subject < low OR subject > high` negated), with `subject` evaluated once, each
 * bound compared under its own collation.
 *
 * # Errors
 *
 * The binding and comparison errors of the operands.
 */
pub(crate) fn bind_between(
    scope: &Scope,
    ctx: &mut PlanCtx,
    negated: bool,
    subject_ast: &Expr,
    low_ast: &Expr,
    high_ast: &Expr,
) -> Result<Bound> {
    let low_collation = crate::bind::scope::compare_collation(scope, subject_ast, low_ast)?;
    let high_collation = crate::bind::scope::compare_collation(scope, subject_ast, high_ast)?;
    let subject = bind_typed(scope, ctx, subject_ast)?;
    let low = bind_typed(scope, ctx, low_ast)?;
    let high = bind_typed(scope, ctx, high_ast)?;
    let low =
        string_operand(&subject.ty, &low, false)?.map_or(Some(low), StringOperand::into_bound);
    let high =
        string_operand(&subject.ty, &high, false)?.map_or(Some(high), StringOperand::into_bound);
    let (Some(low), Some(high)) = (low, high) else {
        // A bound no value equals folds its comparison to a constant, which the
        // `Between` node cannot hold: lower the two comparisons separately.
        return between_by_parts(
            scope,
            ctx,
            negated,
            subject_ast,
            low_ast,
            high_ast,
            (low_collation, high_collation),
        );
    };
    let ge = CompareSource::dispatch(
        ComparisonOp::GreaterOrEquals,
        low_collation.clone(),
        subject.arg(),
        low.arg(),
    )?;
    let le = CompareSource::dispatch(
        ComparisonOp::LessOrEquals,
        high_collation.clone(),
        subject.arg(),
        high.arg(),
    )?;
    let (lo_ty, hi_ty) = (ge.result_type().clone(), le.result_type().clone());
    let join = if negated {
        LogicalOp::Or
    } else {
        LogicalOp::And
    };
    let constant = all_constant([&subject, &low, &high]);
    let parts = [
        ArgType {
            ty: &lo_ty,
            constant,
            value: None,
        },
        ArgType {
            ty: &hi_ty,
            constant,
            value: None,
        },
    ];
    let ty = logical_result_type(join, &parts)?;
    let expr = EvalExpr::Between {
        negated,
        subject: Box::new(subject.expr),
        low: Box::new(low.expr),
        high: Box::new(high.expr),
        ge: Arc::new(ge),
        le: Arc::new(le),
    };
    Ok(Bound::with_constness(expr, ty, constant))
}

impl StringOperand {
    /** The bound value, or `None` for a string no value equals. */
    fn into_bound(self) -> Option<Bound> {
        match self {
            StringOperand::Value(b) => Some(b),
            StringOperand::Never => None,
        }
    }
}

/**
 * `subject BETWEEN low AND high` as `subject >= low AND subject <= high` (negated:
 * `subject < low OR subject > high`) from two separate comparisons, each binding the
 * subject anew. Used when a bound folds its comparison to a constant.
 *
 * # Errors
 *
 * The binding and comparison errors of the operands.
 */
fn between_by_parts(
    scope: &Scope,
    ctx: &mut PlanCtx,
    negated: bool,
    subject: &Expr,
    low: &Expr,
    high: &Expr,
    (low_collation, high_collation): (CompareCollation, CompareCollation),
) -> Result<Bound> {
    let (low_op, high_op, join) = if negated {
        (ComparisonOp::Less, ComparisonOp::Greater, LogicalOp::Or)
    } else {
        (
            ComparisonOp::GreaterOrEquals,
            ComparisonOp::LessOrEquals,
            LogicalOp::And,
        )
    };
    let s = bind_typed(scope, ctx, subject)?;
    let l = bind_typed(scope, ctx, low)?;
    let below = compare(low_op, false, low_collation, s, l)?;
    let s = bind_typed(scope, ctx, subject)?;
    let h = bind_typed(scope, ctx, high)?;
    let above = compare(high_op, false, high_collation, s, h)?;
    logic(join, below, above)
}

// ---------------------------------------------------------------------------
// IN
// ---------------------------------------------------------------------------

/**
 * Lower `subject [NOT] IN (...)`, the engine's `in` with `transform_null_in = 0`: NULL
 * for a NULL subject, else whether the subject equals one of the values.
 *
 * * A value list: each constant value is converted to the subject's type (without
 *   `Nullable`) when the statement is planned — a NULL, or a value no value of the type
 *   equals (`300` for a `UInt8` subject), is dropped — and the values are sorted for a
 *   binary search; an element that is not constant is converted on each row. A tuple
 *   subject with as many scalar elements as it has (`(a, b) IN (1, 2)`) is one tuple.
 * * A subquery or a table name read as `(SELECT * FROM name)`: its rows are converted to the subject's type the same way. A
 *   tuple subject `(a, b, …)` compares element-wise with a subquery of as many columns.
 *
 * # Errors
 *
 * * `COLUMN_COUNT_MISMATCH` `sub-select returns N columns - expected M` - the subquery
 *   has the wrong width.
 * * `TYPE_MISMATCH` - a string element that is no value of the subject's type.
 * * `CANNOT_CONVERT_TYPE` - an element's type has no conversion to the subject's.
 * * `ILLEGAL_TYPE_OF_ARGUMENT` - a `Dynamic` subject.
 * * Any binding or subquery compile error.
 */
pub(crate) fn bind_in(
    scope: &Scope,
    ctx: &mut PlanCtx,
    negated: bool,
    subject_ast: &Expr,
    rhs: &InRhs,
) -> Result<Bound> {
    let normalized_rhs = resolve_in_identifier(scope, ctx, rhs)?;
    let rhs = normalized_rhs.as_ref().unwrap_or(rhs);
    let collation = crate::bind::scope::expr_collation(scope, subject_ast)?;
    if let (Expr::Parenthesized(elems), InRhs::Select(_) | InRhs::Table { .. }) = (subject_ast, rhs)
        && elems.len() != 1
    {
        return bind_in_subquery_row(scope, ctx, negated, elems, rhs);
    }
    let subject = bind_typed(scope, ctx, subject_ast)?;
    let ty = in_result_type(subject.arg())?;
    let set_ty = subject.ty.base().clone();
    let expr = match rhs {
        InRhs::List(items) => {
            let mut bound = Vec::with_capacity(items.len());
            for it in items {
                bound.push(bind_typed(scope, ctx, it)?);
            }
            if bound.len() == 1
                && matches!(bound[0].ty.base(), DataType::Tuple(_) | DataType::Array(_))
                && (!matches!(set_ty, DataType::Tuple(_))
                    || matches!(bound[0].ty.base(), DataType::Array(_))
                    || matches!(bound[0].ty.base(), DataType::Tuple(def) if def.elements.iter().any(|ty| matches!(ty.base(), DataType::Tuple(_)))))
            {
                return super::expr::call_function(
                    scope,
                    ctx,
                    if negated { "is_not_in" } else { "is_in" },
                    vec![subject, bound.remove(0)],
                    Collation::Binary,
                );
            }
            let bound = one_tuple_element(&set_ty, bound)?;
            let constant = subject.constant && all_constant(&bound);
            let (set, items) = in_set(set_ty, collation, bound)?;
            let expr = EvalExpr::InList {
                return_type: ty.clone(),
                negated,
                subject: Box::new(subject.expr),
                set,
                items,
            };
            return Ok(Bound::with_constness(expr, ty, constant));
        }
        InRhs::Select(sel) => in_subquery(scope, ctx, sel, &set_ty, collation)?,
        InRhs::Table { name, args } => in_subquery(
            scope,
            ctx,
            &in_table_select_star(name, args),
            &set_ty,
            collation,
        )?,
    };
    Ok(Bound::new(
        EvalExpr::InSubquery {
            negated,
            subject: Box::new(subject.expr),
            id: expr,
        },
        ty,
    ))
}

/**
 * Resolve a lone IN identifier as a column first, then as a table, with or without
 * parentheses. Canonical metadata adds those parentheses to a table name. Probing
 * must not request a rejected ALIAS reading or mark a query correlated.
 */
fn resolve_in_identifier(scope: &Scope, ctx: &mut PlanCtx, rhs: &InRhs) -> Result<Option<InRhs>> {
    let (mut name, column) = match rhs {
        InRhs::Table { name, args } if args.is_empty() => (
            name.clone(),
            Expr::Column {
                schema: None,
                table: name.schema.clone(),
                name: name.name.clone(),
            },
        ),
        InRhs::List(items) => match items.as_slice() {
            [
                column @ Expr::Column {
                    schema: None,
                    table,
                    name,
                },
            ] => (
                QualifiedName {
                    schema: table.clone(),
                    name: name.clone(),
                },
                column.clone(),
            ),
            _ => return Ok(None),
        },
        _ => return Ok(None),
    };
    match scope.probe(|scope| bind_typed(scope, ctx, &column)) {
        Ok(_) => return Ok(matches!(rhs, InRhs::Table { .. }).then(|| InRhs::List(vec![column]))),
        Err(error)
            if matches!(
                error.error_code(),
                ErrorCode::UnknownColumn | ErrorCode::UnknownTable
            ) => {}
        Err(error) => return Err(error),
    }
    let cte = name.schema.is_none() && crate::compile::cte::lookup_cte(&name.name).is_some();
    if !cte && name.schema.is_none() {
        name.schema.clone_from(&ctx.view_database);
    }
    let table = if cte {
        true
    } else if let Some(db) = crate::compile::from::resolve_ref_db(ctx.catalog, &name)? {
        ctx.catalog.table_in(db, &name.name)?.is_some()
            || ctx.catalog.view_in(db, &name.name)?.is_some()
            || (db == coordinator_types::DatabaseId::SYSTEM
                && coordinator_system::lookup(&name.name).is_some())
    } else {
        false
    };
    if table {
        return Ok(Some(InRhs::Table {
            name,
            args: Vec::new(),
        }));
    }
    Err(Error::new(
        ErrorCode::UnknownColumn,
        format!(
            "Unknown expression or table expression identifier {}",
            crate::compile::from::qualified_table_name(&name)
        ),
    ))
}

/**
 * The subquery a table / table-valued function on the right of `IN` reads as.
 *
 * A table name denotes the equivalent SELECT result. A plain table (`x IN t`, empty `args`) becomes a
 * [`TableOrSubquery::Table`]; a table-valued function (`x IN f(a, b)`) becomes a
 * [`TableOrSubquery::TableFunction`] carrying the call arguments. The scalar and the
 * tuple `IN` paths both compile the returned SELECT, so the column-count rule is the
 * same width check for both.
 */
fn in_table_select_star(name: &QualifiedName, args: &[Expr]) -> Select {
    let source = if args.is_empty() {
        TableOrSubquery::Table {
            name: name.clone(),
            alias: None,
            sample: None,
            final_: false,
        }
    } else {
        TableOrSubquery::TableFunction {
            name: name.clone(),
            args: args
                .iter()
                .cloned()
                .map(coordinator_sql::TableFunctionArg::Expr)
                .collect(),
            alias: None,
            column_aliases: Vec::new(),
            lateral: false,
        }
    };
    Select {
        with: None,
        body: SelectBody::Select(SelectCore::Query {
            distinct: Distinct::All,
            columns: vec![ResultColumn::Star(coordinator_sql::StarModifiers::default())],
            from: Some(JoinTree::Table(source)),
            array_joins: Vec::new(),
            where_clause: None,
            group_by: Vec::new(),
            group_by_modifiers: coordinator_sql::GroupByModifiers::default(),
            having: None,
            order_by: Vec::new(),
            interpolate: None,
            windows: Vec::new(),
            qualify: None,
            limit_by: None,
            limit: None,
        }),
        settings: Vec::new(),
    }
}

/**
 * Compile the scalar `IN` subquery `sel` and plan the conversion of its rows to the
 * subject's type `ty`, compared under `collation`.
 *
 * # Errors
 *
 * The subquery's compile errors (`COLUMN_COUNT_MISMATCH` for more than one column) and
 * `CANNOT_CONVERT_TYPE` when its column's type has no conversion to `ty`.
 */
fn in_subquery(
    scope: &Scope,
    ctx: &mut PlanCtx,
    sel: &Select,
    ty: &DataType,
    collation: Collation,
) -> Result<usize> {
    let id = compile_value_subquery(scope, ctx, sel)?;
    set_in_subquery_key(ctx, id, std::slice::from_ref(ty), vec![collation])?;
    Ok(id)
}

/**
 * `(s1, s2, …) [NOT] IN (subquery)`: each subject element compared with the subquery's
 * column of its position, converted to the element's type, under the element's
 * collation.
 *
 * # Errors
 *
 * As [`bind_in`].
 */
fn bind_in_subquery_row(
    scope: &Scope,
    ctx: &mut PlanCtx,
    negated: bool,
    elems: &[Expr],
    rhs: &InRhs,
) -> Result<Bound> {
    let mut subjects = Vec::with_capacity(elems.len());
    let mut collations = Vec::with_capacity(elems.len());
    for elem in elems {
        collations.push(crate::bind::scope::expr_collation(scope, elem)?);
        subjects.push(bind_typed(scope, ctx, elem)?);
    }
    let types: Vec<DataType> = subjects.iter().map(|s| s.ty.clone()).collect();
    let tuple = DataType::tuple(types.clone(), None)?;
    let ty = in_result_type(ArgType::column(&tuple))?;
    let sel = match rhs {
        InRhs::Select(sel) => (**sel).clone(),
        InRhs::Table { name, args } => in_table_select_star(name, args),
        InRhs::List(_) => unreachable!("the caller routes a value list to bind_in"),
    };
    let id = compile_row_subquery(scope, ctx, &sel, subjects.len())?;
    let bases: Vec<DataType> = types.iter().map(|t| t.base().clone()).collect();
    set_in_subquery_key(ctx, id, &bases, collations)?;
    Ok(Bound::new(
        EvalExpr::InSubqueryRow {
            negated,
            subjects: exprs(subjects),
            id,
        },
        ty,
    ))
}

/**
 * The list of a tuple subject with as many scalar elements as the tuple has elements
 * (`(a, b) IN (1, 2)`) as the one tuple it spells; any other list
 * unchanged.
 *
 * # Errors
 *
 * The error of building the tuple type.
 */
fn one_tuple_element(set_ty: &DataType, items: Vec<Bound>) -> Result<Vec<Bound>> {
    let DataType::Tuple(def) = set_ty else {
        return Ok(items);
    };
    if def.elements.len() != items.len()
        || items
            .iter()
            .any(|b| matches!(b.ty.base(), DataType::Tuple(_)))
    {
        return Ok(items);
    }
    Ok(vec![tuple(items)?])
}

/**
 * Plan the values of an `IN` list for a subject of type `ty` (without `Nullable`): the
 * known constants converted, deduplicated, and sorted into the [`InSet`]; every other
 * element converted on each row.
 *
 * # Errors
 *
 * * `TYPE_MISMATCH` - a string element that is no value of `ty`.
 * * `CANNOT_CONVERT_TYPE` - an element's type has no conversion to `ty`.
 */
fn in_set(ty: DataType, collation: Collation, items: Vec<Bound>) -> Result<(InSet, Vec<EvalExpr>)> {
    let mut values = Vec::with_capacity(items.len());
    let mut rest = Vec::new();
    for item in items {
        match &item.value {
            Some(Value::Null) if !coordinator_types::IN_MATCH_NULLS => {}
            Some(v) => {
                if let Some(c) = set_value(&ty, &item.ty, v)? {
                    values.push(c);
                }
            }
            None => {
                let caster = set_caster(&item.ty, &ty)?;
                rest.push(if caster.is_identity() {
                    item.expr
                } else {
                    EvalExpr::Cast {
                        caster: Arc::new(caster),
                        operand: Box::new(item.expr),
                    }
                });
            }
        }
    }
    let order = |a: &Value, b: &Value| compare_values(&ty, a, b, NullOrder::Greatest, collation);
    values.sort_by(order);
    values.dedup_by(|a, b| order(a, b) == Ordering::Equal);
    Ok((
        InSet {
            ty,
            collation,
            values: values.into(),
        },
        rest,
    ))
}

/**
 * The constant `v` of type `from` as a value of the set type `ty`: a string read as
 * [`read_string_literal`] reads it, any other value converted exactly. `None` for a
 * value no value of `ty` equals.
 *
 * # Errors
 *
 * The errors of [`read_string_literal`]; `CANNOT_CONVERT_TYPE` when `from` has no
 * conversion to `ty`.
 */
fn set_value(ty: &DataType, from: &DataType, v: &Value) -> Result<Option<Value>> {
    if let (Value::String(text), DataType::String) = (v, from)
        && !ty.is_string_or_fixed_string()
    {
        return read_string_literal(ty, text);
    }
    let c = set_caster(from, ty)?.cast(v.clone())?;
    Ok((!c.is_null()).then_some(c))
}

/**
 * The conversion of a value compared with a set of type `to`: exact, with NULL for a
 * value no value of `to` equals; for a type that cannot be inside `Nullable` (an array,
 * a map) exact without the NULL.
 *
 * # Errors
 *
 * `CANNOT_CONVERT_TYPE` when `from` has no conversion to `to`.
 */
pub(crate) fn set_caster(from: &DataType, to: &DataType) -> Result<Caster> {
    let mode = if to.can_be_inside_nullable() {
        CastMode::AccurateOrNull
    } else {
        CastMode::Accurate
    };
    Caster::new(from, to, mode)
}

// ---------------------------------------------------------------------------
// CASE and the conditional functions
// ---------------------------------------------------------------------------

/**
 * Lower a `CASE` expression: a simple CASE (`operand` is
 * `Some`) compares the operand with each WHEN by `=`, a searched CASE tests each WHEN as
 * a condition. Every THEN and the ELSE are converted to the CASE's result type; without
 * an ELSE a CASE that matches no arm is NULL, or the type's default for a type that
 * cannot hold NULL.
 *
 * A searched CASE whose leading WHENs are constants folds to the selected branch
 * ([`Leading`]): `CASE WHEN 0 THEN to_uint8('x') ELSE 1 END` is `1`,
 * of the type of every branch, and the branches it skips are never computed. A simple
 * CASE computes every constant branch.
 *
 * # Errors
 *
 * Any binding error; `ILLEGAL_TYPE_OF_ARGUMENT` for a condition that is not `UInt8` or
 * `Bool`; `NO_COMMON_TYPE` for branches without a common type; the comparison errors of
 * a simple CASE.
 */
pub(crate) fn bind_case(
    scope: &Scope,
    ctx: &mut PlanCtx,
    operand: &Option<Box<Expr>>,
    whens: &[(Expr, Expr)],
    else_expr: &Option<Box<Expr>>,
) -> Result<Bound> {
    let op = match operand.as_deref() {
        Some(o) => Some(bind_typed(scope, ctx, o)?),
        None => None,
    };
    let mut conds: Vec<Bound> = Vec::with_capacity(whens.len());
    let mut cmps = Vec::with_capacity(whens.len());
    let mut thens = Vec::with_capacity(whens.len());
    // A simple CASE skips no branch.
    let mut leading = if op.is_some() {
        Leading::Open
    } else {
        Leading::False
    };
    for (i, (when, then)) in whens.iter().enumerate() {
        let w = bind_branch(scope, ctx, when, leading.skips_condition())?;
        let (next, skip_then) = leading.after(i, &w);
        leading = next;
        match &op {
            Some(o) => {
                let collation: CompareCollation = match operand {
                    Some(op_ast) => crate::bind::scope::compare_collation(scope, op_ast, when)?,
                    None => Collation::Binary.into(),
                };
                let w = match string_operand(&o.ty, &w, true)? {
                    Some(StringOperand::Value(b)) => Some(b),
                    // An arm whose value no operand equals never matches.
                    Some(StringOperand::Never) => None,
                    None => Some(w),
                };
                match w {
                    Some(w) => {
                        let call = CompareSource::dispatch(
                            ComparisonOp::Equals,
                            collation,
                            o.arg(),
                            w.arg(),
                        )?;
                        let cond_ty = call.result_type().clone();
                        cmps.push(Some(Arc::new(call)));
                        conds.push(Bound::with_constness(
                            w.expr,
                            cond_ty,
                            o.constant && w.constant,
                        ));
                    }
                    None => {
                        cmps.push(None);
                        conds.push(Bound::known(Value::UInt64(0), DataType::UInt8));
                    }
                }
            }
            None => {
                cmps.push(None);
                conds.push(w);
            }
        }
        thens.push(bind_branch(scope, ctx, then, skip_then)?);
    }
    let otherwise = match else_expr.as_deref() {
        Some(e) => Some(bind_branch(scope, ctx, e, leading.skips_condition())?),
        None => None,
    };
    let null = Bound::known(Value::Null, DataType::Nothing.make_nullable());
    let ty = {
        let mut args: Vec<ArgType<'_>> = Vec::with_capacity(2 * conds.len() + 1);
        for (c, t) in conds.iter().zip(&thens) {
            args.push(c.arg());
            args.push(t.arg());
        }
        args.push(otherwise.as_ref().unwrap_or(&null).arg());
        conditional_result_type(ConditionalOp::MultiIf, &args)?
    };
    match leading {
        Leading::Taken(i) => return convert(thens.swap_remove(i), &ty),
        Leading::False => return otherwise_value(otherwise, &ty),
        Leading::Open => {}
    }
    let constant = op.as_ref().is_none_or(|o| o.constant)
        && all_constant(&conds)
        && all_constant(&thens)
        && otherwise.as_ref().is_none_or(|e| e.constant);
    let mut arms = Vec::with_capacity(conds.len());
    for ((cond, cmp), then) in conds.into_iter().zip(cmps).zip(thens) {
        let then = convert(then, &ty)?.expr;
        // A simple-CASE arm whose value no operand equals is left out; it still took
        // part in the result type.
        if op.is_some() && cmp.is_none() {
            continue;
        }
        arms.push(CaseWhen {
            when: cond.expr,
            cmp,
            then,
        });
    }
    let else_expr = otherwise_expr(otherwise, &ty)?;
    if arms.is_empty() {
        let otherwise = else_expr.map_or(EvalExpr::Literal(Value::Null), |e| *e);
        return Ok(Bound::with_constness(otherwise, ty, constant));
    }
    let expr = EvalExpr::Case {
        return_type: ty.clone(),
        operand: op.map(|o| Box::new(o.expr)),
        whens: arms,
        else_expr,
    };
    Ok(Bound::with_constness(expr, ty, constant))
}

/**
 * The ELSE of a conditional of result type `ty`: the written one converted, or for none
 * the type's default when `ty` cannot hold NULL (an array, a map); `None` means NULL.
 *
 * # Errors
 *
 * The conversion's error.
 */
fn otherwise_expr(otherwise: Option<Bound>, ty: &DataType) -> Result<Option<Box<EvalExpr>>> {
    Ok(match otherwise {
        Some(e) => Some(Box::new(convert(e, ty)?.expr)),
        None if ty.holds_null() => None,
        None => Some(Box::new(EvalExpr::Literal(ty.default_value()))),
    })
}

/**
 * The ELSE of a conditional of result type `ty` as its whole value, when its leading
 * constant conditions are all false: the written one converted, or for none NULL, or
 * the type's default when `ty` cannot hold NULL.
 *
 * # Errors
 *
 * The conversion's error.
 */
fn otherwise_value(otherwise: Option<Bound>, ty: &DataType) -> Result<Bound> {
    match otherwise {
        Some(e) => convert(e, ty),
        None if ty.holds_null() => Ok(Bound::known(Value::Null, ty.clone())),
        None => Ok(Bound::known(ty.default_value(), ty.clone())),
    }
}

/**
 * What the leading constant conditions of a conditional (`if`, `multiIf`, a searched
 * `CASE`) decide, over its conditions in order. the engine computes every branch of
 * constants while it plans the statement, and fails it when one fails, except the
 * branches these conditions skip: `if(1, 1, to_uint8('x'))` is `1`, while
 * `if(c, 1, to_uint8('x'))` of a column `c` fails, and so does
 * `multiIf(c, 1, 0, to_uint8('x'), 2)`, whose constant condition comes after `c`.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Leading {
    /** Every condition so far is a constant that is not true (false or NULL); their branches are skipped. */
    False,
    /** Condition `i` is the first constant that is true; every later condition and branch is skipped. */
    Taken(usize),
    /** A condition that is not a constant came first; no later branch is skipped. */
    Open,
}

impl Leading {
    /** Whether the condition (or the ELSE) that comes next is skipped. */
    fn skips_condition(self) -> bool {
        matches!(self, Leading::Taken(_))
    }

    /**
     * The state after the condition at position `i`, bound as `cond`, and whether its
     * branch is skipped.
     */
    fn after(self, i: usize, cond: &Bound) -> (Leading, bool) {
        match self {
            Leading::Taken(_) => (self, true),
            Leading::Open => (self, false),
            Leading::False => match &cond.value {
                Some(v) if truth(v) == Some(true) => (Leading::Taken(i), false),
                Some(_) => (Leading::False, true),
                None => (Leading::Open, false),
            },
        }
    }
}

/**
 * Bind the branch or condition `e` of a conditional; inside [`in_skipped_branch`] when
 * `skipped`, so a computation of constants that fails there does not fail the statement.
 *
 * # Errors
 *
 * Any binding error of `e`.
 */
fn bind_branch(scope: &Scope, ctx: &mut PlanCtx, e: &Expr, skipped: bool) -> Result<Bound> {
    if skipped {
        in_skipped_branch(|| bind_typed(scope, ctx, e))
    } else {
        bind_typed(scope, ctx, e)
    }
}

/**
 * Bind `if(cond, then, else)` or `multiIf(cond, then, ..., else)` over the argument
 * expressions `items`, skipping branches selected out by leading constant conditions
 * ([`Leading`]). The caller validates arity before [`bind_if`] lowers the bound values.
 *
 * # Errors
 *
 * As [`bind_case`].
 */
pub(crate) fn bind_if_items(scope: &Scope, ctx: &mut PlanCtx, items: &[Expr]) -> Result<Bound> {
    let mut args = Vec::with_capacity(items.len());
    let mut leading = Leading::False;
    for (i, part) in items.chunks(2).enumerate() {
        match part {
            [cond, then] => {
                let cond = bind_branch(scope, ctx, cond, leading.skips_condition())?;
                let (next, skip_then) = leading.after(i, &cond);
                args.push(cond);
                args.push(bind_branch(scope, ctx, then, skip_then)?);
                leading = next;
            }
            [otherwise] => args.push(bind_branch(
                scope,
                ctx,
                otherwise,
                leading.skips_condition(),
            )?),
            _ => unreachable!("chunks of two"),
        }
    }
    bind_if(args)
}

/**
 * Lower the bound arguments `args` of `if(cond, then, else)` or
 * `multiIf(cond, then, ..., else)` to a searched CASE. The caller validates arity;
 * three arguments use the `if` type rule and longer lists use `multiIf`. Leading
 * constant conditions select a branch directly ([`Leading`]).
 *
 * # Errors
 *
 * As [`bind_case`].
 */
pub(crate) fn bind_if(args: Vec<Bound>) -> Result<Bound> {
    let n = args.len();
    let mut items = args.into_iter();
    let mut pairs = Vec::with_capacity(n / 2);
    for _ in 0..n / 2 {
        let cond = items.next().expect("a pair's condition");
        let then = items.next().expect("a pair's value");
        pairs.push((cond, then));
    }
    let otherwise = items.next();
    let null = Bound::known(Value::Null, DataType::Nothing.make_nullable());
    let ty = {
        let mut types: Vec<ArgType<'_>> = Vec::with_capacity(n + 1);
        for (c, t) in &pairs {
            types.push(c.arg());
            types.push(t.arg());
        }
        types.push(otherwise.as_ref().unwrap_or(&null).arg());
        let op = if n == 3 {
            ConditionalOp::If
        } else {
            ConditionalOp::MultiIf
        };
        conditional_result_type(op, &types)?
    };
    let leading = pairs
        .iter()
        .enumerate()
        .fold(Leading::False, |l, (i, (cond, _))| l.after(i, cond).0);
    match leading {
        Leading::Taken(i) => return convert(pairs.swap_remove(i).1, &ty),
        Leading::False => return otherwise_value(otherwise, &ty),
        Leading::Open => {}
    }
    let constant = pairs.iter().all(|(c, t)| c.constant && t.constant)
        && otherwise.as_ref().is_none_or(|e| e.constant);
    let mut whens = Vec::with_capacity(pairs.len());
    for (cond, then) in pairs {
        whens.push(CaseWhen {
            when: cond.expr,
            cmp: None,
            then: convert(then, &ty)?.expr,
        });
    }
    let else_expr = otherwise_expr(otherwise, &ty)?;
    Ok(Bound::with_constness(
        EvalExpr::Case {
            return_type: ty.clone(),
            operand: None,
            whens,
            else_expr,
        },
        ty,
        constant,
    ))
}

/**
 * `coalesce(a, b, …)` (and `ifNull(a, b)` as `op`): the first argument that is not NULL,
 * every argument converted to the result type (kept able to hold NULL where it could).
 * The arguments after the first that cannot hold NULL are never reached and are left
 * out, as the type rule leaves them out.
 *
 * # Errors
 *
 * `NO_COMMON_TYPE` for arguments without a common type; a conversion's error.
 */
pub(crate) fn bind_coalesce(op: ConditionalOp, mut args: Vec<Bound>) -> Result<Bound> {
    let ty = conditional_result_type(op, &args.iter().map(Bound::arg).collect::<Vec<_>>())?;
    if let Some(last) = args
        .iter()
        .position(|a| !a.ty.holds_null() || a.value.as_ref().is_some_and(|v| !v.is_null()))
    {
        args.truncate(last + 1);
    }
    // Always-NULL arguments (`Nullable(Nothing)` or known NULL constants) cannot supply a
    // value and must be dropped before conversion so a non-Nullable composite target
    // (`Array`, `Tuple`, `Map`) does not reject converting `NULL` to it.
    args.retain(|a| !a.ty.is_only_null() && !matches!(a.value, Some(Value::Null)));
    if args.is_empty() {
        return Ok(Bound::known(Value::Null, ty));
    }
    let constant = all_constant(&args);
    if args.len() == 1 {
        let only = args.pop().expect("one argument");
        return convert(only, &ty);
    }
    let nullable = ty.make_nullable();
    let mut items = Vec::with_capacity(args.len());
    for a in args {
        let target = if a.ty.holds_null() { &nullable } else { &ty };
        items.push(convert(a, target)?.expr);
    }
    Ok(Bound::with_constness(
        EvalExpr::Coalesce(items),
        ty,
        constant,
    ))
}

/**
 * `nullif(a, b)`: NULL when `a = b` (under `collation`), else `a`. A string `b` no value
 * of `a`'s type equals never matches, so the call is `a` made able to hold NULL.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when `a`'s type cannot be inside `Nullable`; the comparison
 * errors of `a = b`.
 */
pub(crate) fn bind_nullif(collation: Collation, a: Bound, b: Bound) -> Result<Bound> {
    let ty = conditional_result_type(ConditionalOp::NullIf, &[a.arg(), b.arg()])?;
    let b = match string_operand(&a.ty, &b, true)? {
        Some(StringOperand::Value(v)) => v,
        Some(StringOperand::Never) => return convert(a, &ty),
        None => b,
    };
    let call = CompareSource::dispatch(ComparisonOp::Equals, collation, a.arg(), b.arg())?;
    let constant = a.constant && b.constant;
    let expr = EvalExpr::NullIf {
        left: Box::new(a.expr),
        right: Box::new(b.expr),
        call: Arc::new(call),
    };
    Ok(Bound::with_constness(expr, ty, constant))
}

// ---------------------------------------------------------------------------
// LIKE / REGEXP
// ---------------------------------------------------------------------------

/**
 * Lower `subject [NOT] LIKE pattern [ESCAPE escape]` or `subject REGEXP pattern`.
 * REGEXP binds the native `match` function; LIKE uses [`like`].
 *
 * # Errors
 *
 * The argument binding errors, the errors of [`like`], or those of the `match` call.
 */
pub(crate) fn bind_like(
    scope: &Scope,
    ctx: &mut PlanCtx,
    negated: bool,
    kind: SqlLikeKind,
    lhs: &Expr,
    rhs: &Expr,
    escape: &Option<Box<Expr>>,
) -> Result<Bound> {
    if kind == SqlLikeKind::Regexp {
        let subject = bind_typed(scope, ctx, lhs)?;
        let pattern = bind_typed(scope, ctx, rhs)?;
        return call_function(
            scope,
            ctx,
            "regex_matches",
            vec![subject, pattern],
            Collation::Binary,
        );
    }
    if kind != SqlLikeKind::Like {
        return Err(Error::new(
            ErrorCode::SyntaxError,
            "Unsupported pattern operator",
        ));
    }
    let kind = LikeKind::Like;
    let subject = bind_typed(scope, ctx, lhs)?;
    let pattern = bind_typed(scope, ctx, rhs)?;
    let escape = match escape {
        Some(esc) => Some(bind_typed(scope, ctx, esc)?),
        None => None,
    };
    like(negated, kind, subject, pattern, escape)
}

/**
 * The bound `subject [NOT] LIKE pattern [ESCAPE escape]`, planned as
 * The engine's `like` / `notLike`: an `Enum` subject is matched by its element names,
 * and a `Variant` or `Dynamic` subject by the member each row holds.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when the subject is no `String`, `FixedString`, or `Enum`
 * (a `Variant` none of whose members is one), or the pattern or the escape is no
 * `String`.
 */
pub(crate) fn like(
    negated: bool,
    kind: LikeKind,
    subject: Bound,
    pattern: Bound,
    escape: Option<Bound>,
) -> Result<Bound> {
    let call = LikeSource::dispatch(negated, subject.arg(), pattern.arg())?;
    let ty = call.result_type().clone();
    if let Some(e) = &escape
        && *e.ty.base() != DataType::String
    {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "Illegal type {} of the ESCAPE argument of function like: it must be a String",
                e.ty
            ),
        ));
    }
    let constant = all_constant([&subject, &pattern]) && escape.as_ref().is_none_or(|e| e.constant);
    let literal_escape = match escape.as_ref().map(|bound| &bound.expr) {
        None => Some('\\'),
        Some(EvalExpr::Literal(value)) => value.as_bytes().and_then(|b| {
            let text = String::from_utf8_lossy(b);
            let mut chars = text.chars();
            let first = chars.next()?;
            chars.next().is_none().then_some(first)
        }),
        _ => None,
    };
    let prepared = match (&pattern.expr, literal_escape) {
        (EvalExpr::Literal(value), Some(ch)) => value
            .as_bytes()
            .and_then(|bytes| coordinator_expr::LikePattern::compile(bytes, ch))
            .map(Arc::new),
        _ => None,
    };
    let expr = EvalExpr::Like {
        prepared,
        call: Arc::new(call),
        kind,
        subject: Box::new(subject.expr),
        pattern: Box::new(pattern.expr),
        escape: escape.map(|e| Box::new(e.expr)),
    };
    Ok(Bound::with_constness(expr, ty, constant))
}

// ---------------------------------------------------------------------------
// Conversions
// ---------------------------------------------------------------------------

/**
 * `CAST(operand AS type_name)`: the conversion of the engine's `CAST`, folded when the
 * operand's value is known ([`cast_with`]). The aggregate functions the type names are
 * checked against `registry` first ([`FunctionRegistry::check_state_type`]), and the
 * aggregate states the conversion reads from bytes after ([`check_states`]).
 *
 * # Errors
 *
 * `UNKNOWN_TYPE` or another type-definition error for a bad type name; the errors of
 * [`FunctionRegistry::check_state_type`] for an aggregate function the type names
 * wrongly; `CANNOT_CONVERT_TYPE` when no conversion exists; the conversion's error for
 * a known value it fails on (`CAST('a' AS Int32)` is `CANNOT_PARSE_TEXT`);
 * `FORMAT_ERROR` for a known value that is not a state of its aggregate.
 */
pub(crate) fn bind_cast(
    operand: Bound,
    type_name: &str,
    registry: &FunctionRegistry,
) -> Result<Bound> {
    let to = DataType::from_name(type_name)?;
    registry.check_state_type(&to)?;
    let from = operand.ty.clone();
    check_states(registry, &from, cast_with(operand, &to, CastMode::Cast)?)
}

/**
 * `b`, a value converted from one of type `from`, with the aggregate states the
 * conversion read from bytes checked by their aggregates ([`StateCheck`]): a known value
 * now, any other when it is computed. `b` itself when its type holds no states or is
 * `from`, whose states an aggregate made.
 *
 * Every conversion into a type that holds states from another type goes through here
 * where its result is written or named: `CAST`, a conversion function, and a value
 * written to a column (`INSERT`, `UPDATE`, a generated column). So, a
 * malformed state fails the statement that makes it instead of every statement that
 * later reads it.
 *
 * # Errors
 *
 * `FORMAT_ERROR` for a known value that is not a state of its aggregate; the errors of
 * [`FunctionRegistry::state_check`].
 *
 * # Examples
 *
 * ```ignore
 * // CAST(hex_decode('05') AS AggregateFunction(sum, UInt64)): a sum's state is 8 bytes.
 * let e = check_states(&registry, &DataType::String, cast).unwrap_err();
 * assert_eq!(e.error_code(), ErrorCode::FormatError);
 * ```
 *
 * [`StateCheck`]: coordinator_functions::StateCheck
 */
pub(crate) fn check_states(
    registry: &FunctionRegistry,
    from: &DataType,
    b: Bound,
) -> Result<Bound> {
    if *from == b.ty || !b.ty.names_aggregate_function() {
        return Ok(b);
    }
    let Some(check) = registry.state_check(&b.ty)? else {
        return Ok(b);
    };
    if let Some(v) = &b.value {
        check.check(v)?;
        return Ok(b);
    }
    let func: Arc<dyn ScalarFunction> = Arc::new(check);
    let arg = ArgType {
        ty: &b.ty,
        constant: b.constant,
        value: None,
    };
    let kernel = func.bind("CAST", &[arg], Collation::Binary)?.kernel;
    Ok(Bound::with_constness(
        EvalExpr::Func {
            func,
            kernel,
            args: vec![b.expr],
        },
        b.ty,
        b.constant,
    ))
}

/**
 * `b` converted to `to` as `CAST` converts ([`convert`]), with the aggregate states the
 * conversion reads from bytes checked ([`check_states`]): the conversion of a value
 * written to a column of type `to`.
 *
 * # Errors
 *
 * As [`convert`] and [`check_states`].
 */
pub(crate) fn convert_written(
    registry: &FunctionRegistry,
    b: Bound,
    to: &DataType,
) -> Result<Bound> {
    let from = b.ty.clone();
    check_states(registry, &from, convert(b, to)?)
}

/**
 * `b` converted to `to` as `CAST` converts (see [`bind_cast`]); `b` itself when it is of
 * `to` already.
 *
 * # Errors
 *
 * As [`bind_cast`].
 */
pub(crate) fn convert(b: Bound, to: &DataType) -> Result<Bound> {
    if b.ty == *to {
        return Ok(b);
    }
    cast_with(b, to, CastMode::Cast)
}

/**
 * `b` converted to `to` in `mode`, folded when its value is known, and only retyped when
 * the conversion keeps every value as it is.
 *
 * # Errors
 *
 * The errors of [`Caster::new`]; the conversion's error for a known value it fails on
 * ([`constant_failed`]): `CAST('x' AS UInt8)` is `CANNOT_PARSE_TEXT`.
 */
pub(crate) fn cast_with(b: Bound, to: &DataType, mode: CastMode) -> Result<Bound> {
    let caster = Caster::new(&b.ty, to, mode)?;
    let ty = caster.result_type().clone();
    if caster.is_identity() && b.ty == ty {
        return Ok(Bound { ty, ..b });
    }
    if let Some(v) = &b.value {
        match caster.cast(v.clone()) {
            Ok(folded) => return Ok(Bound::known(folded, ty)),
            Err(e) => constant_failed(e)?,
        }
    }
    let expr = EvalExpr::Cast {
        caster: Arc::new(caster),
        operand: Box::new(b.expr),
    };
    Ok(Bound::with_constness(expr, ty, b.constant))
}

// ---------------------------------------------------------------------------
// Composite values
// ---------------------------------------------------------------------------

/**
 * The tuple `(e1, e2, …)` of the bound elements: a `Tuple` of their types, its value
 * known when theirs all are.
 *
 * # Errors
 *
 * `INVALID_TYPE_DEFINITION` when the tuple type is not valid.
 */
pub(crate) fn tuple(elems: Vec<Bound>) -> Result<Bound> {
    let ty = DataType::tuple(elems.iter().map(|e| e.ty.clone()).collect(), None)?;
    if let Some(values) = elems
        .iter()
        .map(|e| e.value.clone())
        .collect::<Option<Vec<Value>>>()
    {
        return Ok(Bound::known(Value::Tuple(values.into()), ty));
    }
    let constant = all_constant(&elems);
    Ok(Bound::with_constness(
        EvalExpr::Tuple(exprs(elems)),
        ty,
        constant,
    ))
}

/**
 * The array `[e1, e2, …]` of the bound elements, each converted to their common type (a
 * `Variant` of them when they have none): `Array(Nothing)` for `[]`.
 *
 * # Errors
 *
 * `NO_COMMON_TYPE` when not even a `Variant` holds the element types; a conversion's
 * error.
 */
pub(crate) fn array(elems: Vec<Bound>) -> Result<Bound> {
    let types: Vec<DataType> = elems.iter().map(|e| e.ty.clone()).collect();
    let element = if types.is_empty() {
        DataType::Nothing
    } else {
        least_supertype(&types, SupertypeMode::Variant)?
    };
    let ty = DataType::array(element.clone());
    let constant = all_constant(&elems);
    let mut items = Vec::with_capacity(elems.len());
    for e in elems {
        items.push(convert(e, &element)?);
    }
    if let Some(values) = items
        .iter()
        .map(|e| e.value.clone())
        .collect::<Option<Vec<Value>>>()
    {
        return Ok(Bound::known(Value::Array(values.into()), ty));
    }
    Ok(Bound::with_constness(
        EvalExpr::Array(exprs(items)),
        ty,
        constant,
    ))
}

/**
 * `INTERVAL expr unit`: the engine's `to_interval_<unit>(expr)`.
 *
 * # Errors
 *
 * The errors of the conversion function for the operand's type.
 */
pub(crate) fn bind_interval(
    scope: &Scope,
    ctx: &mut PlanCtx,
    expr: &Expr,
    unit: IntervalKind,
) -> Result<Bound> {
    let operand = bind_typed(scope, ctx, expr)?;
    let name = format!("to_interval_{}", unit.name().to_ascii_lowercase());
    call_function(scope, ctx, &name, vec![operand], Collation::Binary)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(name: &str) -> DataType {
        DataType::from_name(name).unwrap()
    }

    fn column(ty: &str) -> Bound {
        Bound::new(EvalExpr::Column(0), t(ty))
    }

    fn string(s: &str) -> Bound {
        Bound::known(Value::string(s), DataType::String)
    }

    #[test]
    fn a_string_compared_with_an_integer_reads_as_the_integer() {
        let b = compare(
            ComparisonOp::Equals,
            false,
            Collation::Binary,
            column("UInt8"),
            string("7"),
        )
        .unwrap();
        let EvalExpr::Compare { right, .. } = &b.expr else {
            panic!("expected a comparison, got {:?}", b.expr)
        };
        assert!(matches!(**right, EvalExpr::Literal(Value::UInt64(7))));
        assert_eq!(b.ty, DataType::UInt8);
    }

    #[test]
    fn a_string_out_of_the_range_folds_the_comparison() {
        let fold = |op, ty: &str| {
            compare(op, false, Collation::Binary, column(ty), string("300")).unwrap()
        };
        assert_eq!(
            fold(ComparisonOp::Equals, "UInt8").value,
            Some(Value::UInt64(0))
        );
        assert_eq!(
            fold(ComparisonOp::NotEquals, "UInt8").value,
            Some(Value::UInt64(1))
        );
        assert_eq!(
            fold(ComparisonOp::Less, "UInt8").value,
            Some(Value::UInt64(0))
        );
        // A NULL row stays NULL.
        let nullable = fold(ComparisonOp::Equals, "Nullable(UInt8)");
        assert!(matches!(nullable.expr, EvalExpr::Case { .. }));
        assert_eq!(nullable.ty.to_string(), "Nullable(UInt8)");
    }

    #[test]
    fn a_string_that_is_no_value_is_a_type_mismatch() {
        for (ty, s) in [
            ("UInt8", "a"),
            ("UInt8", "-1"),
            ("UInt8", "1.0"),
            ("UInt8", "-"),
            ("UInt8", " "),
            ("Date", "2020-01-01 10:00:00"),
        ] {
            let err = compare(
                ComparisonOp::Equals,
                false,
                Collation::Binary,
                column(ty),
                string(s),
            )
            .unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::TypeMismatch, "{ty} = '{s}'");
        }
        // whose reader reaches the end of the text before a digit.
        for (ty, s) in [("UInt8", ""), ("Int8", "-"), ("Int128", "")] {
            let err = compare(
                ComparisonOp::Equals,
                false,
                Collation::Binary,
                column(ty),
                string(s),
            )
            .unwrap_err();
            assert_eq!(
                err.error_code(),
                ErrorCode::AttemptToReadAfterEof,
                "{ty} = '{s}'"
            );
        }
        let err = compare(
            ComparisonOp::Equals,
            false,
            Collation::Binary,
            column("UInt8"),
            string("a"),
        )
        .unwrap_err();
        assert_eq!(err.message(), "Cannot convert string 'a' to type UInt8");
    }

    #[test]
    fn a_decimal_reads_at_its_own_scale_and_overflows() {
        assert_eq!(
            read_string_literal(&t("Decimal(9, 2)"), b"1.5000001").unwrap(),
            Some(Value::Int64(150))
        );
        let err = read_string_literal(&t("Decimal(9, 2)"), b"100000000").unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::DecimalOverflow);
    }

    #[test]
    fn an_in_list_drops_nulls_and_values_out_of_range_and_sorts() {
        let items = vec![
            string("300"),
            Bound::known(Value::UInt64(5), DataType::UInt8),
            string("1"),
            string("5"),
        ];
        let items = [
            items,
            vec![Bound::known(Value::Null, DataType::Nothing.make_nullable())],
        ]
        .concat();
        let (set, rest) = in_set(DataType::UInt8, Collation::Binary, items).unwrap();
        assert_eq!(&*set.values, &[Value::UInt64(1), Value::UInt64(5)]);
        assert!(rest.is_empty());
    }

    #[test]
    fn incompatible_operands_fail_when_planned() {
        let err = compare(
            ComparisonOp::Equals,
            false,
            Collation::Binary,
            column("String"),
            column("UInt8"),
        )
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::NoCommonType);
        let err = arithmetic(ArithmeticOp::Plus, column("String"), column("UInt8")).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::IllegalTypeOfArgument);
    }

    #[test]
    fn constants_fold_and_a_failing_one_fails_outside_a_skipped_branch() {
        let one = Bound::known(Value::UInt64(1), DataType::UInt8);
        let sum = arithmetic(ArithmeticOp::Plus, one.clone(), one.clone()).unwrap();
        assert_eq!(
            (sum.value, sum.ty),
            (Some(Value::UInt64(2)), DataType::UInt16)
        );
        // `1 % 0` fails the statement.
        let zero = Bound::known(Value::UInt64(0), DataType::UInt8);
        let err = arithmetic(ArithmeticOp::Modulo, one.clone(), zero.clone()).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::IllegalDivision);
        // In a skipped branch it stays an operator node, which never runs.
        let rem = in_skipped_branch(|| arithmetic(ArithmeticOp::Modulo, one, zero)).unwrap();
        assert!(rem.constant && rem.value.is_none());
        assert!(matches!(rem.expr, EvalExpr::Arith { .. }));
    }

    #[test]
    fn leading_constant_conditions_select_a_branch() {
        let known = |v: u64| Bound::known(Value::UInt64(v), DataType::UInt8);
        let column = || Bound::new(EvalExpr::Column(0), DataType::UInt8);
        // if(1, 1, 300): the first branch, of the type of both.
        let b = bind_if(vec![
            known(1),
            known(1),
            Bound::known(Value::UInt64(300), DataType::UInt16),
        ])
        .unwrap();
        assert_eq!((b.value, b.ty), (Some(Value::UInt64(1)), DataType::UInt16));
        // multiIf(0, 5, 0, 6, 7): every condition false, the ELSE.
        let b = bind_if(vec![known(0), known(5), known(0), known(6), known(7)]).unwrap();
        assert_eq!(b.value, Some(Value::UInt64(7)));
        // A NULL condition is not true.
        let null = Bound::known(Value::Null, DataType::Nothing.make_nullable());
        assert_eq!(
            bind_if(vec![null, known(5), known(7)]).unwrap().value,
            Some(Value::UInt64(7))
        );
        // A condition that is not a constant leaves the conditional to run per row.
        let b = bind_if(vec![column(), known(5), known(1), known(6), known(7)]).unwrap();
        assert!(matches!(b.expr, EvalExpr::Case { .. }));
        assert_eq!(Leading::False.after(0, &column()), (Leading::Open, false));
        assert_eq!(Leading::False.after(1, &known(0)), (Leading::False, true));
        assert_eq!(Leading::Open.after(1, &known(1)), (Leading::Open, false));
        assert_eq!(
            Leading::Taken(0).after(1, &column()),
            (Leading::Taken(0), true)
        );
    }

    #[test]
    fn a_case_without_else_over_an_array_is_a_variant() {
        // The implicit `ELSE NULL` has no common type with an array, which cannot be
        // `Nullable`, so under `use_variant_as_common_type = 1` the result is a `Variant`
        // whose missing branch is NULL (the engine: `Variant(Array(UInt8))`).
        let cond = Bound::new(EvalExpr::Column(0), DataType::UInt8);
        let then = Bound::known(
            Value::Array(Box::new([Value::UInt64(1)])),
            t("Array(UInt8)"),
        );
        let b = bind_if(vec![cond, then]).unwrap();
        assert_eq!(b.ty.to_string(), "Variant(Array(UInt8))");
    }

    #[test]
    fn coalesce_drops_always_null_arguments_before_non_nullable_composites() {
        let null_lit = Bound::known(Value::Null, DataType::Nothing.make_nullable());
        let null_col = Bound::new(EvalExpr::Column(0), DataType::Nothing.make_nullable());
        let arr = Bound::known(
            Value::Array(Box::new([Value::UInt64(1), Value::UInt64(2)])),
            t("Array(UInt8)"),
        );
        let bound =
            bind_coalesce(ConditionalOp::Coalesce, vec![null_lit.clone(), arr.clone()]).unwrap();
        assert_eq!(bound.ty, t("Array(UInt8)"));
        assert_eq!(bound.value, arr.value);

        let bound = bind_coalesce(ConditionalOp::IfNull, vec![null_col, arr.clone()]).unwrap();
        assert_eq!(bound.ty, t("Array(UInt8)"));
        assert_eq!(bound.value, arr.value);

        let all_null =
            bind_coalesce(ConditionalOp::Coalesce, vec![null_lit.clone(), null_lit]).unwrap();
        assert_eq!(all_null.ty, DataType::Nothing.make_nullable());
        assert_eq!(all_null.value, Some(Value::Null));
    }
}
