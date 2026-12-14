/*!
 * The result types of the predicates and conditionals: the comparisons
 * ([`comparison_result_type`]), `and`/`or`/`xor`/`not` ([`logical_result_type`]),
 * `like` ([`like_result_type`]), `is_null`/`is_not_null` ([`null_check_result_type`]), and
 * `if`, `multiIf`, `coalesce`, `ifNull`, `nullIf` ([`conditional_result_type`]).
 *
 * Each function applies its own wrapper defaults (see
 * [`FunctionDefaults`]):
 *
 * - a comparison takes two numbers (not a date with a number), anything with a string
 *   (the string converts at run time), two dates or date-times of one family, two
 *   `UUID`s, two IP addresses, two equal `Enum`s, two tuples of one size (compared
 *   element by element), two types with a common supertype, or two arrays whose
 *   elements compare; it returns `UInt8`, `Nullable(UInt8)` when an element comparison
 *   of a tuple can be NULL. An `AggregateFunction` state never compares, a `QBit` only
 *   for equality;
 * - `and` and `or` take numbers and `Bool`, look through `LowCardinality` and
 *   `Nullable` themselves, and return `UInt8` (`Bool` when an argument is), `Nullable`
 *   when an argument can be NULL; `xor` and `not` take the same and follow the default
 *   rules;
 * - `like` takes a string or an `Enum` and a string pattern;
 * - `is_null` and `is_not_null` take any type and return `UInt8`;
 * - `if` and `multiIf` return the least supertype of their branches (a `Variant` when
 *   there is none), `coalesce` the supertype of its arguments up to the first that
 *   cannot be NULL, `ifNull` the supertype of its first argument without `Nullable` and
 *   its second, and `nullIf` its first argument made `Nullable`; `if` and `multiIf`
 *   never return `LowCardinality`, the other three follow its default rule.
 */

use std::sync::Arc;

use super::function::{ArgType, FunctionDefaults};
use super::supertype::{SupertypeMode, least_supertype};
use super::{DataType, TupleDef};
use crate::{Error, ErrorCode, Result};

/** A comparison operator. All six take the same argument types. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ComparisonOp {
    /** `a = b`. */
    Equals,
    /** `a != b`, `a <> b`. */
    NotEquals,
    /** `a < b`. */
    Less,
    /** `a > b`. */
    Greater,
    /** `a <= b`. */
    LessOrEquals,
    /** `a >= b`. */
    GreaterOrEquals,
}

impl ComparisonOp {
    /** Every comparison operator. */
    pub const ALL: [ComparisonOp; 6] = [
        ComparisonOp::Equals,
        ComparisonOp::NotEquals,
        ComparisonOp::Less,
        ComparisonOp::Greater,
        ComparisonOp::LessOrEquals,
        ComparisonOp::GreaterOrEquals,
    ];

    /** The engine function the operator is: `equals`, `less`, .... */
    pub fn function_name(self) -> &'static str {
        match self {
            ComparisonOp::Equals => "equals",
            ComparisonOp::NotEquals => "notEquals",
            ComparisonOp::Less => "less",
            ComparisonOp::Greater => "greater",
            ComparisonOp::LessOrEquals => "lessOrEquals",
            ComparisonOp::GreaterOrEquals => "greaterOrEquals",
        }
    }
}

/**
 * The type of comparing `left` with `right` by `op`.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when the two types do not compare, e.g. `Date` with
 * `UInt16`, `UUID` with `UInt128`, or `Array(UInt8)` with `Array(String)`.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{comparison_result_type, ArgType, ComparisonOp, DataType, ErrorCode};
 *
 * let t = |s: &str| DataType::from_name(s).unwrap();
 * let compare = |a: &str, b: &str| {
 *     comparison_result_type(ComparisonOp::Less, ArgType::column(&t(a)), ArgType::column(&t(b)))
 * };
 * assert_eq!(compare("Int32", "Float64").unwrap().to_string(), "UInt8");
 * assert_eq!(compare("Nullable(String)", "UInt8").unwrap().to_string(), "Nullable(UInt8)");
 * assert_eq!(compare("Dynamic", "UInt8").unwrap().to_string(), "Nullable(UInt8)");
 * assert_eq!(compare("Date", "UInt16").unwrap_err().error_code(), ErrorCode::IllegalTypeOfArgument);
 * ```
 */
pub fn comparison_result_type(
    op: ComparisonOp,
    left: ArgType<'_>,
    right: ArgType<'_>,
) -> Result<DataType> {
    FunctionDefaults::fixed(DataType::UInt8).resolve(op.function_name(), &[left, right], &|args| {
        comparison(op, &args[0], &args[1])
    })
}

/**
 * A comparison over types the defaults have unwrapped.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for a type that does not compare (an `AggregateFunction`
 * at any depth, a `QBit` at any depth for an order), for a pair that compares neither
 * by kind nor through a strict common type, and for two arrays without a common type
 * whose elements do not compare to `UInt8` (see [`arrays_compare_by_element`]).
 */
pub(crate) fn comparison(op: ComparisonOp, a: &DataType, b: &DataType) -> Result<DataType> {
    let name = op.function_name();
    let equality = matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals);
    if !compares(a, equality) || !compares(b, equality) {
        let how = if equality {
            "comparable for equality"
        } else {
            "comparable"
        };
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "Illegal types of arguments (`{a}`, `{b}`) of function `{name}`, because some of them are not {how}"
            ),
        ));
    }
    let both_numbers = represented_by_number(a) && represented_by_number(b);
    let has_date = matches!(a, DataType::Date | DataType::Date32)
        || matches!(b, DataType::Date | DataType::Date32);
    let (left_tuple, right_tuple) = (as_tuple(a), as_tuple(b));
    let allowed = (both_numbers && !has_date)
        || a.is_string_or_fixed_string()
        || b.is_string_or_fixed_string()
        // A date or date-time compares as it is only with one of its own family.
        || (a.is_date_or_date_time() && std::mem::discriminant(a) == std::mem::discriminant(b))
        || (*a == DataType::Uuid && *b == DataType::Uuid)
        || (is_ip(a) && is_ip(b))
        || (a.is_enum() && b.is_enum() && a == b)
        || matches!((left_tuple, right_tuple), (Some(x), Some(y)) if x.elements.len() == y.elements.len())
        || a == b;
    if !allowed && least_supertype(&[a.clone(), b.clone()], SupertypeMode::Strict).is_err() {
        if let (DataType::Array(x), DataType::Array(y)) = (a, b)
            && arrays_compare_by_element(op, x, y)?
        {
            return Ok(DataType::UInt8);
        }
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!("Illegal types of arguments (`{a}`, `{b}`) of function `{name}`"),
        ));
    }
    // A tuple compares element by element, each pair with the full defaults the tuple as
    // a whole does not get. A string compared with a tuple is read as that tuple at run
    // time, so each element compares with the string.
    let elements: Vec<(&DataType, &DataType)> = match (left_tuple, right_tuple) {
        (Some(x), Some(y)) => x.elements.iter().zip(y.elements.iter()).collect(),
        (Some(x), None) if b.is_string_or_fixed_string() => {
            x.elements.iter().map(|e| (e, b)).collect()
        }
        (None, Some(y)) if a.is_string_or_fixed_string() => {
            y.elements.iter().map(|e| (a, e)).collect()
        }
        _ => Vec::new(),
    };
    let mut nullable = false;
    for (e, f) in elements {
        let element = comparison_result_type(op, ArgType::column(e), ArgType::column(f))?;
        // An element comparison that can be NULL, is NULL, or has no value makes the
        // tuple's comparison `Nullable`.
        nullable |= element.is_nullable_or_lc_nullable() || matches!(element, DataType::Nothing);
    }
    Ok(if nullable {
        DataType::Nullable(Arc::new(DataType::UInt8))
    } else {
        DataType::UInt8
    })
}

/**
 * Whether two arrays of the element types `x` and `y`, which have no common type,
 * compare element by element (`Array(Int64)` with `Array(UInt64)`): the elements
 * without `LowCardinality` and `Nullable` compare to `UInt8` (or, for `=` and `!=`,
 * `Nullable(UInt8)`: an array compares its elements NULL-safe), no aligned position
 * pairs a string with a non-string, and no element holds a `Nothing` outside a
 * `Nullable(Nothing)`.
 *
 * # Errors
 *
 * The element comparison's own errors.
 */
fn arrays_compare_by_element(op: ComparisonOp, x: &DataType, y: &DataType) -> Result<bool> {
    let element = comparison(op, x.base(), y.base())?;
    let equality = matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals);
    let element_ok =
        element == DataType::UInt8 || (equality && *element.remove_nullable() == DataType::UInt8);
    Ok(element_ok
        && !string_against_non_string(x, y)
        && !has_undecidable_nothing(x)
        && !has_undecidable_nothing(y))
}

/**
 * True when some position aligned through arrays and equal-sized tuples pairs a string
 * with a non-string. An `IPv6` with
 * a `FixedString(16)` is not such a pair: the string is the address's bytes.
 */
fn string_against_non_string(left: &DataType, right: &DataType) -> bool {
    let (l, r) = (left.base(), right.base());
    match (l, r) {
        (DataType::Array(x), DataType::Array(y)) => string_against_non_string(x, y),
        (DataType::Tuple(x), DataType::Tuple(y)) => {
            x.elements.len() == y.elements.len()
                && x.elements
                    .iter()
                    .zip(y.elements.iter())
                    .any(|(e, f)| string_against_non_string(e, f))
        }
        _ => {
            let fixed16 = DataType::FixedString(16);
            if (*l == DataType::IPv6 && *r == fixed16) || (*r == DataType::IPv6 && *l == fixed16) {
                return false;
            }
            l.is_string_or_fixed_string() != r.is_string_or_fixed_string()
        }
    }
}

/**
 * True when `t` is, or holds in a tuple, a `Nothing` that is not `Nullable(Nothing)`:
 * a position with no value to compare.
 */
fn has_undecidable_nothing(t: &DataType) -> bool {
    match t.remove_low_cardinality() {
        DataType::Nothing => true,
        DataType::Nullable(inner) => **inner != DataType::Nothing && has_undecidable_nothing(inner),
        DataType::Tuple(def) => def.elements.iter().any(has_undecidable_nothing),
        _ => false,
    }
}

impl DataType {
    /**
     * Whether values of the type have an order: not an
     * `AggregateFunction` state or a `QBit`, at any depth. An `ORDER BY` key, `min`, and
     * `max` need one.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::DataType;
     *
     * let comparable = |s: &str| DataType::from_name(s).unwrap().is_comparable();
     * assert!(comparable("Array(Nullable(String))"));
     * assert!(!comparable("Tuple(UInt8, AggregateFunction(sum, UInt64))"));
     * ```
     */
    pub fn is_comparable(&self) -> bool {
        compares(self, false)
    }
}

/**
 * Whether values of `t` compare: never an `AggregateFunction` state, and for an order
 * (`equality` false) never a `QBit`, at any depth (the engine's `isComparable` and
 * `isComparableForEquality`).
 */
fn compares(t: &DataType, equality: bool) -> bool {
    let refused = |t: &DataType| match t {
        DataType::AggregateFunction(_) => true,
        DataType::QBit(_) | DataType::Bitmap => !equality,
        _ => false,
    };
    let mut ok = !refused(t);
    t.for_each_child(&mut |c| ok &= !refused(c));
    ok
}

fn as_tuple(t: &DataType) -> Option<&TupleDef> {
    match t {
        DataType::Tuple(def) => Some(def),
        _ => None,
    }
}

/**
 * True for the types the engine stores as one number: integers, floats, `Bool`,
 * `Decimal`, the dates and times, `Enum`, `IPv4`, and intervals.
 */
fn represented_by_number(t: &DataType) -> bool {
    t.is_number()
        || t.is_decimal()
        || t.is_enum()
        || matches!(
            t,
            DataType::Bool
                | DataType::Date
                | DataType::Date32
                | DataType::DateTime(_)
                | DataType::DateTime64(..)
                | DataType::Time
                | DataType::Time64(_)
                | DataType::IPv4
                | DataType::Interval(_)
        )
}

/** True for `IPv4` and `IPv6`. */
fn is_ip(t: &DataType) -> bool {
    matches!(t, DataType::IPv4 | DataType::IPv6)
}

/** A logical function. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LogicalOp {
    /** `a AND b AND ...`. */
    And,
    /** `a OR b OR ...`. */
    Or,
    /** `xor(a, b, ...)`. */
    Xor,
    /** `NOT a`. */
    Not,
}

impl LogicalOp {
    /** The engine function the operator is: `and`, `or`, `xor`, or `not`. */
    pub fn function_name(self) -> &'static str {
        match self {
            LogicalOp::And => "and",
            LogicalOp::Or => "or",
            LogicalOp::Xor => "xor",
            LogicalOp::Not => "not",
        }
    }
}

/**
 * The type of the logical function `op` over `args` (one for `Not`, two or more for the
 * others).
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for an argument that is not an integer of up to 64 bits,
 * `Float32`, `Float64`, or `Bool` (a string, a `Decimal`, a date, `Int128`, ...), or a
 * `Variant` or `Dynamic` argument to `and` or `or`.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{logical_result_type, ArgType, DataType, LogicalOp};
 *
 * let t = |s: &str| DataType::from_name(s).unwrap();
 * let (n, null) = (t("UInt8"), t("Nullable(Nothing)"));
 * let and = logical_result_type(LogicalOp::And, &[ArgType::column(&n), ArgType::constant(&null)]).unwrap();
 * assert_eq!(and.to_string(), "Nullable(UInt8)");
 * let not = logical_result_type(LogicalOp::Not, &[ArgType::constant(&null)]).unwrap();
 * assert_eq!(not.to_string(), "Nullable(Nothing)");
 * ```
 */
pub fn logical_result_type(op: LogicalOp, args: &[ArgType<'_>]) -> Result<DataType> {
    logical_defaults(op).resolve(op.function_name(), args, &|types| logical(op, types))
}

/**
 * The wrapper defaults of the logical function `op`: none for `and` and `or`, which see
 * NULL and `LowCardinality` themselves (`x AND NULL` is not always NULL: `0 AND NULL`
 * is 0), and all for `xor` and `not`.
 */
pub(crate) fn logical_defaults(op: LogicalOp) -> FunctionDefaults {
    match op {
        LogicalOp::And | LogicalOp::Or => FunctionDefaults::none(),
        LogicalOp::Xor | LogicalOp::Not => FunctionDefaults::fixed(DataType::UInt8),
    }
}

/** The logical function `op` over types its [`logical_defaults`] have unwrapped. */
pub(crate) fn logical(op: LogicalOp, types: &[DataType]) -> Result<DataType> {
    let name = op.function_name();
    let mut nullable = false;
    let mut boolean = false;
    for (i, t) in types.iter().enumerate() {
        // `and` and `or` see the wrappers; for `xor` and `not` the defaults removed them.
        let base = t.base();
        let taken = is_native_number(base)
            || (matches!(op, LogicalOp::And | LogicalOp::Or) && *base == DataType::Nothing);
        if !taken {
            return Err(illegal_argument(name, i, t));
        }
        nullable |= t.is_nullable_or_lc_nullable();
        boolean |= *base == DataType::Bool;
    }
    let result = if boolean {
        DataType::Bool
    } else {
        DataType::UInt8
    };
    Ok(if nullable {
        DataType::Nullable(Arc::new(result))
    } else {
        result
    })
}

/**
 * Check that a value of `ty` can be a filter, the condition of the clause `clause`
 * (`WHERE`, `HAVING`, ...): a native number (an integer of up to 64 bits, `Float32`,
 * `Float64`, `Bool`), maybe `Nullable` or `LowCardinality`, or `NULL`. A row passes
 * when its value is true by [`truth`](crate::truth).
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for any other type: a string, a date, a `Decimal`, a wide
 * integer, a `Variant`, `Dynamic`, ....
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{check_filter_type, DataType, ErrorCode};
 *
 * let check = |s: &str| check_filter_type(&DataType::from_name(s).unwrap(), "WHERE").map_err(|e| e.error_code());
 * assert!(check("Nullable(Float64)").is_ok());
 * assert!(check("LowCardinality(UInt8)").is_ok());
 * assert_eq!(check("Date"), Err(ErrorCode::IllegalTypeOfArgument));
 * assert_eq!(check("Int128"), Err(ErrorCode::IllegalTypeOfArgument));
 * ```
 */
pub fn check_filter_type(ty: &DataType, clause: &str) -> Result<()> {
    let base = ty.base();
    if is_native_number(base) || *base == DataType::Nothing {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::IllegalTypeOfArgument,
        format!("Invalid type for filter in {clause}: {ty}"),
    ))
}

/**
 * True for the types a logical function takes as a truth value: the integers up to 64
 * bits, `Float16`, `Float32`, `Float64`, and `Bool`. The wide
 * integers and `BFloat16` are not.
 */
fn is_native_number(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Bool
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
    )
}

/** `Illegal type (T) of N argument of function f`, N counting from 1. */
fn illegal_argument(name: &str, index: usize, t: &DataType) -> Error {
    Error::new(
        ErrorCode::IllegalTypeOfArgument,
        format!(
            "Illegal type ({t}) of {} argument of function {name}",
            index + 1
        ),
    )
}

/**
 * The type of `haystack LIKE pattern` (`negated` for `NOT LIKE`).
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when `haystack` is not a `String`, `FixedString`, or
 * `Enum` (matched by its element names), or `pattern` is not a `String`.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{like_result_type, ArgType, DataType};
 *
 * let t = |s: &str| DataType::from_name(s).unwrap();
 * let (s, p) = (t("LowCardinality(String)"), t("String"));
 * let like = like_result_type(false, ArgType::column(&s), ArgType::constant(&p)).unwrap();
 * assert_eq!(like.to_string(), "LowCardinality(UInt8)");
 * assert!(like_result_type(false, ArgType::column(&t("UInt8")), ArgType::constant(&p)).is_err());
 * ```
 */
pub fn like_result_type(
    negated: bool,
    haystack: ArgType<'_>,
    pattern: ArgType<'_>,
) -> Result<DataType> {
    let name = like_name(negated);
    FunctionDefaults::fixed(DataType::UInt8)
        .resolve(name, &[haystack, pattern], &|args| like(name, args))
}

/** The function name of `LIKE` (`negated` for `NOT LIKE`), for messages. */
pub(crate) fn like_name(negated: bool) -> &'static str {
    if negated { "notLike" } else { "like" }
}

/**
 * The type of the function `name` (`like` or `notLike`) over the plain types `args`,
 * a haystack and a pattern: `UInt8`.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` as for [`like_result_type`].
 */
pub(crate) fn like(name: &str, args: &[DataType]) -> Result<DataType> {
    if !(args[0].is_string_or_fixed_string() || args[0].is_enum()) {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!("Illegal type {} of argument of function {name}", args[0]),
        ));
    }
    if args[1] != DataType::String {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "Illegal type {} of second argument of function {name}",
                args[1]
            ),
        ));
    }
    Ok(DataType::UInt8)
}

/** Whether NULL set members match IN subjects; disabled as the engine's `transform_null_in = 0`. */
pub const IN_MATCH_NULLS: bool = false;

/**
 * The type of `subject IN set` and `subject NOT IN set` with [`IN_MATCH_NULLS`] disabled
 * over a value list or a subquery: `UInt8`, made
 * `Nullable` when the subject can be NULL (a `Nullable` or `Variant` subject) and
 * `LowCardinality` when the subject is; `Nullable(Nothing)` for a NULL subject. Only
 * the subject decides the type: the set's values are converted to the subject's type,
 * which is a check on each constant value, not on its type.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for a `Dynamic` subject, whose values have no one type
 * to convert the set to.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{in_result_type, ArgType, DataType, ErrorCode};
 *
 * let t = |s: &str| DataType::from_name(s).unwrap();
 * let of = |s: &str| in_result_type(ArgType::column(&t(s)));
 * assert_eq!(of("UInt8").unwrap().to_string(), "UInt8");
 * assert_eq!(of("Nullable(String)").unwrap().to_string(), "Nullable(UInt8)");
 * assert_eq!(of("LowCardinality(String)").unwrap().to_string(), "LowCardinality(UInt8)");
 * assert_eq!(of("Dynamic").unwrap_err().error_code(), ErrorCode::IllegalTypeOfArgument);
 * ```
 */
pub fn in_result_type(subject: ArgType<'_>) -> Result<DataType> {
    if matches!(
        subject.ty.remove_low_cardinality(),
        DataType::Dynamic { .. }
    ) {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!("Illegal type {} of argument of function in", subject.ty),
        ));
    }
    FunctionDefaults::fixed(DataType::UInt8).resolve("is_in", &[subject], &|_| Ok(DataType::UInt8))
}

/**
 * The type of `is_null(arg)` and `is_not_null(arg)`: `UInt8` for every argument type.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{null_check_result_type, ArgType, DataType};
 *
 * let t = DataType::from_name("LowCardinality(Nullable(String))").unwrap();
 * assert_eq!(null_check_result_type(ArgType::column(&t)), DataType::UInt8);
 * ```
 */
pub fn null_check_result_type(_arg: ArgType<'_>) -> DataType {
    DataType::UInt8
}

/** A conditional function. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConditionalOp {
    /** `if(cond, then, else)`. */
    If,
    /** `multiIf(cond1, then1, cond2, then2, ..., else)`, which `CASE` is. */
    MultiIf,
    /** `coalesce(a, b, ...)`: the first argument that is not NULL. */
    Coalesce,
    /** `ifNull(a, b)`: `a` unless it is NULL, else `b`. */
    IfNull,
    /** `nullIf(a, b)`: NULL when `a = b`, else `a`. */
    NullIf,
}

impl ConditionalOp {
    /** The engine function: `if`, `multiIf`, `coalesce`, `ifNull`, or `nullIf`. */
    pub fn function_name(self) -> &'static str {
        match self {
            ConditionalOp::If => "if",
            ConditionalOp::MultiIf => "multiIf",
            ConditionalOp::Coalesce => "coalesce",
            ConditionalOp::IfNull => "ifNull",
            ConditionalOp::NullIf => "nullIf",
        }
    }
}

/**
 * The type of the conditional function `op` over `args`. For `If` the arguments are
 * the condition and the two branches; for `MultiIf` the condition-branch pairs and the
 * last branch.
 *
 * # Errors
 *
 * * `ILLEGAL_TYPE_OF_ARGUMENT` - a condition is not `UInt8`, `Bool`, or NULL, or the
 *   first argument of `nullIf` cannot be inside `Nullable` (an array, a map, a
 *   `Variant`, `Dynamic`).
 * * `WRONG_ARGUMENT_COUNT` - `If` without three arguments, `MultiIf` without
 *   an odd number of at least three, `IfNull` or `NullIf` without two, `Coalesce`
 *   without one.
 * * `NO_COMMON_TYPE` - the branches have no common type, not even a `Variant` (more than
 *   255 member types).
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{conditional_result_type, ArgType, ConditionalOp, DataType};
 *
 * let t = |s: &str| DataType::from_name(s).unwrap();
 * let (c, a, b) = (t("UInt8"), t("UInt8"), t("Int8"));
 * let args = [ArgType::column(&c), ArgType::column(&a), ArgType::column(&b)];
 * assert_eq!(conditional_result_type(ConditionalOp::If, &args).unwrap().to_string(), "Int16");
 * let (x, y) = (t("Nullable(String)"), t("String"));
 * let coalesce = conditional_result_type(ConditionalOp::Coalesce, &[ArgType::column(&x), ArgType::column(&y)]);
 * assert_eq!(coalesce.unwrap().to_string(), "String");
 * ```
 */
pub fn conditional_result_type(op: ConditionalOp, args: &[ArgType<'_>]) -> Result<DataType> {
    let name = op.function_name();
    let count_error = || {
        Error::new(
            ErrorCode::WrongArgumentCount,
            format!(
                "Number of arguments for function {name} doesn't match: passed {}",
                args.len()
            ),
        )
    };
    match op {
        ConditionalOp::If | ConditionalOp::MultiIf => {
            // `if` and `multiIf` compute over full columns: LowCardinality is removed at
            // every depth and never comes back on the result (`if(c, LowCardinality(String),
            // 'b')` is `String`). They follow no other default either: a `Nothing` branch
            // only drops out of the supertype.
            let types: Vec<DataType> = args
                .iter()
                .map(|a| super::function::domain_storage(a.ty).remove_low_cardinality_recursive())
                .collect();
            if op == ConditionalOp::If {
                if types.len() != 3 {
                    return Err(count_error());
                }
                check_condition(name, 0, &types[0])?;
                return branches_supertype(&types[1..]);
            }
            if types.len() < 3 || types.len().is_multiple_of(2) {
                return Err(count_error());
            }
            let mut branches = Vec::with_capacity(types.len() / 2 + 1);
            for (i, pair) in types.chunks(2).enumerate() {
                match pair {
                    [cond, then] => {
                        check_condition(name, 2 * i, cond)?;
                        branches.push(then.clone());
                    }
                    [last] => branches.push(last.clone()),
                    _ => unreachable!("chunks of two"),
                }
            }
            branches_supertype(&branches)
        }
        ConditionalOp::Coalesce | ConditionalOp::IfNull | ConditionalOp::NullIf => {
            let arity_ok = match op {
                ConditionalOp::Coalesce => !args.is_empty(),
                _ => args.len() == 2,
            };
            if !arity_ok {
                return Err(count_error());
            }
            NULL_HANDLING.resolve(name, args, &|types| null_handling_result_type(op, types))
        }
    }
}

/**
 * The defaults of `coalesce`, `ifNull`, and `nullIf`: they see NULL, `Variant`, and
 * `Dynamic` themselves, but a `Nothing` argument gives `Nothing` and `LowCardinality`
 * follows the default rule (`coalesce(LowCardinality(String), 'b')` is
 * `LowCardinality(String)`; with a second non-constant column it is `String`).
 */
const NULL_HANDLING: FunctionDefaults = FunctionDefaults {
    nulls: false,
    nothing: true,
    low_cardinality: true,
    dynamic: None,
};

/** The rule of `coalesce`, `ifNull`, or `nullIf` over types without `LowCardinality`. */
fn null_handling_result_type(op: ConditionalOp, types: &[DataType]) -> Result<DataType> {
    match op {
        ConditionalOp::Coalesce => {
            // The arguments after the first that cannot hold NULL are never reached, and a
            // NULL argument contributes nothing.
            let mut reached: Vec<DataType> = Vec::with_capacity(types.len());
            for t in types {
                if t.is_only_null() {
                    continue;
                }
                reached.push(t.clone());
                if !can_contain_null(t) {
                    break;
                }
            }
            let Some(last) = reached.pop() else {
                return Ok(DataType::Nullable(Arc::new(DataType::Nothing)));
            };
            if reached.is_empty() {
                return Ok(last);
            }
            let last_nullable = last.is_nullable();
            let mut all: Vec<DataType> = reached
                .iter()
                .map(|t| t.remove_nullable().clone())
                .collect();
            all.push(last);
            let common = branches_supertype(&all)?;
            Ok(if last_nullable {
                common
            } else {
                common.remove_nullable().clone()
            })
        }
        ConditionalOp::IfNull => {
            if types[0].is_only_null() {
                return Ok(types[1].clone());
            }
            if !can_contain_null(&types[0]) {
                return Ok(types[0].clone());
            }
            branches_supertype(&[types[0].remove_nullable().clone(), types[1].clone()])
        }
        ConditionalOp::NullIf => {
            // The second argument only takes part in the comparison at run time; the type
            // is the first argument's, able to hold NULL.
            let first = &types[0];
            if first.is_nullable() {
                return Ok(first.clone());
            }
            if !first.can_be_inside_nullable() {
                return Err(Error::new(
                    ErrorCode::IllegalTypeOfArgument,
                    format!("Nested type {first} cannot be inside Nullable type"),
                ));
            }
            Ok(DataType::Nullable(Arc::new(first.clone())))
        }
        ConditionalOp::If | ConditionalOp::MultiIf => {
            unreachable!("the caller handles if and multiIf")
        }
    }
}

/** A condition of `if`/`multiIf` is `UInt8`, `Bool`, or NULL, possibly `Nullable` or `LowCardinality`. */
fn check_condition(name: &str, index: usize, t: &DataType) -> Result<()> {
    let base = t.base();
    if matches!(base, DataType::UInt8 | DataType::Bool | DataType::Nothing) {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::IllegalTypeOfArgument,
        format!(
            "Illegal type {t} of argument (condition) {} of function {name}. Must be UInt8.",
            index + 1
        ),
    ))
}

/** The least supertype of branch types, a `Variant` when there is no lossless one. */
fn branches_supertype(types: &[DataType]) -> Result<DataType> {
    least_supertype(types, SupertypeMode::Variant)
}

/**
 * True when a value of `t` can be NULL: `Nullable`, and `Variant` and `Dynamic`, which
 * hold NULL as a value of their own. `coalesce` and `ifNull` read on past such an
 * argument.
 */
fn can_contain_null(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Nullable(_) | DataType::Variant(_) | DataType::Dynamic { .. }
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(s: &str) -> DataType {
        DataType::from_name(s).unwrap()
    }

    fn conditional(op: ConditionalOp, args: &[ArgType<'_>]) -> String {
        conditional_result_type(op, args).unwrap().to_string()
    }

    // The golden matrix holds only non-constant columns; these cases, checked against
    // the reference engine (26.8), cover constants and `Nothing`.

    #[test]
    fn null_handling_conditionals_keep_low_cardinality_with_constants() {
        let (lc, lcn, s) = (
            t("LowCardinality(String)"),
            t("LowCardinality(Nullable(String))"),
            t("String"),
        );
        let null = t("Nullable(Nothing)");
        use ConditionalOp::*;
        assert_eq!(
            conditional(Coalesce, &[ArgType::column(&lcn), ArgType::constant(&s)]),
            "LowCardinality(String)"
        );
        assert_eq!(
            conditional(Coalesce, &[ArgType::column(&lcn), ArgType::constant(&null)]),
            "LowCardinality(Nullable(String))"
        );
        assert_eq!(
            conditional(Coalesce, &[ArgType::constant(&null), ArgType::column(&lc)]),
            "LowCardinality(String)"
        );
        assert_eq!(
            conditional(Coalesce, &[ArgType::column(&lcn), ArgType::column(&lc)]),
            "String"
        );
        assert_eq!(
            conditional(IfNull, &[ArgType::column(&lc), ArgType::constant(&s)]),
            "LowCardinality(String)"
        );
        assert_eq!(
            conditional(IfNull, &[ArgType::column(&lcn), ArgType::column(&lcn)]),
            "Nullable(String)"
        );
        assert_eq!(
            conditional(NullIf, &[ArgType::column(&lc), ArgType::constant(&s)]),
            "LowCardinality(Nullable(String))"
        );
        let array = t("Array(LowCardinality(String))");
        assert_eq!(
            conditional(Coalesce, &[ArgType::column(&array)]),
            "Array(String)"
        );
    }

    #[test]
    fn if_never_returns_low_cardinality() {
        let (c, lc, s) = (t("UInt8"), t("LowCardinality(String)"), t("String"));
        let args = [
            ArgType::constant(&c),
            ArgType::column(&lc),
            ArgType::constant(&s),
        ];
        assert_eq!(conditional(ConditionalOp::If, &args), "String");
        assert_eq!(conditional(ConditionalOp::MultiIf, &args), "String");
    }

    #[test]
    fn nothing_absorbs_the_null_handling_conditionals_but_not_if() {
        let (nothing, n, c) = (t("Nothing"), t("UInt8"), t("UInt8"));
        use ConditionalOp::*;
        assert_eq!(
            conditional(
                Coalesce,
                &[ArgType::column(&nothing), ArgType::constant(&n)]
            ),
            "Nothing"
        );
        assert_eq!(
            conditional(
                Coalesce,
                &[ArgType::constant(&n), ArgType::column(&nothing)]
            ),
            "Nothing"
        );
        assert_eq!(
            conditional(IfNull, &[ArgType::column(&nothing), ArgType::constant(&n)]),
            "Nothing"
        );
        assert_eq!(
            conditional(NullIf, &[ArgType::column(&nothing), ArgType::constant(&n)]),
            "Nothing"
        );
        let args = [
            ArgType::column(&c),
            ArgType::column(&nothing),
            ArgType::constant(&n),
        ];
        assert_eq!(conditional(If, &args), "UInt8");
        let compare = comparison_result_type(
            ComparisonOp::Equals,
            ArgType::column(&nothing),
            ArgType::constant(&n),
        );
        assert_eq!(compare.unwrap().to_string(), "Nothing");
    }

    #[test]
    fn wrong_argument_counts() {
        let n = t("UInt8");
        let one = [ArgType::column(&n)];
        for op in [
            ConditionalOp::If,
            ConditionalOp::MultiIf,
            ConditionalOp::IfNull,
            ConditionalOp::NullIf,
        ] {
            assert_eq!(
                conditional_result_type(op, &one).unwrap_err().error_code(),
                ErrorCode::WrongArgumentCount
            );
        }
        assert_eq!(
            conditional_result_type(ConditionalOp::Coalesce, &[])
                .unwrap_err()
                .error_code(),
            ErrorCode::WrongArgumentCount
        );
    }
}
