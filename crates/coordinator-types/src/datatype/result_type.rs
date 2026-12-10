/*!
 * The result types of the arithmetic and bitwise operators: [`binary_result_type`] and
 * [`unary_result_type`], `plus`, `minus`, `multiply`, `divide`,
 * `intDiv`, `modulo`, `bit_and`, `bit_or`, `bit_xor`, `bit_shift_left`, `bit_shift_right`,
 * `negate`, `abs`, and `bit_not`.
 *
 * The rules are the engine's, in the order the engine tries them:
 *
 * - numbers follow `NumberTraits`: addition and multiplication widen to the next size
 *   (`UInt8 + UInt8` is `UInt16`), subtraction is signed (`UInt32 - UInt32` is
 *   `Int64`), `/` is `Float64`, `intDiv` keeps the dividend's size, `%` the divisor's;
 *   128- and 256-bit integers do not mix with floats, nor with `BFloat16` at all;
 * - a `Decimal` keeps its scale with an integer, widens with another `Decimal`
 *   (`Decimal(9, 2) * Decimal(18, 4)` is `Decimal(18, 6)`), and gives `Float64` with
 *   a float;
 * - a date or time plus or minus a number or an interval moves the value
 *   (`Date + IntervalHour` is `DateTime`), two of the same kind subtract to a count
 *   (`Date - Date` is `Int32`, `DateTime64(3) - DateTime` is `Decimal(18, 3)`), and a
 *   `Date` plus a `Time` is a `DateTime`;
 * - intervals of one kind add up to that kind, of different kinds to a tuple of
 *   intervals (`IntervalDay + IntervalHour` is `Tuple(IntervalDay, IntervalHour)`);
 * - arrays add and subtract element by element and multiply or divide by a number;
 *   tuples do both element by element, and `tuple * tuple` is the dot product;
 * - `IPv4` and `IPv6` compute as `UInt32` and `UInt128` with integers;
 * - the bitwise operators also take `FixedString`s of equal length, and the shifts
 *   take a string shifted by an integer.
 *
 * Around these, each operator gets the engine's default function behavior for the
 * argument wrappers: a `Dynamic` argument gives `Dynamic`; a `Variant` argument is
 * resolved member by member; `LowCardinality` is looked through; `Nothing` gives
 * `Nothing`; a `NULL` (`Nullable(Nothing)`) gives `Nullable(Nothing)`; and a `Nullable`
 * argument makes the result `Nullable` where the result type allows it. The result is
 * never `LowCardinality`: the engine keeps it only when the other arguments are
 * constants, which only the caller knows. Domains compute as the type they view
 * (`Point` as `Tuple(Float64, Float64)`, `Bool` as `UInt8`), and `AggregateFunction`
 * states take no part in arithmetic.
 */

use super::function::{ArgType, FunctionDefaults, Rule, domain_storage};
use super::{DataType, DecimalWidth, GeoKind, IntervalKind};
use crate::{Error, ErrorCode, Result};

/** A binary arithmetic or bitwise operator. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ArithmeticOp {
    /** `a + b`. */
    Plus,
    /** `a - b`. */
    Minus,
    /** `a * b`. */
    Multiply,
    /** `a / b`, always in floating point or `Decimal`. */
    Divide,
    /** `intDiv(a, b)`, the quotient rounded toward zero. */
    IntDiv,
    /** `a % b`. */
    Modulo,
    /** `a & b`. */
    BitAnd,
    /** `a | b`. */
    BitOr,
    /** `bit_xor(a, b)`. */
    BitXor,
    /** `a << b`. */
    BitShiftLeft,
    /** `a >> b`. */
    BitShiftRight,
}

impl ArithmeticOp {
    /** Every operator, in declaration order. */
    pub const ALL: [ArithmeticOp; 11] = [
        ArithmeticOp::Plus,
        ArithmeticOp::Minus,
        ArithmeticOp::Multiply,
        ArithmeticOp::Divide,
        ArithmeticOp::IntDiv,
        ArithmeticOp::Modulo,
        ArithmeticOp::BitAnd,
        ArithmeticOp::BitOr,
        ArithmeticOp::BitXor,
        ArithmeticOp::BitShiftLeft,
        ArithmeticOp::BitShiftRight,
    ];

    /** The engine function the operator is: `plus`, `intDiv`, `bit_shift_left`, .... */
    pub fn function_name(self) -> &'static str {
        match self {
            ArithmeticOp::Plus => "plus",
            ArithmeticOp::Minus => "minus",
            ArithmeticOp::Multiply => "multiply",
            ArithmeticOp::Divide => "divide",
            ArithmeticOp::IntDiv => "intDiv",
            ArithmeticOp::Modulo => "modulo",
            ArithmeticOp::BitAnd => "bit_and",
            ArithmeticOp::BitOr => "bit_or",
            ArithmeticOp::BitXor => "bit_xor",
            ArithmeticOp::BitShiftLeft => "bit_shift_left",
            ArithmeticOp::BitShiftRight => "bit_shift_right",
        }
    }

    pub(crate) fn is_additive(self) -> bool {
        matches!(self, ArithmeticOp::Plus | ArithmeticOp::Minus)
    }

    /** The operators the engine calls divisions: their right operand is a divisor. */
    pub(crate) fn is_division(self) -> bool {
        matches!(
            self,
            ArithmeticOp::Divide | ArithmeticOp::IntDiv | ArithmeticOp::Modulo
        )
    }

    pub(crate) fn is_bitwise(self) -> bool {
        matches!(
            self,
            ArithmeticOp::BitAnd
                | ArithmeticOp::BitOr
                | ArithmeticOp::BitXor
                | ArithmeticOp::BitShiftLeft
                | ArithmeticOp::BitShiftRight
        )
    }

    pub(crate) fn is_shift(self) -> bool {
        matches!(
            self,
            ArithmeticOp::BitShiftLeft | ArithmeticOp::BitShiftRight
        )
    }
}

/** A unary arithmetic or bitwise operator. */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UnaryOp {
    /** `-a`. */
    Negate,
    /** `abs(a)`. */
    Abs,
    /** `~a`, `bit_not(a)`. */
    BitNot,
}

impl UnaryOp {
    /** Every operator, in declaration order. */
    pub const ALL: [UnaryOp; 3] = [UnaryOp::Negate, UnaryOp::Abs, UnaryOp::BitNot];

    /** The engine function the operator is: `negate`, `abs`, or `bit_not`. */
    pub fn function_name(self) -> &'static str {
        match self {
            UnaryOp::Negate => "negate",
            UnaryOp::Abs => "abs",
            UnaryOp::BitNot => "bit_not",
        }
    }
}

/**
 * The type of `op` applied to the arguments `left` and `right`.
 *
 * # Errors
 *
 * - `ILLEGAL_TYPE_OF_ARGUMENT` — the operator does not take these types, including an
 *   interval or a tuple before a date in a subtraction, a number before a tuple in a
 *   division, and tuples of different sizes.
 * - `DECIMAL_OVERFLOW` — the result scale of a `Decimal` product exceeds its precision,
 *   or a `Decimal` division or remainder needs more digits than the result type has.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{binary_result_type, ArgType, ArithmeticOp, DataType, ErrorCode};
 *
 * let t = |s: &str| DataType::from_name(s).unwrap();
 * let result = |op, a: &str, b: &str| {
 *     binary_result_type(op, ArgType::column(&t(a)), ArgType::column(&t(b))).map(|r| r.to_string())
 * };
 *
 * assert_eq!(result(ArithmeticOp::Plus, "UInt8", "UInt8").unwrap(), "UInt16");
 * assert_eq!(result(ArithmeticOp::Minus, "UInt32", "UInt32").unwrap(), "Int64");
 * assert_eq!(result(ArithmeticOp::Divide, "Int8", "Int8").unwrap(), "Float64");
 * assert_eq!(result(ArithmeticOp::Plus, "Decimal(10, 2)", "Decimal(5, 3)").unwrap(), "Decimal(18, 3)");
 * assert_eq!(result(ArithmeticOp::Plus, "Date", "IntervalHour").unwrap(), "DateTime");
 * assert_eq!(result(ArithmeticOp::Plus, "Nullable(Int32)", "UInt8").unwrap(), "Nullable(Int64)");
 * assert_eq!(
 *     result(ArithmeticOp::Plus, "UUID", "UInt8").unwrap_err().error_code(),
 *     ErrorCode::IllegalTypeOfArgument
 * );
 * // A LowCardinality value plus a constant stays LowCardinality.
 * let lc = t("LowCardinality(UInt8)");
 * let one = t("UInt8");
 * let sum = binary_result_type(ArithmeticOp::Plus, ArgType::column(&lc), ArgType::constant(&one)).unwrap();
 * assert_eq!(sum.to_string(), "LowCardinality(UInt16)");
 * ```
 */
pub fn binary_result_type(
    op: ArithmeticOp,
    left: ArgType<'_>,
    right: ArgType<'_>,
) -> Result<DataType> {
    FunctionDefaults::standard().resolve(op.function_name(), &[left, right], &|args| {
        binary(op, &args[0], &args[1])
    })
}

/**
 * The type of `op` applied to the argument `arg`.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when the operator does not take the type: `negate` takes
 * numbers (not `BFloat16`), `Decimal`, intervals, and tuples of those; `abs` numbers and
 * `Decimal`; `bit_not` integers, floats, and strings.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{unary_result_type, ArgType, DataType, UnaryOp};
 *
 * let result = |op, s: &str| {
 *     unary_result_type(op, ArgType::column(&DataType::from_name(s).unwrap())).unwrap().to_string()
 * };
 *
 * assert_eq!(result(UnaryOp::Negate, "UInt8"), "Int16");
 * assert_eq!(result(UnaryOp::Abs, "Int8"), "UInt8");
 * assert_eq!(result(UnaryOp::BitNot, "Float32"), "Int32");
 * assert_eq!(result(UnaryOp::Negate, "Tuple(a UInt8, b Float64)"), "Tuple(Int16, Float64)");
 * ```
 */
pub fn unary_result_type(op: UnaryOp, arg: ArgType<'_>) -> Result<DataType> {
    FunctionDefaults::standard().resolve(op.function_name(), &[arg], &|args| unary(op, &args[0]))
}

/**
 * The standard function defaults (see [`FunctionDefaults`]) around `resolve`, over
 * non-constant arguments: the operators' own nested functions (`tuplePlus`, ...) apply
 * them to the element types.
 */
fn with_function_defaults(args: &[DataType], name: &str, resolve: &Rule<'_>) -> Result<DataType> {
    let args: Vec<ArgType<'_>> = args.iter().map(ArgType::column).collect();
    FunctionDefaults::standard().resolve(name, &args, resolve)
}

/** [`binary_result_type`] over two non-constant values, for the element-wise rules. */
fn columns_binary(op: ArithmeticOp, left: &DataType, right: &DataType) -> Result<DataType> {
    binary_result_type(op, ArgType::column(left), ArgType::column(right))
}

/**
 * The type a value computes as inside an operator: `Bool` as `UInt8`, a domain as the
 * type it views.
 */
pub(crate) fn operand(t: &DataType) -> DataType {
    match t {
        DataType::Bool => DataType::UInt8,
        t => domain_storage(t),
    }
}

/** A binary operator over unwrapped argument types. */
pub(crate) fn binary(op: ArithmeticOp, left: &DataType, right: &DataType) -> Result<DataType> {
    let (a, b) = (operand(left), operand(right));

    // The IP types compute as their numbers with each other and with integers.
    if (a == DataType::IPv4 && (b == DataType::IPv4 || b.is_integer()))
        || (b == DataType::IPv4 && a.is_integer())
    {
        let as_number = |t: &DataType| {
            if *t == DataType::IPv4 {
                DataType::UInt32
            } else {
                t.clone()
            }
        };
        return binary_scalar(op, &as_number(&a), &as_number(&b), left, right);
    }
    if (a == DataType::IPv6 && (b == DataType::IPv6 || b.is_integer()))
        || (b == DataType::IPv6 && a.is_integer())
    {
        let as_number = |t: &DataType| {
            if *t == DataType::IPv6 {
                DataType::UInt128
            } else {
                t.clone()
            }
        };
        return binary_scalar(op, &as_number(&a), &as_number(&b), left, right);
    }

    match (op, &a, &b) {
        // Arrays combine element by element. The elements get no function defaults:
        // `Array(Nullable(UInt8)) + Array(UInt8)` is illegal.
        (ArithmeticOp::Plus | ArithmeticOp::Minus, DataType::Array(x), DataType::Array(y)) => {
            return Ok(DataType::array(binary(op, x, y)?));
        }
        (
            ArithmeticOp::Minus,
            DataType::DateTime64(..) | DataType::DateTime(_),
            DataType::DateTime64(..) | DataType::DateTime(_),
        ) if matches!(a, DataType::DateTime64(..)) || matches!(b, DataType::DateTime64(..)) => {
            return Ok(DataType::Decimal {
                precision: 18,
                scale: subsecond_scale(&a).max(subsecond_scale(&b)),
            });
        }
        (
            ArithmeticOp::Minus,
            DataType::Time64(_) | DataType::Time,
            DataType::Time64(_) | DataType::Time,
        ) if matches!(a, DataType::Time64(_)) || matches!(b, DataType::Time64(_)) => {
            return Ok(DataType::Decimal {
                precision: 18,
                scale: subsecond_scale(&a).max(subsecond_scale(&b)),
            });
        }
        (
            ArithmeticOp::Plus,
            DataType::Date | DataType::Date32,
            DataType::Time | DataType::Time64(_),
        ) => {
            return Ok(date_plus_time(&a, &b));
        }
        (
            ArithmeticOp::Plus,
            DataType::Time | DataType::Time64(_),
            DataType::Date | DataType::Date32,
        ) => {
            return Ok(date_plus_time(&b, &a));
        }
        (
            ArithmeticOp::Multiply
            | ArithmeticOp::Divide
            | ArithmeticOp::IntDiv
            | ArithmeticOp::Modulo,
            DataType::Array(x),
            y,
        ) if is_number(y) => {
            return Ok(DataType::array(binary(op, x, y)?));
        }
        (
            ArithmeticOp::Multiply
            | ArithmeticOp::Divide
            | ArithmeticOp::IntDiv
            | ArithmeticOp::Modulo,
            x,
            DataType::Array(y),
        ) if is_number(x) => {
            return Ok(DataType::array(binary(op, x, y)?));
        }
        _ => {}
    }
    binary_scalar(op, &a, &b, left, right)
}

/**
 * The second stage of a binary operator: the date-and-interval, tuple, and interval
 * functions an operator turns into, then the scalar rules. `left` and `right` are the
 * argument types as given, for the error message.
 */
fn binary_scalar(
    op: ArithmeticOp,
    a: &DataType,
    b: &DataType,
    left: &DataType,
    right: &DataType,
) -> Result<DataType> {
    if let Some(t) = temporal_and_interval(op, a, b)? {
        return Ok(t);
    }

    // Tuples with tuples: element by element, and `*` is the dot product.
    if matches!(
        op,
        ArithmeticOp::Plus | ArithmeticOp::Minus | ArithmeticOp::Multiply
    ) && is_tuple(a.remove_nullable())
        && is_tuple(b.remove_nullable())
    {
        let name = match op {
            ArithmeticOp::Plus => "tuplePlus",
            ArithmeticOp::Minus => "tupleMinus",
            _ => "dot_product",
        };
        return with_function_defaults(&[a.clone(), b.clone()], name, &|args| {
            tuple_with_tuple(op, name, &args[0], &args[1])
        });
    }

    // A date moved by a tuple of intervals, one interval after another.
    if op.is_additive() && is_temporal(a) != is_temporal(b) && (is_tuple(a) || is_tuple(b)) {
        if is_tuple(a) && op == ArithmeticOp::Minus {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                "Wrong order of arguments for function minus: argument of Tuple type cannot be first",
            ));
        }
        let (date, tuple) = if is_tuple(a) { (b, a) } else { (a, b) };
        let name = if op == ArithmeticOp::Plus {
            "addTupleOfIntervals"
        } else {
            "subtractTupleOfIntervals"
        };
        return with_function_defaults(&[date.clone(), tuple.clone()], name, &|args| {
            date_with_tuple(op, name, &args[0], &args[1])
        });
    }

    // An interval, or a tuple of intervals, and an interval of another kind.
    if op.is_additive()
        && let DataType::Interval(kind) = b
    {
        let elements: Option<Vec<DataType>> = match a {
            DataType::Interval(k) if k != kind => Some(vec![a.clone()]),
            DataType::Tuple(def)
                if def
                    .elements
                    .iter()
                    .all(|e| matches!(e, DataType::Interval(_))) =>
            {
                Some(def.elements.to_vec())
            }
            _ => None,
        };
        if let Some(mut elements) = elements {
            // A run of the same kind accumulates into the last element.
            if elements.last().is_some_and(|last| last != b) {
                elements.push(b.clone());
            }
            return DataType::tuple(elements, None);
        }
    }

    // A tuple and a number: each element times or divided by the number.
    if (op == ArithmeticOp::Multiply || op.is_division())
        && ((is_tuple(a.remove_nullable()) && is_number(b.remove_nullable()))
            || (is_tuple(b.remove_nullable()) && is_number(a.remove_nullable())))
    {
        if is_number(a) && op.is_division() {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                format!(
                    "Wrong order of arguments for function {}: argument of numeric type cannot be first",
                    op.function_name()
                ),
            ));
        }
        let (tuple, number) = if is_number(a) { (b, a) } else { (a, b) };
        let name = match op {
            ArithmeticOp::Multiply => "tupleMultiplyByNumber",
            ArithmeticOp::IntDiv => "tupleIntDivByNumber",
            ArithmeticOp::Modulo => "tupleModuloByNumber",
            _ => "tupleDivideByNumber",
        };
        return with_function_defaults(&[tuple.clone(), number.clone()], name, &|args| {
            let DataType::Tuple(def) = &args[0] else {
                return Err(illegal_argument(name, &args[0]));
            };
            let elements = def
                .elements
                .iter()
                .map(|e| columns_binary(op, e, &args[1]))
                .collect::<Result<Vec<_>>>()?;
            DataType::tuple(elements, None)
        });
    }

    match scalar(op, a, b)? {
        Some(t) => Ok(t),
        None => Err(illegal_types(op, left, right)),
    }
}

/**
 * A date, time, or string plus or minus a number or an interval: the operator becomes
 * `add_days`, `addSeconds`, `add_months`, .... `None` when the operands are not such a pair.
 */
fn temporal_and_interval(op: ArithmeticOp, a: &DataType, b: &DataType) -> Result<Option<DataType>> {
    let is_moved = |t: &DataType| is_temporal(t) || *t == DataType::String;
    if !op.is_additive() || is_moved(a) == is_moved(b) {
        return Ok(None);
    }
    let (value, delta) = if is_moved(a) { (a, b) } else { (b, a) };
    let kind = match delta {
        DataType::Interval(kind) => Some(*kind),
        // A number moves a string by nothing: `String + UInt8` is illegal.
        d if is_number(d) && *value != DataType::String => None,
        _ => return Ok(None),
    };
    if !is_moved(a) && op == ArithmeticOp::Minus {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "Wrong order of arguments for function minus: argument of type Interval cannot be first",
        ));
    }
    match kind {
        Some(kind) => moved_by_interval(value, kind).map(Some),
        // A number counts days for the date types and seconds for the rest, and must be
        // one of the native numbers `add<Unit>s` reads: no `Decimal`, no 128- or 256-bit
        // integer, no `BFloat16`.
        None if is_native_number(delta) => Ok(Some(value.clone())),
        None => Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!("Expected a native numeric offset for {value}, got {delta}"),
        )),
    }
}

/** A number of 64 bits or fewer other than `BFloat16`: the integers, `Float16`, `Float32`, `Float64`, and `Bool`. */
fn is_native_number(t: &DataType) -> bool {
    is_native_integer(t)
        || matches!(
            t,
            DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Bool
        )
}

/**
 * The type of `value` (a date, time, or string) moved by an interval of `kind`, as
 * `add<Kind>s` returns it: a unit finer than the type's own turns a date into a
 * `DateTime` or `DateTime64` and raises the precision of the sub-second types.
 */
fn moved_by_interval(value: &DataType, kind: IntervalKind) -> Result<DataType> {
    let subsecond = kind.subsecond_precision();
    let is_subsecond = subsecond > 0;
    let is_time_of_day = matches!(
        kind,
        IntervalKind::Second | IntervalKind::Minute | IntervalKind::Hour
    );
    let moved = match value {
        DataType::Date if is_time_of_day => Some(DataType::DateTime(None)),
        DataType::Date if !is_subsecond => Some(DataType::Date),
        DataType::Date32 if is_time_of_day => Some(DataType::DateTime64(3, None)),
        DataType::Date32 if !is_subsecond => Some(DataType::Date32),
        DataType::DateTime(tz) if is_subsecond => Some(DataType::DateTime64(subsecond, tz.clone())),
        DataType::DateTime(tz) => Some(DataType::DateTime(tz.clone())),
        DataType::DateTime64(p, tz) => Some(DataType::DateTime64((*p).max(subsecond), tz.clone())),
        DataType::Time if is_time_of_day => Some(DataType::Time),
        DataType::Time64(p) => Some(DataType::Time64((*p).max(subsecond))),
        // A string is read as a DateTime64(3).
        DataType::String => Some(DataType::DateTime64(subsecond.max(3), None)),
        _ => None,
    };
    moved.ok_or_else(|| {
        Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "Cannot shift {value} by an interval of {}s",
                kind.name().to_ascii_lowercase()
            ),
        )
    })
}

/** `Date`/`Date32` plus `Time`/`Time64`: a `DateTime`, or a `DateTime64` of the time's precision. */
fn date_plus_time(date: &DataType, time: &DataType) -> DataType {
    match (date, time) {
        (DataType::Date, DataType::Time) => DataType::DateTime(None),
        (_, DataType::Time64(p)) => DataType::DateTime64(*p, None),
        _ => DataType::DateTime64(0, None),
    }
}

/** The sub-second precision of a `DateTime64` or `Time64`; 0 for `DateTime` and `Time`. */
fn subsecond_scale(t: &DataType) -> u8 {
    match t {
        DataType::DateTime64(p, _) | DataType::Time64(p) => *p,
        _ => 0,
    }
}

/** `tuplePlus`, `tupleMinus`, and `dot_product` over two tuples. */
fn tuple_with_tuple(op: ArithmeticOp, name: &str, a: &DataType, b: &DataType) -> Result<DataType> {
    let (DataType::Tuple(x), DataType::Tuple(y)) = (a, b) else {
        return Err(illegal_argument(name, if is_tuple(a) { b } else { a }));
    };
    if x.elements.len() != y.elements.len() {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "Expected tuples of the same size as arguments 0 and 1 of function {name}, got {a} and {b}"
            ),
        ));
    }
    let pairs = x.elements.iter().zip(y.elements.iter());
    if op != ArithmeticOp::Multiply {
        let elements = pairs
            .map(|(e, f)| columns_binary(op, e, f))
            .collect::<Result<Vec<_>>>()?;
        return DataType::tuple(elements, None);
    }
    // The dot product: the sum, left to right, of the products of the elements.
    let mut sum: Option<DataType> = None;
    for (e, f) in pairs {
        let product = columns_binary(ArithmeticOp::Multiply, e, f)?;
        sum = Some(match sum {
            None => product,
            Some(s) => columns_binary(ArithmeticOp::Plus, &s, &product)?,
        });
    }
    Ok(sum.unwrap_or(DataType::UInt8))
}

/** `addTupleOfIntervals` and `subtractTupleOfIntervals`: the date moved by each element in turn. */
fn date_with_tuple(
    op: ArithmeticOp,
    name: &str,
    date: &DataType,
    tuple: &DataType,
) -> Result<DataType> {
    if !matches!(
        date,
        DataType::Date | DataType::Date32 | DataType::DateTime(_) | DataType::DateTime64(..)
    ) {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "A value of illegal type was provided as 1st argument 'date_or_datetime' to function '{name}'. Expected: Date, Date32, DateTime or DateTime64, got: {date}"
            ),
        ));
    }
    let DataType::Tuple(def) = tuple else {
        return Err(illegal_argument(name, tuple));
    };
    def.elements
        .iter()
        .try_fold(date.clone(), |moved, e| columns_binary(op, &moved, e))
}

/** The numeric class of a value in the scalar rules. */
#[derive(Clone, Copy, PartialEq, Eq)]
struct Num {
    signed: bool,
    float: bool,
    /** The size in bytes. */
    size: u8,
}

impl Num {
    fn of(t: &DataType) -> Option<Num> {
        let size = t.number_size()?;
        Some(Num {
            signed: !t.is_unsigned_integer(),
            float: t.is_float(),
            size,
        })
    }
}

/** Twice the size up to 8 bytes; wide integers do not grow. */
fn next_size(size: u8) -> u8 {
    if size < 8 { size * 2 } else { size }
}

/**
 * The number type for a signedness, a kind, and a size. Floats of 16 bytes or more do not exist, so 128- and 256-bit integers do not mix
 * with floats in `+`, `-`, and `*`.
 */
pub(super) fn construct(signed: bool, float: bool, size: u8) -> Option<DataType> {
    Some(match (float, signed, size) {
        (true, _, 1 | 2) => DataType::BFloat16,
        (true, _, 4) => DataType::Float32,
        (true, _, 8) => DataType::Float64,
        (false, false, 1) => DataType::UInt8,
        (false, false, 2) => DataType::UInt16,
        (false, false, 4) => DataType::UInt32,
        (false, false, 8) => DataType::UInt64,
        (false, false, 16) => DataType::UInt128,
        (false, false, 32) => DataType::UInt256,
        (false, true, 1) => DataType::Int8,
        (false, true, 2) => DataType::Int16,
        (false, true, 4) => DataType::Int32,
        (false, true, 8) => DataType::Int64,
        (false, true, 16) => DataType::Int128,
        (false, true, 32) => DataType::Int256,
        _ => return None,
    })
}

/** The size in bytes of the value of a type in the scalar rules. */
fn value_size(t: &DataType) -> u8 {
    match t {
        DataType::Decimal { precision, .. } => match DecimalWidth::of_precision(*precision) {
            DecimalWidth::W32 => 4,
            DecimalWidth::W64 => 8,
            DecimalWidth::W128 => 16,
            DecimalWidth::W256 => 32,
        },
        DataType::Date => 2,
        DataType::DateTime(_) | DataType::Time => 4,
        t => t.number_size().unwrap_or(0),
    }
}

/**
 * True when the scalar rules take `t` as an operand of `op`: integers always, floats
 * except in the bitwise operators, `Decimal` except in them, `Date`, `DateTime`, and
 * `Time` in `+`, `-`, and `%`, strings in the bitwise operators, and intervals in `+`
 * and `-`.
 */
fn takes(op: ArithmeticOp, t: &DataType) -> bool {
    match t {
        t if t.is_integer() => true,
        t if t.is_float() => !op.is_bitwise(),
        DataType::Decimal { .. } => !op.is_bitwise(),
        DataType::Date | DataType::DateTime(_) | DataType::Time => {
            op.is_additive() || op == ArithmeticOp::Modulo
        }
        DataType::String | DataType::FixedString(_) => op.is_bitwise(),
        DataType::Interval(_) => op.is_additive(),
        _ => false,
    }
}

/** Integers up to 64 bits. */
pub(crate) fn is_native_integer(t: &DataType) -> bool {
    t.is_integer() && t.number_size().is_some_and(|s| s <= 8)
}

/**
 * The scalar rules. `Ok(None)` when they do not
 * take the pair.
 */
fn scalar(op: ArithmeticOp, a: &DataType, b: &DataType) -> Result<Option<DataType>> {
    if !takes(op, a) || !takes(op, b) {
        return Ok(None);
    }
    if a.is_string_or_fixed_string() || b.is_string_or_fixed_string() {
        return Ok(string_bitwise(op, a, b));
    }
    if matches!(a, DataType::Interval(_)) || matches!(b, DataType::Interval(_)) {
        // A different kind became a tuple of intervals before.
        return Ok((a == b).then(|| a.clone()));
    }
    if (*a == DataType::BFloat16 || *b == DataType::BFloat16)
        && (value_size(a) > 8 || value_size(b) > 8)
    {
        return Ok(None);
    }
    if op == ArithmeticOp::IntDiv {
        let numeric = |t: &DataType| t.is_number() || t.is_decimal();
        if !numeric(a) || !numeric(b) {
            return Ok(None);
        }
        let signed = |t: &DataType| !t.is_unsigned_integer();
        return Ok(construct(signed(a) || signed(b), false, value_size(a)));
    }
    if a.is_decimal() || b.is_decimal() {
        return decimal(op, a, b);
    }
    match (Num::of(a), Num::of(b)) {
        (Some(x), Some(y)) => Ok(number(op, x, y)),
        _ => Ok(temporal(op, a, b)),
    }
}

/**
 * The bitwise operators over strings: `FixedString(N)` with `FixedString(N)` in `&`, `|`,
 * and `bit_xor`, and a string shifted by an integer.
 */
fn string_bitwise(op: ArithmeticOp, a: &DataType, b: &DataType) -> Option<DataType> {
    if let (DataType::FixedString(n), DataType::FixedString(m)) = (a, b)
        && !op.is_shift()
        && n == m
    {
        return Some(a.clone());
    }
    if !op.is_shift() || !is_native_integer(b) {
        return None;
    }
    match a {
        DataType::FixedString(_) => Some(a.clone()),
        DataType::String => Some(DataType::String),
        _ => None,
    }
}

/** The rules with a `Decimal` operand. */
fn decimal(op: ArithmeticOp, a: &DataType, b: &DataType) -> Result<Option<DataType>> {
    match (a, b) {
        (
            DataType::Decimal {
                precision: pa,
                scale: sa,
            },
            DataType::Decimal {
                precision: pb,
                scale: sb,
            },
        ) => {
            let (wa, wb) = (
                DecimalWidth::of_precision(*pa),
                DecimalWidth::of_precision(*pb),
            );
            // The wider operand's width; on a tie, the left one's (the same width).
            let width = wa.max(wb);
            let max_precision = width.max_precision();
            let scale = match op {
                ArithmeticOp::Multiply => u16::from(*sa) + u16::from(*sb),
                op if op.is_division() => {
                    // The dividend is scaled by both scales before the integer division.
                    if u16::from(*sa) + u16::from(*sb) > u16::from(max_precision) {
                        return Err(Error::new(
                            ErrorCode::DecimalOverflow,
                            "Overflow during decimal division",
                        ));
                    }
                    u16::from(*sa)
                }
                _ => u16::from((*sa).max(*sb)),
            };
            if scale > u16::from(max_precision) {
                return Err(Error::new(
                    ErrorCode::DecimalOverflow,
                    format!("Scale {scale} is out of bounds (max scale: {max_precision})"),
                ));
            }
            Ok(Some(DataType::Decimal {
                precision: max_precision,
                scale: scale as u8,
            }))
        }
        (DataType::Decimal { .. }, other) | (other, DataType::Decimal { .. }) => {
            let d = if a.is_decimal() { a } else { b };
            Ok(if other.is_integer() {
                Some(d.clone())
            } else if other.is_float() {
                Some(DataType::Float64)
            } else {
                None
            })
        }
        _ => unreachable!("caller passes a Decimal operand"),
    }
}

/** `NumberTraits` over two numbers. */
fn number(op: ArithmeticOp, a: Num, b: Num) -> Option<DataType> {
    let float = a.float || b.float;
    match op {
        ArithmeticOp::Plus | ArithmeticOp::Multiply => {
            construct(a.signed || b.signed, float, next_size(a.size.max(b.size)))
        }
        ArithmeticOp::Minus => construct(true, float, next_size(a.size.max(b.size))),
        ArithmeticOp::Divide => Some(DataType::Float64),
        ArithmeticOp::IntDiv => construct(a.signed || b.signed, false, a.size),
        // A signed remainder can be as negative as the dividend, so it gets a wider type:
        // `Int32 % UInt8` can be -199, which needs an Int16.
        ArithmeticOp::Modulo if float => Some(DataType::Float64),
        ArithmeticOp::Modulo => construct(
            a.signed,
            false,
            if a.signed { next_size(b.size) } else { b.size },
        ),
        _ => construct(
            a.signed || b.signed,
            false,
            if float { 8 } else { a.size.max(b.size) },
        ),
    }
}

/** The scalar rules with a `Date`, `DateTime`, or `Time` operand. */
fn temporal(op: ArithmeticOp, a: &DataType, b: &DataType) -> Option<DataType> {
    let same_family = std::mem::discriminant(a) == std::mem::discriminant(b);
    match op {
        ArithmeticOp::Plus if is_native_integer(b) => Some(a.clone()),
        ArithmeticOp::Plus if is_native_integer(a) => Some(b.clone()),
        // DateTimes of different zones subtract too.
        ArithmeticOp::Minus if same_family => Some(DataType::Int32),
        ArithmeticOp::Minus if is_native_integer(b) => Some(a.clone()),
        ArithmeticOp::Modulo if Num::of(a).is_none() && is_native_integer(b) => Some(b.clone()),
        ArithmeticOp::Modulo if Num::of(a).is_none() && b.is_float() => Some(DataType::Float64),
        _ => None,
    }
}

/** A unary operator over an unwrapped argument type. */
pub(crate) fn unary(op: UnaryOp, arg: &DataType) -> Result<DataType> {
    let t = operand(arg);
    let result = match (&t, op) {
        (DataType::Tuple(_), UnaryOp::Negate) => {
            return with_function_defaults(std::slice::from_ref(&t), "tupleNegate", &|args| {
                let DataType::Tuple(def) = &args[0] else {
                    return Err(illegal_argument("tupleNegate", &args[0]));
                };
                let elements = def
                    .elements
                    .iter()
                    .map(|e| unary_result_type(UnaryOp::Negate, ArgType::column(e)))
                    .collect::<Result<Vec<_>>>()?;
                DataType::tuple(elements, None)
            });
        }
        (DataType::String | DataType::FixedString(_), UnaryOp::BitNot) => Some(t.clone()),
        (DataType::Interval(_), UnaryOp::Negate) => Some(t.clone()),
        (DataType::Decimal { .. }, UnaryOp::Negate | UnaryOp::Abs) => Some(t.clone()),
        (DataType::Float16, UnaryOp::Negate | UnaryOp::Abs) => Some(DataType::Float16),
        (DataType::Float16, UnaryOp::BitNot) => Some(DataType::Int16),
        // BFloat16 has no unary arithmetic.
        (DataType::BFloat16, _) => None,
        (t, op) => Num::of(t).and_then(|n| match op {
            UnaryOp::Negate => construct(
                true,
                n.float,
                if n.signed { n.size } else { next_size(n.size) },
            ),
            UnaryOp::Abs => construct(false, n.float, n.size),
            UnaryOp::BitNot => construct(n.signed, false, n.size),
        }),
    };
    result.ok_or_else(|| illegal_argument(op.function_name(), arg))
}

/** An integer, a float, a `Decimal`, or `Bool`. */
pub(crate) fn is_number(t: &DataType) -> bool {
    t.is_number() || t.is_decimal() || *t == DataType::Bool
}

pub(crate) fn is_tuple(t: &DataType) -> bool {
    matches!(t, DataType::Tuple(_) | DataType::Geo(GeoKind::Point))
}

/** A date or time type: `Date`, `Date32`, `DateTime`, `DateTime64`, `Time`, or `Time64`. */
pub(crate) fn is_temporal(t: &DataType) -> bool {
    t.is_date_or_date_time() || matches!(t, DataType::Time | DataType::Time64(_))
}

fn illegal_types(op: ArithmeticOp, a: &DataType, b: &DataType) -> Error {
    Error::new(
        ErrorCode::IllegalTypeOfArgument,
        format!(
            "Illegal types {a} and {b} of arguments of function {}",
            op.function_name()
        ),
    )
}

fn illegal_argument(name: &str, t: &DataType) -> Error {
    Error::new(
        ErrorCode::IllegalTypeOfArgument,
        format!("Illegal type {t} of argument of function {name}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(s: &str) -> DataType {
        DataType::from_name(s).unwrap()
    }

    fn binary(op: ArithmeticOp, a: &str, b: &str) -> String {
        match columns_binary(op, &t(a), &t(b)) {
            Ok(r) => r.to_string(),
            Err(e) => format!("!{}", e.error_code().name()),
        }
    }

    #[test]
    fn wrappers_follow_the_function_defaults() {
        assert_eq!(
            binary(ArithmeticOp::Plus, "Nullable(Nothing)", "UInt8"),
            "Nullable(Nothing)"
        );
        assert_eq!(binary(ArithmeticOp::Plus, "Nothing", "UInt8"), "Nothing");
        assert_eq!(
            binary(
                ArithmeticOp::Plus,
                "LowCardinality(Nullable(UInt8))",
                "UInt8"
            ),
            "Nullable(UInt16)"
        );
        assert_eq!(
            binary(
                ArithmeticOp::Plus,
                "Array(LowCardinality(UInt8))",
                "Array(UInt8)"
            ),
            "Array(UInt16)"
        );
        assert_eq!(
            binary(ArithmeticOp::Divide, "Array(UInt8)", "Nullable(UInt8)"),
            "Array(Float64)"
        );
        assert_eq!(
            binary(
                ArithmeticOp::Plus,
                "Dynamic(max_types=5)",
                "Dynamic(max_types=7)"
            ),
            "Dynamic(max_types=7)"
        );
        assert_eq!(
            binary(ArithmeticOp::Plus, "Variant(UInt8, String)", "UInt8"),
            "Nullable(UInt16)"
        );
        assert_eq!(
            binary(ArithmeticOp::Plus, "Variant(Int64, UInt8)", "UInt8"),
            "Variant(Int64, UInt16)"
        );
        assert_eq!(
            binary(ArithmeticOp::Plus, "Variant(Array(UInt8), String)", "UInt8"),
            "!ILLEGAL_TYPE_OF_ARGUMENT"
        );
        assert_eq!(
            binary(ArithmeticOp::Plus, "Geometry", "UInt8"),
            "!ILLEGAL_TYPE_OF_ARGUMENT"
        );
    }

    #[test]
    fn arrays_tuples_and_ips_compute_as_reference() {
        assert_eq!(
            binary(
                ArithmeticOp::Plus,
                "Array(Array(UInt8))",
                "Array(Array(UInt8))"
            ),
            "Array(Array(UInt16))"
        );
        assert_eq!(
            binary(ArithmeticOp::Divide, "UInt8", "Array(UInt8)"),
            "Array(Float64)"
        );
        assert_eq!(
            binary(ArithmeticOp::Plus, "Array(Nullable(UInt8))", "Array(UInt8)"),
            "!ILLEGAL_TYPE_OF_ARGUMENT"
        );
        assert_eq!(
            binary(
                ArithmeticOp::Plus,
                "Tuple(a UInt8, b Int16)",
                "Tuple(UInt8, Float32)"
            ),
            "Tuple(UInt16, Float64)"
        );
        assert_eq!(
            binary(ArithmeticOp::Plus, "Tuple(Nullable(UInt8))", "Tuple(UInt8)"),
            "Tuple(Nullable(UInt16))"
        );
        assert_eq!(
            binary(
                ArithmeticOp::Multiply,
                "Tuple(UInt8, UInt8)",
                "Tuple(UInt8, UInt8)"
            ),
            "UInt32"
        );
        assert_eq!(
            binary(ArithmeticOp::Multiply, "Tuple()", "Tuple()"),
            "UInt8"
        );
        assert_eq!(
            binary(ArithmeticOp::Multiply, "UInt8", "Tuple(UInt8, Int16)"),
            "Tuple(UInt16, Int32)"
        );
        assert_eq!(
            binary(ArithmeticOp::Divide, "UInt8", "Tuple(UInt8)"),
            "!ILLEGAL_TYPE_OF_ARGUMENT"
        );
        assert_eq!(
            binary(ArithmeticOp::Plus, "Tuple(UInt8)", "Tuple(UInt8, UInt8)"),
            "!ILLEGAL_TYPE_OF_ARGUMENT"
        );
        assert_eq!(
            binary(ArithmeticOp::Multiply, "Point", "UInt8"),
            "Tuple(Float64, Float64)"
        );
        assert_eq!(
            binary(ArithmeticOp::Plus, "Ring", "Ring"),
            "Array(Tuple(Float64, Float64))"
        );
        assert_eq!(binary(ArithmeticOp::Plus, "IPv4", "UInt8"), "UInt64");
        assert_eq!(binary(ArithmeticOp::Minus, "IPv4", "IPv4"), "Int64");
        assert_eq!(binary(ArithmeticOp::BitAnd, "IPv6", "IPv6"), "UInt128");
        assert_eq!(
            binary(ArithmeticOp::Plus, "IPv4", "IPv6"),
            "!ILLEGAL_TYPE_OF_ARGUMENT"
        );
    }

    #[test]
    fn intervals_strings_and_decimals_compute_as_reference() {
        assert_eq!(
            binary(
                ArithmeticOp::Plus,
                "Tuple(IntervalDay, IntervalSecond)",
                "IntervalDay"
            ),
            "Tuple(IntervalDay, IntervalSecond, IntervalDay)"
        );
        assert_eq!(
            binary(
                ArithmeticOp::Plus,
                "Tuple(IntervalDay, IntervalDay)",
                "IntervalDay"
            ),
            "Tuple(IntervalDay, IntervalDay)"
        );
        assert_eq!(
            binary(ArithmeticOp::Plus, "Tuple()", "IntervalDay"),
            "Tuple()"
        );
        assert_eq!(
            binary(
                ArithmeticOp::Plus,
                "IntervalDay",
                "Nullable(IntervalSecond)"
            ),
            "Nullable(Tuple(IntervalDay, IntervalSecond))"
        );
        assert_eq!(
            binary(
                ArithmeticOp::Plus,
                "Date",
                "Tuple(IntervalDay, IntervalSecond)"
            ),
            "DateTime"
        );
        assert_eq!(
            binary(ArithmeticOp::Minus, "Tuple(IntervalDay)", "Date"),
            "!ILLEGAL_TYPE_OF_ARGUMENT"
        );
        assert_eq!(
            binary(ArithmeticOp::Plus, "Time64(3)", "Tuple(IntervalSecond)"),
            "!ILLEGAL_TYPE_OF_ARGUMENT"
        );
        assert_eq!(
            binary(ArithmeticOp::Plus, "Date32", "IntervalHour"),
            "DateTime64(3)"
        );
        assert_eq!(
            binary(ArithmeticOp::Plus, "Time", "IntervalDay"),
            "!ILLEGAL_TYPE_OF_ARGUMENT"
        );
        assert_eq!(
            binary(ArithmeticOp::Plus, "Time64(7)", "IntervalMicrosecond"),
            "Time64(7)"
        );
        assert_eq!(
            binary(ArithmeticOp::Plus, "String", "IntervalMicrosecond"),
            "DateTime64(6)"
        );
        assert_eq!(
            binary(ArithmeticOp::Minus, "IntervalDay", "String"),
            "!ILLEGAL_TYPE_OF_ARGUMENT"
        );
        assert_eq!(
            binary(ArithmeticOp::BitXor, "FixedString(2)", "FixedString(2)"),
            "FixedString(2)"
        );
        assert_eq!(
            binary(ArithmeticOp::BitShiftRight, "FixedString(2)", "Int64"),
            "FixedString(2)"
        );
        assert_eq!(
            binary(ArithmeticOp::BitAnd, "String", "String"),
            "!ILLEGAL_TYPE_OF_ARGUMENT"
        );
        assert_eq!(
            binary(ArithmeticOp::Multiply, "Decimal(9, 5)", "Decimal(9, 5)"),
            "!DECIMAL_OVERFLOW"
        );
        assert_eq!(
            binary(ArithmeticOp::Divide, "Decimal(9, 5)", "Decimal(9, 5)"),
            "!DECIMAL_OVERFLOW"
        );
        assert_eq!(
            binary(ArithmeticOp::IntDiv, "Decimal(9, 5)", "Decimal(9, 5)"),
            "Int32"
        );
        assert_eq!(
            binary(ArithmeticOp::Modulo, "Date", "UInt128"),
            "!ILLEGAL_TYPE_OF_ARGUMENT"
        );
        assert_eq!(binary(ArithmeticOp::Plus, "Date", "Float32"), "Date");
        assert_eq!(binary(ArithmeticOp::Minus, "Time", "Bool"), "Time");
        assert_eq!(
            binary(ArithmeticOp::Plus, "Date", "Decimal(9, 0)"),
            "!ILLEGAL_TYPE_OF_ARGUMENT"
        );
        assert_eq!(
            binary(ArithmeticOp::Plus, "UInt128", "Date32"),
            "!ILLEGAL_TYPE_OF_ARGUMENT"
        );
        assert_eq!(
            binary(ArithmeticOp::Minus, "DateTime", "BFloat16"),
            "!ILLEGAL_TYPE_OF_ARGUMENT"
        );
    }

    #[test]
    fn unary_operators_compute_as_reference() {
        let unary = |op, s: &str| match unary_result_type(op, ArgType::column(&t(s))) {
            Ok(r) => r.to_string(),
            Err(e) => format!("!{}", e.error_code().name()),
        };
        assert_eq!(unary(UnaryOp::BitNot, "String"), "String");
        assert_eq!(unary(UnaryOp::BitNot, "FixedString(3)"), "FixedString(3)");
        assert_eq!(
            unary(UnaryOp::Negate, "Nullable(Tuple(UInt8))"),
            "Nullable(Tuple(Int16))"
        );
        assert_eq!(
            unary(UnaryOp::Abs, "Tuple(UInt8)"),
            "!ILLEGAL_TYPE_OF_ARGUMENT"
        );
        assert_eq!(
            unary(UnaryOp::Negate, "Array(UInt8)"),
            "!ILLEGAL_TYPE_OF_ARGUMENT"
        );
        assert_eq!(
            unary(UnaryOp::Negate, "Nullable(Nothing)"),
            "Nullable(Nothing)"
        );
        assert_eq!(
            unary(UnaryOp::Negate, "Variant(Int64, UInt8)"),
            "Variant(Int16, Int64)"
        );
        assert_eq!(unary(UnaryOp::Negate, "Dynamic"), "Dynamic");
        assert_eq!(unary(UnaryOp::Negate, "Float16"), "Float16");
        assert_eq!(unary(UnaryOp::Abs, "Float16"), "Float16");
        assert_eq!(unary(UnaryOp::BitNot, "Float16"), "Int16");
    }

    #[test]
    fn float16_binary_result_types() {
        let bin = |op, a: &str, b: &str| {
            binary_result_type(op, ArgType::column(&t(a)), ArgType::column(&t(b)))
                .unwrap()
                .to_string()
        };
        assert_eq!(bin(ArithmeticOp::Plus, "Float16", "Float16"), "Float32");
        assert_eq!(bin(ArithmeticOp::Minus, "Float16", "Int8"), "Float32");
        assert_eq!(bin(ArithmeticOp::Multiply, "Float16", "Float32"), "Float64");
        assert_eq!(bin(ArithmeticOp::Divide, "Float16", "Float16"), "Float64");
        assert_eq!(bin(ArithmeticOp::Modulo, "Float16", "Float16"), "Float64");
        assert_eq!(bin(ArithmeticOp::IntDiv, "Float16", "Float16"), "Int16");
        assert_eq!(
            bin(ArithmeticOp::Plus, "Float16", "Decimal(18, 2)"),
            "Float64"
        );
        assert_eq!(bin(ArithmeticOp::Plus, "Date", "Float16"), "Date");
    }
}
