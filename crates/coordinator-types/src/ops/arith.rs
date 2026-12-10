/*!
 * The arithmetic and bitwise operators over values, `plus`, `minus`,
 * `multiply`, `divide`, `intDiv`, `modulo`, `bit_and`, `bit_or`, `bit_xor`,
 * `bit_shift_left`, `bit_shift_right`, `negate`, `abs`, and `bit_not`.
 *
 * [`ArithKernel`] and [`UnaryKernel`] are chosen once from the plain operand types, by
 * the rules that give the result type ([`binary_result_type`](crate::binary_result_type),
 * [`unary_result_type`](crate::unary_result_type)), so a row runs one computation and
 * never looks at a type. [`ArithSource`] and [`UnarySource`] are the operators as
 * [`KernelSource`]s, for a [`Dispatch`] over any argument types.
 *
 * The computations are the engine's:
 *
 * - integers compute exactly and wrap to the result type: `UInt8 + UInt8` is a `UInt16`,
 *   and `Int64` overflow wraps around; `intDiv` and `%`
 *   fail with `ILLEGAL_DIVISION` on a zero divisor and on the
 *   smallest signed value divided by -1;
 * - floats compute in the result's precision; `/` is always `Float64`, a zero divisor
 *   gives an infinity or NaN, and `%` of floats is `a - trunc(a / b) * b`;
 * - a `Decimal` computes on unscaled integers in the result's width: a 32- or 64-bit
 *   width fails with `DECIMAL_OVERFLOW` when a step does not fit it, a 128- or 256-bit
 *   width fails so on an addition and wraps a product; with a
 *   float, both are `Float64`;
 * - the shifts fail with `INVALID_ARGUMENT` on a negative count, give 0 for a count of
 *   the left type's width or more, and shift strings as one big number;
 * - dates, times, and strings move by numbers and intervals (see `temporal`);
 * - arrays compute element by element and fail with `SIZES_OF_ARRAYS_DONT_MATCH` on
 *   different lengths; tuples compute element by element, `tuple * tuple` being the dot
 *   product; intervals of different kinds collect into a tuple of intervals.
 */

use super::dispatch::{Dispatch, KernelSource};
use super::temporal::TemporalKernel;
use crate::datatype::{binary, is_number, is_temporal, is_tuple, operand, unary};
use crate::num::{
    FloatTy, I256, Int, IntTy, U256, bf16_from_f32, bf16_to_f32, decimal_to_f64, f16_to_f32,
    fits_width, pow10, round_to_f16,
};
use crate::{
    ArgType, ArithmeticOp, CastMode, Caster, DataType, DecimalWidth, Error, ErrorCode,
    FunctionDefaults, Result, UnaryOp, Value,
};

/**
 * The binary operator `op` as a [`KernelSource`]: a [`Dispatch`] over it applies the
 * operator to values of every argument type the operator takes.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{ArgType, ArithSource, ArithmeticOp, DataType, ErrorCode, Value};
 *
 * let t = |s: &str| DataType::from_name(s).unwrap();
 * let (a, b) = (t("Nullable(UInt8)"), t("UInt8"));
 * let plus = ArithSource::dispatch(ArithmeticOp::Plus, ArgType::column(&a), ArgType::column(&b)).unwrap();
 * assert_eq!(plus.result_type().to_string(), "Nullable(UInt16)");
 * assert_eq!(plus.apply(&[Value::UInt64(255), Value::UInt64(1)]).unwrap(), Value::UInt64(256));
 * assert_eq!(plus.apply(&[Value::Null, Value::UInt64(1)]).unwrap(), Value::Null);
 *
 * let (i, z) = (t("Int32"), t("UInt8"));
 * let div = ArithSource::dispatch(ArithmeticOp::IntDiv, ArgType::column(&i), ArgType::column(&z)).unwrap();
 * let err = div.apply(&[Value::Int64(7), Value::UInt64(0)]).unwrap_err();
 * assert_eq!(err.error_code(), ErrorCode::IllegalDivision);
 * ```
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArithSource(pub ArithmeticOp);

impl ArithSource {
    /**
     * `op(left, right)` planned with the standard function defaults, as the operators
     * and their functions (`plus`, `intDiv`, ...) are called.
     *
     * # Errors
     *
     * The errors of [`binary_result_type`](crate::binary_result_type) for the types,
     * and `DECIMAL_OVERFLOW` for a `Decimal` division or remainder whose result scale
     * is below the divisor's.
     */
    pub fn dispatch(
        op: ArithmeticOp,
        left: ArgType<'_>,
        right: ArgType<'_>,
    ) -> Result<Dispatch<ArithSource>> {
        Dispatch::new(
            ArithSource(op),
            op.function_name(),
            FunctionDefaults::standard(),
            &[left, right],
        )
    }
}

impl KernelSource for ArithSource {
    type Kernel = ArithKernel;

    fn build(&self, args: &[DataType]) -> Result<(ArithKernel, DataType)> {
        ArithKernel::new(self.0, &args[0], &args[1])
    }
}

impl Dispatch<ArithSource> {
    /**
     * The operator over `args`, a value of each planned argument type.
     *
     * # Errors
     *
     * The computation's errors, listed in the module documentation.
     */
    pub fn apply(&self, args: &[Value; 2]) -> Result<Value> {
        self.eval(args, |k, v| k.apply(&v[0], &v[1]))
    }
}

/**
 * A binary operator over two plain types: the computation every row of a call runs.
 * See the module documentation for what each kind of operand computes.
 */
#[derive(Debug)]
pub struct ArithKernel(Imp);

#[derive(Debug)]
enum Imp {
    /** `+`, `-`, `*`, `&`, `|`, and `bit_xor` of integers into a result of 64 bits or fewer: the low 64 bits. */
    Narrow {
        op: ArithmeticOp,
        result: IntTy,
    },
    /** The same into a 128- or 256-bit result. */
    Wide {
        op: ArithmeticOp,
        result: IntTy,
    },
    Shift {
        left: bool,
        a: IntTy,
        b: IntTy,
        result: IntTy,
    },
    IntDiv {
        a: IntTy,
        b: IntTy,
        result: IntTy,
    },
    Modulo {
        a: IntTy,
        b: IntTy,
        result: IntTy,
    },
    /** Floats, and numbers with a float: `single` computes in `Float32`. */
    Float {
        op: ArithmeticOp,
        a: Reader,
        b: Reader,
        single: bool,
    },
    /** `intDiv` with a float: the quotient in the operands' float type, truncated. */
    FloatIntDiv {
        a: Reader,
        b: Reader,
        a_float: Option<FloatTy>,
        b_float: Option<FloatTy>,
        result: IntTy,
    },
    Decimal(DecimalKernel),
    /** `intDiv` with a `Decimal`: the `Decimal` quotient converted to the integer result. */
    DecimalIntDiv {
        kernel: DecimalKernel,
        cast: Caster,
    },
    /** Two intervals of one kind. */
    Interval {
        op: ArithmeticOp,
    },
    /** An interval or a tuple of intervals and an interval of another kind: a tuple of intervals. */
    IntervalTuple {
        subtract: bool,
        accumulate: bool,
    },
    /** `&`, `|`, and `bit_xor` of two `FixedString(N)`, byte by byte. */
    FixedBitwise {
        op: ArithmeticOp,
    },
    /** A `String` or `FixedString` shifted by an integer. */
    StringShift {
        left: bool,
        fixed: bool,
        b: IntTy,
    },
    Temporal(TemporalKernel),
    /** Two arrays of the same length, element by element. */
    Arrays {
        name: &'static str,
        element: Box<ArithKernel>,
    },
    /** Each element of an array with a number. */
    ArrayByNumber {
        array_left: bool,
        element: Box<ArithKernel>,
    },
    /** A tuple form, planned as its own call; `swap` passes the operands in the other order. */
    Tuple {
        swap: bool,
        call: Box<Dispatch<TupleSource>>,
    },
}

impl ArithKernel {
    /**
     * The kernel of `op` over the plain types `left` and `right`, and the type of its
     * result.
     *
     * # Errors
     *
     * The errors of the operator's type rule
     * ([`binary_result_type`](crate::binary_result_type)), and `DECIMAL_OVERFLOW` for a
     * `Decimal` division or remainder whose result scale is below the divisor's.
     */
    pub fn new(
        op: ArithmeticOp,
        left: &DataType,
        right: &DataType,
    ) -> Result<(ArithKernel, DataType)> {
        let result = binary(op, left, right)?;
        let imp = plan(op, &operand(left), &operand(right), &result)?;
        Ok((ArithKernel(imp), result))
    }

    /**
     * `op(a, b)` over a value of each operand type.
     *
     * # Errors
     *
     * The computation's errors, listed in the module documentation.
     */
    pub fn apply(&self, a: &Value, b: &Value) -> Result<Value> {
        match &self.0 {
            Imp::Narrow { op, result } => Ok(wrap64(narrow(*op, low64(a), low64(b)), *result)),
            Imp::Wide { op, result } => {
                let (x, y) = (Int::of_value(a).bits(), Int::of_value(b).bits());
                let bits = match op {
                    ArithmeticOp::Plus => x.wrapping_add(y),
                    ArithmeticOp::Minus => x.wrapping_sub(y),
                    ArithmeticOp::Multiply => x.wrapping_mul(y),
                    ArithmeticOp::BitAnd => x & y,
                    ArithmeticOp::BitOr => x | y,
                    _ => x ^ y,
                };
                Ok(Int::from_bits(bits).wrap(*result))
            }
            Imp::Shift {
                left,
                a: ta,
                b: tb,
                result,
            } => shift(*left, *ta, *tb, *result, a, b),
            Imp::IntDiv {
                a: ta,
                b: tb,
                result,
            } => int_div(*ta, *tb, *result, a, b),
            Imp::Modulo {
                a: ta,
                b: tb,
                result,
            } => modulo(*ta, *tb, *result, a, b),
            Imp::Float {
                op,
                a: ra,
                b: rb,
                single,
            } => Ok(Value::Float64(float(*op, *ra, *rb, *single, a, b))),
            Imp::FloatIntDiv {
                a: ra,
                b: rb,
                a_float,
                b_float,
                result,
            } => float_int_div(*ra, *rb, *a_float, *b_float, *result, a, b),
            Imp::Decimal(kernel) => kernel.apply(a, b),
            Imp::DecimalIntDiv { kernel, cast } => cast.cast(kernel.apply(a, b)?),
            Imp::Interval { op } => {
                let (x, y) = (low64(a) as i64, low64(b) as i64);
                Ok(Value::Int64(if *op == ArithmeticOp::Plus {
                    x.wrapping_add(y)
                } else {
                    x.wrapping_sub(y)
                }))
            }
            Imp::IntervalTuple {
                subtract,
                accumulate,
            } => {
                let y = low64(b) as i64;
                let y = if *subtract { y.wrapping_neg() } else { y };
                let mut elements = match a {
                    Value::Tuple(elements) => elements.to_vec(),
                    single => vec![single.clone()],
                };
                match elements.last_mut() {
                    Some(last) if *accumulate => {
                        *last = Value::Int64((low64(last) as i64).wrapping_add(y))
                    }
                    Some(_) => elements.push(Value::Int64(y)),
                    // An empty tuple stays empty, as its type does.
                    None => {}
                }
                Ok(Value::Tuple(elements.into_boxed_slice()))
            }
            Imp::FixedBitwise { op } => {
                let (x, y) = (bytes(a), bytes(b));
                let combine = |(p, q): (&u8, &u8)| match op {
                    ArithmeticOp::BitAnd => p & q,
                    ArithmeticOp::BitOr => p | q,
                    _ => p ^ q,
                };
                Ok(Value::String(x.iter().zip(y).map(combine).collect()))
            }
            Imp::StringShift { left, fixed, b: tb } => {
                string_shift(*left, *fixed, *tb, bytes(a), b)
            }
            Imp::Temporal(kernel) => kernel.apply(a, b),
            Imp::Arrays { name, element } => {
                let (xs, ys) = (elements(a), elements(b));
                if xs.len() != ys.len() {
                    return Err(Error::new(
                        ErrorCode::SizesOfArraysDontMatch,
                        format!("Two arguments for function {name} must have equal sizes"),
                    ));
                }
                let out = xs
                    .iter()
                    .zip(ys)
                    .map(|(x, y)| element.apply(x, y))
                    .collect::<Result<Box<[Value]>>>()?;
                Ok(Value::Array(out))
            }
            Imp::ArrayByNumber {
                array_left,
                element,
            } => {
                let out = if *array_left {
                    elements(a)
                        .iter()
                        .map(|x| element.apply(x, b))
                        .collect::<Result<Box<[Value]>>>()?
                } else {
                    elements(b)
                        .iter()
                        .map(|y| element.apply(a, y))
                        .collect::<Result<Box<[Value]>>>()?
                };
                Ok(Value::Array(out))
            }
            Imp::Tuple { swap, call } => {
                let args = if *swap {
                    [b.clone(), a.clone()]
                } else {
                    [a.clone(), b.clone()]
                };
                call.eval(&args, |k, v| k.apply(&v[0], &v[1]))
            }
        }
    }
}

/**
 * The kernel of `op` over the operand types `a` and `b` (domains and `Bool` already as
 * the types they compute as), whose result type is `result`. The branches follow the
 * type rule's order, so each pair reaches the computation its type came from.
 */
fn plan(op: ArithmeticOp, a: &DataType, b: &DataType, result: &DataType) -> Result<Imp> {
    match (op, a, b) {
        (ArithmeticOp::Plus | ArithmeticOp::Minus, DataType::Array(x), DataType::Array(y)) => {
            let (element, _) = ArithKernel::new(op, x, y)?;
            return Ok(Imp::Arrays {
                name: op.function_name(),
                element: Box::new(element),
            });
        }
        (
            ArithmeticOp::Minus,
            DataType::DateTime64(..) | DataType::DateTime(_),
            DataType::DateTime64(..) | DataType::DateTime(_),
        )
        | (
            ArithmeticOp::Minus,
            DataType::Time64(_) | DataType::Time,
            DataType::Time64(_) | DataType::Time,
        ) if result.is_decimal() => {
            return Ok(Imp::Temporal(TemporalKernel::difference(a, b)));
        }
        (
            ArithmeticOp::Plus,
            DataType::Date | DataType::Date32,
            DataType::Time | DataType::Time64(_),
        ) => {
            return Ok(Imp::Temporal(TemporalKernel::date_plus_time(true, a, b)));
        }
        (
            ArithmeticOp::Plus,
            DataType::Time | DataType::Time64(_),
            DataType::Date | DataType::Date32,
        ) => {
            return Ok(Imp::Temporal(TemporalKernel::date_plus_time(false, b, a)));
        }
        (
            ArithmeticOp::Multiply
            | ArithmeticOp::Divide
            | ArithmeticOp::IntDiv
            | ArithmeticOp::Modulo,
            DataType::Array(x),
            y,
        ) if is_number(y) => {
            let (element, _) = ArithKernel::new(op, x, y)?;
            return Ok(Imp::ArrayByNumber {
                array_left: true,
                element: Box::new(element),
            });
        }
        (
            ArithmeticOp::Multiply
            | ArithmeticOp::Divide
            | ArithmeticOp::IntDiv
            | ArithmeticOp::Modulo,
            x,
            DataType::Array(y),
        ) if is_number(x) => {
            let (element, _) = ArithKernel::new(op, x, y)?;
            return Ok(Imp::ArrayByNumber {
                array_left: false,
                element: Box::new(element),
            });
        }
        _ => {}
    }
    // The IP types compute as their numbers; the type rule let them through only with
    // each other and with integers.
    let as_number = |t: &DataType| match t {
        DataType::IPv4 => DataType::UInt32,
        DataType::IPv6 => DataType::UInt128,
        t => t.clone(),
    };
    plan_scalar(op, &as_number(a), &as_number(b), result)
}

/** The second stage of [`plan`]: dates and intervals, the tuple forms, then the scalar computations. */
fn plan_scalar(op: ArithmeticOp, a: &DataType, b: &DataType, result: &DataType) -> Result<Imp> {
    let is_moved = |t: &DataType| is_temporal(t) || *t == DataType::String;
    if op.is_additive() && is_moved(a) != is_moved(b) {
        let (value, delta) = if is_moved(a) { (a, b) } else { (b, a) };
        if matches!(delta, DataType::Interval(_))
            || (is_number(delta) && *value != DataType::String)
        {
            return Ok(Imp::Temporal(TemporalKernel::moving(
                op,
                value,
                delta,
                is_moved(a),
            )));
        }
    }

    let tuple_call = |form: TupleForm, swap: bool, name: &str| -> Result<Imp> {
        let (x, y) = if swap { (b, a) } else { (a, b) };
        let call = Dispatch::new(
            TupleSource { op, form },
            name,
            FunctionDefaults::standard(),
            &[ArgType::column(x), ArgType::column(y)],
        )?;
        Ok(Imp::Tuple {
            swap,
            call: Box::new(call),
        })
    };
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
        return tuple_call(TupleForm::WithTuple, false, name);
    }
    if op.is_additive() && is_temporal(a) != is_temporal(b) && (is_tuple(a) || is_tuple(b)) {
        let name = if op == ArithmeticOp::Plus {
            "addTupleOfIntervals"
        } else {
            "subtractTupleOfIntervals"
        };
        return tuple_call(TupleForm::DateWithTuple, is_tuple(a), name);
    }
    if op.is_additive()
        && let DataType::Interval(kind) = b
    {
        let last = match a {
            DataType::Interval(k) if k != kind => Some(Some(a)),
            DataType::Tuple(def)
                if def
                    .elements
                    .iter()
                    .all(|e| matches!(e, DataType::Interval(_))) =>
            {
                Some(def.elements.last())
            }
            _ => None,
        };
        if let Some(last) = last {
            return Ok(Imp::IntervalTuple {
                subtract: op == ArithmeticOp::Minus,
                accumulate: last == Some(b),
            });
        }
    }
    if (op == ArithmeticOp::Multiply || op.is_division())
        && ((is_tuple(a.remove_nullable()) && is_number(b.remove_nullable()))
            || (is_tuple(b.remove_nullable()) && is_number(a.remove_nullable())))
    {
        let name = match op {
            ArithmeticOp::Multiply => "tupleMultiplyByNumber",
            ArithmeticOp::IntDiv => "tupleIntDivByNumber",
            ArithmeticOp::Modulo => "tupleModuloByNumber",
            _ => "tupleDivideByNumber",
        };
        return tuple_call(TupleForm::ByNumber, is_number(a), name);
    }
    scalar(op, a, b, result)
}

/** The scalar computations: strings, intervals, `intDiv`, `Decimal`, numbers, and the date types as numbers. */
fn scalar(op: ArithmeticOp, a: &DataType, b: &DataType, result: &DataType) -> Result<Imp> {
    if a.is_string_or_fixed_string() || b.is_string_or_fixed_string() {
        if !op.is_shift() {
            return Ok(Imp::FixedBitwise { op });
        }
        let b = integer(b);
        return Ok(Imp::StringShift {
            left: op == ArithmeticOp::BitShiftLeft,
            fixed: matches!(a, DataType::FixedString(_)),
            b,
        });
    }
    if matches!(a, DataType::Interval(_)) {
        return Ok(Imp::Interval { op });
    }
    let result_int = || IntTy::of(result).expect("an integer result");
    if op == ArithmeticOp::IntDiv {
        if a.is_decimal() || b.is_decimal() {
            if a.is_float() || b.is_float() {
                // A Decimal and a float both compute as Float64.
                return Ok(Imp::FloatIntDiv {
                    a: Reader::of(a),
                    b: Reader::of(b),
                    a_float: Some(FloatTy::F64),
                    b_float: Some(FloatTy::F64),
                    result: result_int(),
                });
            }
            let quotient = decimal_quotient_type(a, b);
            let kernel = DecimalKernel::new(op, a, b, &quotient);
            return Ok(Imp::DecimalIntDiv {
                kernel,
                cast: Caster::new(&quotient, result, CastMode::Cast)?,
            });
        }
        if a.is_float() || b.is_float() {
            return Ok(Imp::FloatIntDiv {
                a: Reader::of(a),
                b: Reader::of(b),
                a_float: FloatTy::of(a),
                b_float: FloatTy::of(b),
                result: result_int(),
            });
        }
        return Ok(Imp::IntDiv {
            a: integer(a),
            b: integer(b),
            result: result_int(),
        });
    }
    if result.is_float() {
        return Ok(Imp::Float {
            op,
            a: Reader::of(a),
            b: Reader::of(b),
            single: *result == DataType::Float32,
        });
    }
    if result.is_decimal() {
        return Ok(Imp::Decimal(DecimalKernel::new(op, a, b, result)));
    }
    let result = result_int();
    Ok(match op {
        ArithmeticOp::BitShiftLeft | ArithmeticOp::BitShiftRight => Imp::Shift {
            left: op == ArithmeticOp::BitShiftLeft,
            a: integer(a),
            b: integer(b),
            result,
        },
        ArithmeticOp::Modulo => Imp::Modulo {
            a: integer(a),
            b: integer(b),
            result,
        },
        op if result.bits <= 64 => Imp::Narrow { op, result },
        op => Imp::Wide { op, result },
    })
}

/**
 * The integer family an operand computes as: the integers, `Date` as `UInt16`,
 * `DateTime` as `UInt32`, `Time` as `Int32`.
 */
fn integer(t: &DataType) -> IntTy {
    IntTy::of(t).unwrap_or(match t {
        DataType::Date => IntTy::U16,
        DataType::DateTime(_) => IntTy::U32,
        _ => IntTy::I32,
    })
}

/**
 * The `Decimal` type `intDiv` divides in before it converts to an integer: the wider
 * width and the dividend's scale for two `Decimal`s, else the `Decimal` operand's type.
 */
fn decimal_quotient_type(a: &DataType, b: &DataType) -> DataType {
    match (a, b) {
        (
            DataType::Decimal {
                precision: pa,
                scale,
            },
            DataType::Decimal { precision: pb, .. },
        ) => {
            let width = DecimalWidth::of_precision(*pa).max(DecimalWidth::of_precision(*pb));
            DataType::Decimal {
                precision: width.max_precision(),
                scale: *scale,
            }
        }
        (DataType::Decimal { .. }, _) => a.clone(),
        _ => b.clone(),
    }
}

/** The low 64 bits of an integer value. */
fn low64(v: &Value) -> u64 {
    match v {
        Value::UInt64(x) => *x,
        Value::Int64(x) => *x as u64,
        other => Int::of_value(other).bits().low_u64(),
    }
}

/** The low 64 bits of `op(x, y)` from the low 64 bits of the operands. */
fn narrow(op: ArithmeticOp, x: u64, y: u64) -> u64 {
    match op {
        ArithmeticOp::Plus => x.wrapping_add(y),
        ArithmeticOp::Minus => x.wrapping_sub(y),
        ArithmeticOp::Multiply => x.wrapping_mul(y),
        ArithmeticOp::BitAnd => x & y,
        ArithmeticOp::BitOr => x | y,
        _ => x ^ y,
    }
}

/** The low bits of `bits` as a value of the family `to`, of 64 bits or fewer. */
fn wrap64(bits: u64, to: IntTy) -> Value {
    match (to.bits, to.signed) {
        (8, false) => Value::UInt64(bits as u8 as u64),
        (16, false) => Value::UInt64(bits as u16 as u64),
        (32, false) => Value::UInt64(bits as u32 as u64),
        (64, false) => Value::UInt64(bits),
        (8, true) => Value::Int64(bits as i8 as i64),
        (16, true) => Value::Int64(bits as i16 as i64),
        (32, true) => Value::Int64(bits as i32 as i64),
        _ => Value::Int64(bits as i64),
    }
}

fn bytes(v: &Value) -> &[u8] {
    v.as_bytes().unwrap_or_default()
}

fn elements(v: &Value) -> &[Value] {
    v.as_slice().unwrap_or_default()
}

fn division_by_zero() -> Error {
    Error::new(ErrorCode::IllegalDivision, "Division by zero")
}

fn min_by_minus_one() -> Error {
    Error::new(
        ErrorCode::IllegalDivision,
        "Division of minimal signed number by minus one",
    )
}

/** The shift count `b` of family `tb`: a 64-bit-or-narrower integer that is not negative. */
fn shift_count(left: bool, tb: IntTy, b: &Value) -> Result<Int> {
    let name = if left {
        "bit_shift_left"
    } else {
        "bit_shift_right"
    };
    if tb.bits > 64 {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!("{name} is not implemented for big integers as second argument"),
        ));
    }
    let n = Int::of_value(b);
    if n.is_negative() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "The number of shift positions needs to be a non-negative value",
        ));
    }
    Ok(n)
}

/**
 * `a << b` or `a >> b`: 0 once the count reaches the width of `a`'s family, else the
 * shift of `a` converted to the result family (arithmetic `>>` for a signed result).
 */
fn shift(left: bool, ta: IntTy, tb: IntTy, result: IntTy, a: &Value, b: &Value) -> Result<Value> {
    let n = shift_count(left, tb, b)?;
    if !n.fits(IntTy {
        bits: 32,
        signed: false,
    }) || n.low_i64() >= i64::from(ta.bits)
    {
        return Ok(Int::from_u64(0).wrap(result));
    }
    let n = n.low_i64() as u32;
    let x = Int::of_value(a).wrapped(result);
    let bits = if left {
        x.bits() << n
    } else if result.signed {
        (x.as_i256() >> n).as_u256()
    } else {
        x.bits() >> n
    };
    Ok(Int::from_bits(bits).wrap(result))
}

/**
 * `intDiv(a, b)` of integers. With a signed operand, both are read as signed numbers of
 * the dividend's width, the divisor at its own width when that is not narrower.
 * The exact quotient wraps to the result width.
 */
fn int_div(ta: IntTy, tb: IntTy, result: IntTy, a: &Value, b: &Value) -> Result<Value> {
    let (x, y) = (Int::of_value(a), Int::of_value(b));
    if !ta.signed && !tb.signed {
        let (q, _) = x.bits().div_rem(y.bits()).ok_or_else(division_by_zero)?;
        return Ok(Int::from_bits(q).wrap(result));
    }
    let sa = IntTy {
        bits: ta.bits,
        signed: true,
    };
    let sb = if ta.bits <= tb.bits {
        IntTy {
            bits: tb.bits,
            signed: true,
        }
    } else {
        sa
    };
    let (x, y) = (x.wrapped(sa), y.wrapped(sb));
    if y.is_zero() {
        return Err(division_by_zero());
    }
    if x.is_min_of(sa) && y.is_minus_one() {
        return Err(min_by_minus_one());
    }
    let (q, _) = x
        .as_i256()
        .div_rem(y.as_i256())
        .ok_or_else(division_by_zero)?;
    Ok(Int::from_i256(q).wrap(result))
}

/**
 * `a % b` of integers, as the engine's `ModuloImpl`: with a 128- or 256-bit operand,
 * in the wider operand's family (the divisor's when the dividend is not wider); else in
 * the type C++'s usual arithmetic conversions give the two. The remainder has the
 * dividend's sign and wraps to the result.
 */
fn modulo(ta: IntTy, tb: IntTy, result: IntTy, a: &Value, b: &Value) -> Result<Value> {
    let (x, y) = (Int::of_value(a), Int::of_value(b));
    if y.is_zero() {
        return Err(division_by_zero());
    }
    if ta.signed && tb.signed && x.is_min_of(ta) && y.is_minus_one() {
        return Err(min_by_minus_one());
    }
    let common = if ta.bits > 64 || tb.bits > 64 {
        if tb.bits > 64 && ta.bits <= tb.bits {
            tb
        } else {
            ta
        }
    } else {
        usual_conversion(ta, tb)
    };
    let (x, y) = (x.wrapped(common), y.wrapped(common));
    let r = if common.signed {
        let (_, r) = x
            .as_i256()
            .div_rem(y.as_i256())
            .ok_or_else(division_by_zero)?;
        Int::from_i256(r)
    } else {
        let (_, r) = x.bits().div_rem(y.bits()).ok_or_else(division_by_zero)?;
        Int::from_bits(r)
    };
    Ok(r.wrap(result))
}

/**
 * The family C++'s usual arithmetic conversions compute two integers of at most 64 bits
 * in: both are promoted to at least `int`; then the wider of one signedness, the
 * unsigned one when it is at least as wide as the signed one, or else the signed one.
 */
fn usual_conversion(a: IntTy, b: IntTy) -> IntTy {
    let promote = |t: IntTy| if t.bits < 32 { IntTy::I32 } else { t };
    let (a, b) = (promote(a), promote(b));
    if a.signed == b.signed {
        return if a.bits >= b.bits { a } else { b };
    }
    let (signed, unsigned) = if a.signed { (a, b) } else { (b, a) };
    if unsigned.bits >= signed.bits {
        unsigned
    } else {
        signed
    }
}

/** How an operand of a float computation reads as a float. */
#[derive(Debug, Clone, Copy)]
enum Reader {
    Float,
    Integer,
    Decimal(u8),
}

impl Reader {
    fn of(t: &DataType) -> Reader {
        match t {
            DataType::Decimal { scale, .. } => Reader::Decimal(*scale),
            t if t.is_float() => Reader::Float,
            _ => Reader::Integer,
        }
    }

    /** The nearest `f64`, as `static_cast<Float64>`. */
    fn f64(self, v: &Value) -> f64 {
        match (self, v) {
            (_, Value::Float64(x)) => *x,
            (_, Value::UInt64(x)) => *x as f64,
            (Reader::Decimal(scale), v) => decimal_to_f64(v.as_i256().unwrap_or_default(), scale),
            (_, Value::Int64(x)) => *x as f64,
            (_, v) => Int::of_value(v).to_f64(),
        }
    }

    /** The nearest `f32`, as `static_cast<Float32>`: integers round once, not through `f64`. */
    fn f32(self, v: &Value) -> f32 {
        match (self, v) {
            (_, Value::Float64(x)) => *x as f32,
            (Reader::Integer, Value::UInt64(x)) => *x as f32,
            (Reader::Integer, Value::Int64(x)) => *x as f32,
            (r, v) => r.f64(v) as f32,
        }
    }
}

/** `+`, `-`, `*`, `/`, or `%` of two numbers read as floats. */
fn float(op: ArithmeticOp, ra: Reader, rb: Reader, single: bool, a: &Value, b: &Value) -> f64 {
    if single {
        let (x, y) = (ra.f32(a), rb.f32(b));
        return f64::from(match op {
            ArithmeticOp::Plus => x + y,
            ArithmeticOp::Minus => x - y,
            _ => x * y,
        });
    }
    let (x, y) = (ra.f64(a), rb.f64(b));
    match op {
        ArithmeticOp::Plus => x + y,
        ArithmeticOp::Minus => x - y,
        ArithmeticOp::Multiply => x * y,
        ArithmeticOp::Divide => x / y,
        // The engine's remainder of floats, which is not `fmod`'s for large quotients.
        _ => x - (x / y).trunc() * y,
    }
}

/** The largest finite value of a float family. */
fn float_max(t: FloatTy) -> f64 {
    match t {
        FloatTy::F16 => f64::from(f16_to_f32(0x7bff)),
        FloatTy::BF16 => f64::from(bf16_to_f32(0x7f7f)),
        FloatTy::F32 => f64::from(f32::MAX),
        FloatTy::F64 => f64::MAX,
    }
}

/**
 * `intDiv(a, b)` with a float operand: both must be finite and below the float type's
 * maximum, the quotient is computed in the wider float type of the float operands (a
 * `BFloat16` quotient rounded as the engine's `BFloat16` division does), and it must lie
 * strictly inside the result's range before it truncates.
 */
fn float_int_div(
    ra: Reader,
    rb: Reader,
    a_float: Option<FloatTy>,
    b_float: Option<FloatTy>,
    result: IntTy,
    a: &Value,
    b: &Value,
) -> Result<Value> {
    let too_large = || {
        Error::new(
            ErrorCode::IllegalDivision,
            "Cannot perform integer division on infinite or too large floating point numbers",
        )
    };
    let (x, y) = (ra.f64(a), rb.f64(b));
    for (v, t) in [(x, a_float), (y, b_float)] {
        if let Some(t) = t
            && (v.is_nan() || v >= float_max(t) || v <= -float_max(t))
        {
            return Err(too_large());
        }
    }
    if y == 0.0 {
        return Err(division_by_zero());
    }
    let division = match (a_float, b_float) {
        (Some(p), Some(q)) => wider_float(p, q),
        (Some(p), None) | (None, Some(p)) => p,
        (None, None) => FloatTy::F64,
    };
    // The operands convert to the division's type first: an integer rounds once, and a
    // BFloat16 division divides BFloat16 values as Float32 and truncates the quotient.
    let bf16 = |x: f32| bf16_to_f32(bf16_from_f32(x));
    let q = match division {
        FloatTy::F64 => x / y,
        FloatTy::F32 => f64::from(ra.f32(a) / rb.f32(b)),
        FloatTy::F16 => round_to_f16(round_to_f16(x) / round_to_f16(y)),
        FloatTy::BF16 => f64::from(bf16(bf16(ra.f32(a)) / bf16(rb.f32(b)))),
    };
    let (min, max) = int_range(result);
    if q.is_nan() || q >= max || q <= min {
        return Err(Error::new(
            ErrorCode::IllegalDivision,
            "Cannot perform integer division, because it will produce infinite or too large number",
        ));
    }
    Ok(Int::trunc_f64(q).wrap(result))
}

fn wider_float(p: FloatTy, q: FloatTy) -> FloatTy {
    match (p, q) {
        (FloatTy::F64, _) | (_, FloatTy::F64) => FloatTy::F64,
        (FloatTy::F32, _) | (_, FloatTy::F32) => FloatTy::F32,
        (FloatTy::F16, FloatTy::BF16) | (FloatTy::BF16, FloatTy::F16) => FloatTy::F32,
        (FloatTy::F16, FloatTy::F16) => FloatTy::F16,
        (FloatTy::BF16, FloatTy::BF16) => FloatTy::BF16,
    }
}

/**
 * The smallest and largest value of an integer family as the nearest floats, the bounds
 * The engine compares a quotient with (`Int64`'s largest value rounds up to 2^63).
 */
fn int_range(t: IntTy) -> (f64, f64) {
    let value_bits = if t.signed { t.bits - 1 } else { t.bits };
    let max = if value_bits < 64 {
        ((1u64 << value_bits) - 1) as f64
    } else {
        2f64.powi(value_bits as i32)
    };
    if t.signed {
        (-2f64.powi(value_bits as i32), max)
    } else {
        (0.0, max)
    }
}

/**
 * `a << b` or `a >> b` of a string as one big-endian number of its bytes: a `String`
 * grows to the left and keeps every bit, a `FixedString` keeps its length; a count of the
 * string's bit length or more gives an empty string, or zero bytes.
 */
fn string_shift(left: bool, fixed: bool, tb: IntTy, s: &[u8], b: &Value) -> Result<Value> {
    let n = shift_count(left, tb, b)?;
    let total = 8 * s.len() as u128;
    let count = if n.fits(IntTy::U64) {
        u128::from(n.low_i64() as u64)
    } else {
        u128::MAX
    };
    if count >= total {
        return Ok(Value::String(if fixed {
            vec![0; s.len()].into()
        } else {
            Box::default()
        }));
    }
    let (bytes, bits) = ((count / 8) as usize, (count % 8) as u32);
    let out = match (left, fixed) {
        (true, false) => {
            let mut out = Vec::with_capacity(s.len() + bytes + 1);
            if bits == 0 {
                out.extend_from_slice(s);
            } else {
                let mut previous = 0u8;
                for &c in s {
                    out.push((c >> (8 - bits)) | previous);
                    previous = c << bits;
                }
                out.push(previous);
            }
            out.resize(out.len() + bytes, 0);
            out
        }
        (true, true) => {
            let mut out = vec![0u8; s.len()];
            let kept = &s[bytes..];
            for (i, &c) in kept.iter().enumerate() {
                let next = kept
                    .get(i + 1)
                    .map_or(0, |&n| if bits == 0 { 0 } else { n >> (8 - bits) });
                out[i] = (c << bits) | next;
            }
            out
        }
        (false, _) => {
            let kept = &s[..s.len() - bytes];
            let mut out = Vec::with_capacity(if fixed { s.len() } else { kept.len() });
            if fixed {
                out.resize(bytes, 0);
            }
            for (i, &c) in kept.iter().enumerate() {
                let carry = if i == 0 || bits == 0 {
                    0
                } else {
                    kept[i - 1] << (8 - bits)
                };
                out.push((c >> bits) | carry);
            }
            out
        }
    };
    Ok(Value::String(out.into_boxed_slice()))
}

/** A `Decimal` computation in the result's width. */
#[derive(Debug)]
struct DecimalKernel {
    op: ArithmeticOp,
    width: DecimalWidth,
    /** The width's native integer: an integer operand is converted to it first, wrapping. */
    native: IntTy,
    a_decimal: bool,
    b_decimal: bool,
    scale: Scale,
}

/** The rescaling a `Decimal` computation does before it applies the operator. */
#[derive(Debug)]
enum Scale {
    None,
    /** `+` and `-`: the left operand is multiplied up to the result scale. */
    Left(I256),
    /** `+` and `-`: the right operand is. */
    Right(I256),
    /**
     * `/` and `intDiv` by a `Decimal`: the dividend is multiplied by 10^S of the divisor
     * (twice for an integer dividend); `None` when that factor overflows the width.
     */
    Dividend(Option<I256>),
    /**
     * `/`, `intDiv`, or `%` by a `Decimal` whose scale exceeds the result's: every value
     * fails with `DECIMAL_OVERFLOW`. the engine fails so when the division runs, not when
     * it is typed, so `toTypeName(d / d2)` over columns still names the type and an empty
     * table divides without an error.
     */
    Refused,
}

/**
 * `x * y` in the native integer of `width`: `None` when a 32- or 64-bit product
 * overflows; a 128- or 256-bit product wraps, because the engine's `mulOverflow` does
 * not check the wide integers (its additions do).
 */
fn mul_in(width: DecimalWidth, x: I256, y: I256) -> Option<I256> {
    match width {
        DecimalWidth::W32 | DecimalWidth::W64 => x.checked_mul(y).filter(|v| fits_width(*v, width)),
        DecimalWidth::W128 => Some(I256::from_i128(x.wrapping_mul(y).low_i128())),
        DecimalWidth::W256 => Some(x.wrapping_mul(y)),
    }
}

impl DecimalKernel {
    /**
     * The computation of `op` over `a` and `b` into the `Decimal` type `result`. A
     * division or remainder by a `Decimal` whose scale exceeds the result's is
     * [`Scale::Refused`]: it fails when applied.
     */
    fn new(op: ArithmeticOp, a: &DataType, b: &DataType, result: &DataType) -> DecimalKernel {
        let DataType::Decimal { scale: rs, .. } = *result else {
            unreachable!("a Decimal result")
        };
        let width = result.decimal_width().expect("a Decimal result");
        let native = match width {
            DecimalWidth::W32 => IntTy::I32,
            DecimalWidth::W64 => IntTy::I64,
            DecimalWidth::W128 => IntTy {
                bits: 128,
                signed: true,
            },
            DecimalWidth::W256 => IntTy {
                bits: 256,
                signed: true,
            },
        };
        let scale_of = |t: &DataType| match t {
            DataType::Decimal { scale, .. } => Some(*scale),
            _ => None,
        };
        let (sa, sb) = (scale_of(a), scale_of(b));
        let refused = op.is_division() && sb.is_some_and(|sb| rs < sb);
        // An integer operand of `+` or `-` is scaled to the result scale, a Decimal one by the difference.
        let factor = |s: Option<u8>| {
            let delta = s.map_or(rs, |s| rs - s);
            (delta > 0).then(|| pow10(u32::from(delta)))
        };
        let scale = match op {
            _ if refused => Scale::Refused,
            ArithmeticOp::Plus | ArithmeticOp::Minus => match (factor(sa), factor(sb)) {
                (Some(m), _) => Scale::Left(m),
                (None, Some(m)) => Scale::Right(m),
                (None, None) => Scale::None,
            },
            ArithmeticOp::Divide | ArithmeticOp::IntDiv => match sb {
                Some(sb) => {
                    let m = pow10(u32::from(sb));
                    let m = if sa.is_some() {
                        Some(m)
                    } else {
                        mul_in(width, m, m)
                    };
                    Scale::Dividend(m)
                }
                None => Scale::None,
            },
            _ => Scale::None,
        };
        DecimalKernel {
            op,
            width,
            native,
            a_decimal: sa.is_some(),
            b_decimal: sb.is_some(),
            scale,
        }
    }

    /** An operand as the width's native integer: a `Decimal`'s unscaled value, an integer converted to it. */
    fn read(&self, v: &Value, decimal: bool) -> I256 {
        if decimal {
            v.as_i256().unwrap_or_default()
        } else {
            Int::of_value(v).wrapped(self.native).as_i256()
        }
    }

    fn checked(&self, v: Option<I256>) -> Result<I256> {
        v.filter(|v| fits_width(*v, self.width))
            .ok_or_else(|| Error::new(ErrorCode::DecimalOverflow, "Decimal math overflow"))
    }

    /** `x * y` by [`mul_in`], an overflow as `DECIMAL_OVERFLOW`. */
    fn mul(&self, x: I256, y: I256) -> Result<I256> {
        self.checked(mul_in(self.width, x, y))
    }

    /**
     * The result over the operands `a` and `b`.
     *
     * # Errors
     *
     * * `DECIMAL_OVERFLOW` - the result, or a rescaled operand, does not fit the width,
     *   or the kernel is [`Scale::Refused`] ("Decimal result's scale is less than
     *   argument's one").
     * * `ILLEGAL_DIVISION` - a division or remainder by zero, or of the width's minimum
     *   by -1.
     */
    fn apply(&self, a: &Value, b: &Value) -> Result<Value> {
        if matches!(self.scale, Scale::Refused) {
            return Err(Error::new(
                ErrorCode::DecimalOverflow,
                "Decimal result's scale is less than argument's one",
            ));
        }
        let (x, y) = (self.read(a, self.a_decimal), self.read(b, self.b_decimal));
        let r = match self.op {
            ArithmeticOp::Plus | ArithmeticOp::Minus => {
                let (x, y) = match &self.scale {
                    Scale::Left(m) => (self.mul(x, *m)?, y),
                    Scale::Right(m) => (x, self.mul(y, *m)?),
                    _ => (x, y),
                };
                self.checked(if self.op == ArithmeticOp::Plus {
                    x.checked_add(y)
                } else {
                    x.checked_sub(y)
                })?
            }
            ArithmeticOp::Multiply => self.mul(x, y)?,
            op => {
                let x = match &self.scale {
                    Scale::Dividend(m) => self.checked(m.and_then(|m| mul_in(self.width, x, m)))?,
                    _ => x,
                };
                if y.is_zero() {
                    return Err(division_by_zero());
                }
                let (min, _) = crate::num::native_range(self.width);
                if x == min && y == I256::from_i64(-1) {
                    return Err(min_by_minus_one());
                }
                let (q, r) = x.div_rem(y).ok_or_else(division_by_zero)?;
                if op == ArithmeticOp::Modulo { r } else { q }
            }
        };
        Ok(Value::from_decimal(r, self.width))
    }
}

/** The tuple forms of the operators, each planned as its own call over the tuples. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TupleForm {
    /** `tuplePlus`, `tupleMinus`, and `dot_product`: a tuple with a tuple. */
    WithTuple,
    /** `tupleMultiplyByNumber`, `tupleDivideByNumber`, ...: a tuple with a number, in this order. */
    ByNumber,
    /** `addTupleOfIntervals` and `subtractTupleOfIntervals`: a date, then a tuple of intervals. */
    DateWithTuple,
}

/** An operator's tuple form as a [`KernelSource`]: the function defaults apply around the tuples. */
#[derive(Debug, Clone, Copy)]
pub(crate) struct TupleSource {
    op: ArithmeticOp,
    form: TupleForm,
}

/** The calls a tuple form makes over the elements. */
#[derive(Debug)]
pub(crate) enum TupleKernel {
    /** Element `i` of the result is call `i` over element `i` of the tuple (and of the other tuple, or the number). */
    Elements {
        by_number: bool,
        calls: Box<[Dispatch<ArithSource>]>,
    },
    /** The dot product: the products, then the running sums left to right. */
    Dot {
        products: Box<[Dispatch<ArithSource>]>,
        sums: Box<[Dispatch<ArithSource>]>,
    },
    /** The date moved by each interval in turn. */
    Fold(Box<[Dispatch<ArithSource>]>),
}

fn illegal_argument(name: &str, t: &DataType) -> Error {
    Error::new(
        ErrorCode::IllegalTypeOfArgument,
        format!("Illegal type {t} of argument of function {name}"),
    )
}

impl KernelSource for TupleSource {
    type Kernel = TupleKernel;

    fn build(&self, args: &[DataType]) -> Result<(TupleKernel, DataType)> {
        let op = self.op;
        let column = |a: &DataType, b: &DataType, op: ArithmeticOp| {
            ArithSource::dispatch(op, ArgType::column(a), ArgType::column(b))
        };
        match self.form {
            TupleForm::WithTuple => {
                let (DataType::Tuple(x), DataType::Tuple(y)) = (&args[0], &args[1]) else {
                    let other = if is_tuple(&args[0]) {
                        &args[1]
                    } else {
                        &args[0]
                    };
                    return Err(illegal_argument(op.function_name(), other));
                };
                if x.elements.len() != y.elements.len() {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        format!(
                            "Expected tuples of the same size as arguments 0 and 1 of function {}, got {} and {}",
                            op.function_name(),
                            args[0],
                            args[1]
                        ),
                    ));
                }
                let pairs = x.elements.iter().zip(y.elements.iter());
                if op != ArithmeticOp::Multiply {
                    let calls = pairs
                        .map(|(e, f)| column(e, f, op))
                        .collect::<Result<Box<[_]>>>()?;
                    let types: Vec<DataType> =
                        calls.iter().map(|c| c.result_type().clone()).collect();
                    return Ok((
                        TupleKernel::Elements {
                            by_number: false,
                            calls,
                        },
                        DataType::tuple(types, None)?,
                    ));
                }
                let products = pairs
                    .map(|(e, f)| column(e, f, ArithmeticOp::Multiply))
                    .collect::<Result<Box<[_]>>>()?;
                let mut sums: Vec<Dispatch<ArithSource>> = Vec::new();
                let mut sum = products.first().map(|p| p.result_type().clone());
                for p in products.iter().skip(1) {
                    let call = column(
                        sum.as_ref().expect("a first product"),
                        p.result_type(),
                        ArithmeticOp::Plus,
                    )?;
                    sum = Some(call.result_type().clone());
                    sums.push(call);
                }
                let result = sum.unwrap_or(DataType::UInt8);
                Ok((
                    TupleKernel::Dot {
                        products,
                        sums: sums.into_boxed_slice(),
                    },
                    result,
                ))
            }
            TupleForm::ByNumber => {
                let DataType::Tuple(def) = &args[0] else {
                    return Err(illegal_argument(op.function_name(), &args[0]));
                };
                let calls = def
                    .elements
                    .iter()
                    .map(|e| column(e, &args[1], op))
                    .collect::<Result<Box<[_]>>>()?;
                let types: Vec<DataType> = calls.iter().map(|c| c.result_type().clone()).collect();
                Ok((
                    TupleKernel::Elements {
                        by_number: true,
                        calls,
                    },
                    DataType::tuple(types, None)?,
                ))
            }
            TupleForm::DateWithTuple => {
                let name = if op == ArithmeticOp::Plus {
                    "addTupleOfIntervals"
                } else {
                    "subtractTupleOfIntervals"
                };
                let date = &args[0];
                if !date.is_date_or_date_time() {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        format!(
                            "A value of illegal type was provided as 1st argument 'date_or_datetime' to function '{name}'. Expected: Date, Date32, DateTime or DateTime64, got: {date}"
                        ),
                    ));
                }
                let DataType::Tuple(def) = &args[1] else {
                    return Err(illegal_argument(name, &args[1]));
                };
                let mut moved = date.clone();
                let mut calls = Vec::with_capacity(def.elements.len());
                for e in def.elements.iter() {
                    let call = column(&moved, e, op)?;
                    moved = call.result_type().clone();
                    calls.push(call);
                }
                Ok((TupleKernel::Fold(calls.into_boxed_slice()), moved))
            }
        }
    }
}

impl TupleKernel {
    fn apply(&self, a: &Value, b: &Value) -> Result<Value> {
        match self {
            TupleKernel::Elements { by_number, calls } => {
                let xs = elements(a);
                let out = calls
                    .iter()
                    .enumerate()
                    .map(|(i, call)| {
                        let y = if *by_number {
                            b.clone()
                        } else {
                            elements(b)[i].clone()
                        };
                        call.apply(&[xs[i].clone(), y])
                    })
                    .collect::<Result<Box<[Value]>>>()?;
                Ok(Value::Tuple(out))
            }
            TupleKernel::Dot { products, sums } => {
                let (xs, ys) = (elements(a), elements(b));
                let mut sum: Option<Value> = None;
                for (i, product) in products.iter().enumerate() {
                    let p = product.apply(&[xs[i].clone(), ys[i].clone()])?;
                    sum = Some(match sum {
                        None => p,
                        Some(s) => sums[i - 1].apply(&[s, p])?,
                    });
                }
                Ok(sum.unwrap_or(Value::UInt64(0)))
            }
            TupleKernel::Fold(calls) => {
                let intervals = elements(b);
                let mut moved = a.clone();
                for (call, interval) in calls.iter().zip(intervals) {
                    moved = call.apply(&[moved, interval.clone()])?;
                }
                Ok(moved)
            }
        }
    }
}

/**
 * The unary operator `op` as a [`KernelSource`].
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{ArgType, DataType, UnaryOp, UnarySource, Value};
 *
 * let t = DataType::Int8;
 * let abs = UnarySource::dispatch(UnaryOp::Abs, ArgType::column(&t)).unwrap();
 * assert_eq!(abs.result_type().to_string(), "UInt8");
 * assert_eq!(abs.apply(&Value::Int64(-128)).unwrap(), Value::UInt64(128));
 * ```
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnarySource(pub UnaryOp);

impl UnarySource {
    /**
     * `op(arg)` planned with the standard function defaults.
     *
     * # Errors
     *
     * The errors of [`unary_result_type`](crate::unary_result_type) for the type.
     */
    pub fn dispatch(op: UnaryOp, arg: ArgType<'_>) -> Result<Dispatch<UnarySource>> {
        Dispatch::new(
            UnarySource(op),
            op.function_name(),
            FunctionDefaults::standard(),
            &[arg],
        )
    }
}

impl KernelSource for UnarySource {
    type Kernel = UnaryKernel;

    fn build(&self, args: &[DataType]) -> Result<(UnaryKernel, DataType)> {
        UnaryKernel::new(self.0, &args[0])
    }
}

impl Dispatch<UnarySource> {
    /**
     * The operator over `arg`, a value of the planned argument type.
     *
     * # Errors
     *
     * Those of a `Dynamic` element of a tuple: the planning errors for its row's type.
     */
    pub fn apply(&self, arg: &Value) -> Result<Value> {
        self.eval(std::slice::from_ref(arg), |k, v| k.apply(&v[0]))
    }
}

/** A unary operator over a plain type: `negate`, `abs`, or `bit_not`. */
#[derive(Debug)]
pub struct UnaryKernel(UnaryImp);

#[derive(Debug)]
enum UnaryImp {
    /** An integer: the exact result wrapped to the result family (`abs` of the smallest signed value fits its unsigned twin). */
    Integer {
        op: UnaryOp,
        result: IntTy,
    },
    /** `bit_not` of a float: the float converted to the signed integer of its size, then inverted. */
    FloatNot {
        result: IntTy,
    },
    Float {
        op: UnaryOp,
    },
    /** A `Decimal`'s unscaled value, wrapping in its width. */
    Decimal {
        op: UnaryOp,
        native: IntTy,
    },
    Interval,
    /** `bit_not` of a string, byte by byte. */
    Bytes,
    /** `negate` of a tuple, element by element. */
    Tuple(Box<[Dispatch<UnarySource>]>),
}

impl UnaryKernel {
    /**
     * The kernel of `op` over the plain type `arg`, and the type of its result.
     *
     * # Errors
     *
     * The errors of the operator's type rule ([`unary_result_type`](crate::unary_result_type)).
     */
    pub fn new(op: UnaryOp, arg: &DataType) -> Result<(UnaryKernel, DataType)> {
        let result = unary(op, arg)?;
        let t = operand(arg);
        let imp = match &t {
            DataType::Tuple(def) => UnaryImp::Tuple(
                def.elements
                    .iter()
                    .map(|e| UnarySource::dispatch(op, ArgType::column(e)))
                    .collect::<Result<Box<[_]>>>()?,
            ),
            DataType::String | DataType::FixedString(_) => UnaryImp::Bytes,
            DataType::Interval(_) => UnaryImp::Interval,
            DataType::Decimal { precision, .. } => UnaryImp::Decimal {
                op,
                native: match DecimalWidth::of_precision(*precision) {
                    DecimalWidth::W32 => IntTy::I32,
                    DecimalWidth::W64 => IntTy::I64,
                    DecimalWidth::W128 => IntTy {
                        bits: 128,
                        signed: true,
                    },
                    DecimalWidth::W256 => IntTy {
                        bits: 256,
                        signed: true,
                    },
                },
            },
            t if t.is_float() && op == UnaryOp::BitNot => UnaryImp::FloatNot {
                result: IntTy::of(&result).expect("an integer result"),
            },
            t if t.is_float() => UnaryImp::Float { op },
            _ => UnaryImp::Integer {
                op,
                result: IntTy::of(&result).expect("an integer result"),
            },
        };
        // A tuple's element results were planned with the defaults, so the tuple of
        // them is the result; for the other types the rule's result stands.
        Ok((UnaryKernel(imp), result))
    }

    /**
     * `op(v)` over a value of the operand type.
     *
     * # Errors
     *
     * Those of a tuple element's call; see [`Dispatch::eval`].
     */
    pub fn apply(&self, v: &Value) -> Result<Value> {
        Ok(match &self.0 {
            UnaryImp::Integer { op, result } => {
                let x = Int::of_value(v);
                match op {
                    UnaryOp::Negate => {
                        Int::from_bits(U256::ZERO.wrapping_sub(x.bits())).wrap(*result)
                    }
                    UnaryOp::Abs if x.is_negative() => {
                        Int::from_bits(U256::ZERO.wrapping_sub(x.bits())).wrap(*result)
                    }
                    UnaryOp::Abs => x.wrap(*result),
                    UnaryOp::BitNot => Int::from_bits(!x.bits()).wrap(*result),
                }
            }
            UnaryImp::FloatNot { result } => {
                // `static_cast` of an out-of-range float saturates, as `as` does.
                let x = v.as_f64().unwrap_or_default();
                let n = match result.bits {
                    16 => i64::from(x as i16),
                    32 => i64::from(x as i32),
                    _ => x as i64,
                };
                wrap64(!(n as u64), *result)
            }
            UnaryImp::Float { op } => {
                let x = v.as_f64().unwrap_or_default();
                Value::Float64(if *op == UnaryOp::Negate { -x } else { x.abs() })
            }
            UnaryImp::Decimal { op, native } => {
                let x = Int::from_i256(v.as_i256().unwrap_or_default());
                let negated = Int::from_bits(U256::ZERO.wrapping_sub(x.bits()));
                let r = match op {
                    UnaryOp::Abs if !x.is_negative() => x,
                    _ => negated,
                };
                r.wrap(*native)
            }
            UnaryImp::Interval => Value::Int64((low64(v) as i64).wrapping_neg()),
            UnaryImp::Bytes => Value::String(bytes(v).iter().map(|c| !c).collect()),
            UnaryImp::Tuple(calls) => {
                let xs = elements(v);
                Value::Tuple(
                    calls
                        .iter()
                        .zip(xs)
                        .map(|(c, x)| c.apply(x))
                        .collect::<Result<Box<[Value]>>>()?,
                )
            }
        })
    }
}

#[cfg(test)]
mod tests;
