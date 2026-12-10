/*!
 * The comparison operators over values, `equals`, `notEquals`,
 * `less`, `greater`, `lessOrEquals`, and `greaterOrEquals`.
 *
 * [`CompareKernel`] is chosen once from the plain operand types, so a row runs
 * one comparison and never looks at a type:
 *
 * - two numbers of any types compare by their exact values: `-1 < 18446744073709551615`
 *   across `Int64` and `UInt64`, and an integer with a float without rounding either.
 *   NaN is unequal to everything, itself included. `Bool`, `Enum`, `Date`, `Date32`,
 *   `DateTime`, `Time`, and intervals of one kind are numbers here, by their stored
 *   values;
 * - two tuples compare element by element, each pair by its own comparison, so a NULL
 *   element can make the result NULL;
 * - two strings compare by their bytes, a prefix first; with a `FixedString`, as if the
 *   shorter were padded with zero bytes;
 * - an `IPv4` with an `IPv6`, and an `IPv6` with a `FixedString(16)`, compare as `IPv6`;
 * - a `Decimal`, `DateTime64`, or `Time64` with a float compares as `Float64`; with an
 *   integer or another of them, as unscaled integers brought to one scale in the width
 *   chosen for the pair. A value that does not fit that width, or a 32- or
 *   64-bit product that overflows it, fails with `DECIMAL_OVERFLOW`; a wider product
 *   wraps;
 * - two different date and time types convert to their least supertype first;
 * - any other pair converts to its least supertype (never a `Variant`) and compares in
 *   that type's order ([`compare_values`]), where NaN equals NaN and NULL equals NULL,
 *   both beyond every other value. Two arrays with no common type compare element by
 *   element instead, each pair by its own comparison. Without a common type, planning
 *   fails with `NO_COMMON_TYPE` during planning.
 *
 * A collation other than `BINARY` compares the strings it reaches, as `COLLATE` asks. Two tuples may compare each element under its own collation
 * ([`CompareCollation`]), as a row value of columns with different collations does.
 */

use std::cmp::Ordering;
use std::sync::Arc;

use super::dispatch::{Dispatch, KernelSource};
use super::logic::{and3, or3, truth};
use crate::datatype::comparison;
use crate::num::{FloatTy, I256, Int, IntTy, Num, pow10};
use crate::{
    ArgType, CastMode, Caster, Collation, ComparisonOp, DataType, Error, ErrorCode,
    FunctionDefaults, NullOrder, Result, SupertypeMode, TupleDef, Value, compare_bytes,
    compare_values, least_supertype,
};

/**
 * The comparison `op` under `collation` as a [`KernelSource`]: a [`Dispatch`] over it
 * compares values of every pair of types the comparison takes.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{ArgType, Collation, ComparisonOp, CompareSource, DataType, Value};
 *
 * let t = |s: &str| DataType::from_name(s).unwrap();
 * let (a, b) = (t("Int64"), t("Nullable(UInt64)"));
 * let less = CompareSource::dispatch(ComparisonOp::Less, Collation::Binary, ArgType::column(&a), ArgType::column(&b)).unwrap();
 * assert_eq!(less.result_type().to_string(), "Nullable(UInt8)");
 * assert_eq!(less.apply(&[Value::Int64(-1), Value::UInt64(u64::MAX)]).unwrap(), Value::UInt64(1));
 * assert_eq!(less.apply(&[Value::Int64(-1), Value::Null]).unwrap(), Value::Null);
 * ```
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompareSource {
    pub op: ComparisonOp,
    pub collation: CompareCollation,
}

/**
 * The collations a comparison compares strings under: `whole` for every string it
 * reaches, except that element `i` of two compared tuples uses `elements[i]`
 * when `elements` is set. Native strings compare by bytes in both forms; locale
 * ordering produces binary sort keys before comparison.
 *
 * A [`Collation`] converts into the uniform `CompareCollation` of itself.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{ArgType, Collation, CompareCollation, ComparisonOp, CompareSource, DataType, Value};
 *
 * let pair = DataType::from_name("Tuple(String, String)").unwrap();
 * let collation = CompareCollation::elements([Collation::Binary, Collation::Binary]);
 * let eq = CompareSource::dispatch(ComparisonOp::Equals, collation, ArgType::column(&pair), ArgType::column(&pair)).unwrap();
 * let row = |a: &str, b: &str| Value::Tuple([Value::string(a), Value::string(b)].into());
 * assert_eq!(eq.apply(&[row("foo", "bar"), row("foo", "bar")]).unwrap(), Value::UInt64(1));
 * assert_eq!(eq.apply(&[row("foo", "bar"), row("FOO", "bar")]).unwrap(), Value::UInt64(0));
 * ```
 */
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CompareCollation {
    /** The collation of every string outside the elements `elements` names. */
    pub whole: Collation,
    /** The collation of each element of two compared tuples, in element order. */
    pub elements: Option<Arc<[Collation]>>,
}

impl CompareCollation {
    /**
     * The collations of two tuples compared element `i` under `collations[i]`; the
     * uniform collation when every element has the same one.
     */
    pub fn elements(collations: impl IntoIterator<Item = Collation>) -> CompareCollation {
        let collations: Arc<[Collation]> = collations.into_iter().collect();
        match collations.first() {
            Some(&first) if collations.iter().any(|&c| c != first) => CompareCollation {
                whole: Collation::Binary,
                elements: Some(collations),
            },
            first => CompareCollation::from(first.copied().unwrap_or_default()),
        }
    }

    /** The collation element `i` of two compared tuples compares under. */
    fn element(&self, i: usize) -> Collation {
        self.elements
            .as_ref()
            .and_then(|e| e.get(i).copied())
            .unwrap_or(self.whole)
    }
}

impl From<Collation> for CompareCollation {
    fn from(whole: Collation) -> CompareCollation {
        CompareCollation {
            whole,
            elements: None,
        }
    }
}

impl CompareSource {
    /**
     * `op(left, right)` under `collation`, planned with the comparisons' function
     * defaults: a `Dynamic` argument gives `Nullable(UInt8)`.
     *
     * # Errors
     *
     * The errors of [`comparison_result_type`](crate::comparison_result_type) for the
     * types; `NO_COMMON_TYPE` for two types that compare only through a common type
     * they do not have (a `String` column with a number column, an `IPv4` with a
     * `DateTime`); `ILLEGAL_TYPE_OF_ARGUMENT` for a `Decimal`, `DateTime64`, or `Time64`
     * with a type that is no number; `CANNOT_CONVERT_TYPE` when the common type is
     * not reachable by a conversion (an `IPv4` with an `Int64`).
     */
    pub fn dispatch(
        op: ComparisonOp,
        collation: impl Into<CompareCollation>,
        left: ArgType<'_>,
        right: ArgType<'_>,
    ) -> Result<Dispatch<CompareSource>> {
        let defaults = FunctionDefaults::fixed(DataType::UInt8);
        let source = CompareSource {
            op,
            collation: collation.into(),
        };
        Dispatch::new(source, op.function_name(), defaults, &[left, right])
    }
}

impl KernelSource for CompareSource {
    type Kernel = CompareKernel;

    fn build(&self, args: &[DataType]) -> Result<(CompareKernel, DataType)> {
        CompareKernel::with_collation(self.op, &self.collation, &args[0], &args[1])
    }
}

impl Dispatch<CompareSource> {
    /**
     * The comparison of `args`, a value of each planned argument type: `UInt64(1)` for
     * true, `UInt64(0)` for false, or NULL.
     *
     * # Errors
     *
     * The comparison's errors, listed in the module documentation.
     */
    pub fn apply(&self, args: &[Value; 2]) -> Result<Value> {
        self.eval(args, |k, v| k.apply(&v[0], &v[1]))
    }
}

/**
 * A comparison over two plain types: the computation every row of a call runs. See the
 * module documentation for how each pair of types compares.
 */
#[derive(Debug)]
pub struct CompareKernel {
    op: ComparisonOp,
    imp: Imp,
}

#[derive(Debug)]
enum Imp {
    /** Two numbers by their exact values. */
    Numbers,
    /** Two strings by their bytes; `padded` reads the shorter as padded with zero bytes. */
    Bytes {
        padded: bool,
        collation: Collation,
    },
    /** Unscaled decimals and integers in one width. */
    Decimal(DecimalCompare),
    /** Values of `ty` in its order. */
    Ordered {
        ty: DataType,
        collation: Collation,
    },
    /** The operands converted (`None` when one already is), then compared by `then`. */
    Converted {
        left: Option<Caster>,
        right: Option<Caster>,
        then: Box<Imp>,
    },
    Tuple(TupleCompare),
    /** Two arrays with no common type, element by element. */
    Arrays(Box<ArrayCompare>),
    /** A NULL whatever the values: two tuples with an element of `Nothing`. */
    Null,
}

impl CompareKernel {
    /**
     * The kernel of `op` under `collation` over the plain types `left` and `right`, and
     * the type of its result: `UInt8`, or `Nullable(UInt8)` for two tuples whose element
     * comparison can be NULL.
     *
     * # Errors
     *
     * See [`CompareSource::dispatch`].
     */
    pub fn new(
        op: ComparisonOp,
        collation: Collation,
        left: &DataType,
        right: &DataType,
    ) -> Result<(CompareKernel, DataType)> {
        CompareKernel::with_collation(op, &CompareCollation::from(collation), left, right)
    }

    /**
     * [`CompareKernel::new`] under a [`CompareCollation`], which may give each element of
     * two tuples its own collation.
     *
     * # Errors
     *
     * See [`CompareSource::dispatch`].
     */
    pub fn with_collation(
        op: ComparisonOp,
        collation: &CompareCollation,
        left: &DataType,
        right: &DataType,
    ) -> Result<(CompareKernel, DataType)> {
        let result = comparison(op, left, right)?;
        let imp = plan(op, collation, left, right, &result)?;
        Ok((CompareKernel { op, imp }, result))
    }

    /**
     * `op(a, b)` over a value of each operand type.
     *
     * # Errors
     *
     * `DECIMAL_OVERFLOW` for a decimal that does not fit the comparison's width, and the
     * errors of a conversion to the common type (see [`Caster::cast`]).
     */
    #[inline]
    pub fn apply(&self, a: &Value, b: &Value) -> Result<Value> {
        Ok(match run(self.op, &self.imp, a, b)? {
            Some(t) => Value::UInt64(u64::from(t)),
            None => Value::Null,
        })
    }
}

/** The truth of `op` over `a` and `b` by `imp`, `None` for NULL. */
#[inline]
fn run(op: ComparisonOp, imp: &Imp, a: &Value, b: &Value) -> Result<Option<bool>> {
    Ok(Some(match imp {
        Imp::Numbers => holds(op, compare_numbers(a, b)),
        Imp::Bytes { padded, collation } => {
            let (x, y) = (
                a.as_bytes().unwrap_or_default(),
                b.as_bytes().unwrap_or_default(),
            );
            holds(op, Some(compare_strings(x, y, *padded, *collation)))
        }
        Imp::Decimal(d) => holds(op, Some(d.compare(a, b)?)),
        Imp::Ordered { ty, collation } => holds(
            op,
            Some(compare_values(ty, a, b, NullOrder::Greatest, *collation)),
        ),
        Imp::Converted { left, right, then } => {
            let x = match left {
                Some(c) => c.cast(a.clone())?,
                None => a.clone(),
            };
            let y = match right {
                Some(c) => c.cast(b.clone())?,
                None => b.clone(),
            };
            return run(op, then, &x, &y);
        }
        Imp::Tuple(t) => return t.compare(a, b),
        Imp::Arrays(arrays) => arrays.compare(op, a, b)?,
        Imp::Null => return Ok(None),
    }))
}

/** True when `order`, the order of the left operand to the right one, satisfies `op`; `None` is unordered (NaN). */
#[inline]
fn holds(op: ComparisonOp, order: Option<Ordering>) -> bool {
    match op {
        ComparisonOp::Equals => order == Some(Ordering::Equal),
        ComparisonOp::NotEquals => order != Some(Ordering::Equal),
        ComparisonOp::Less => order == Some(Ordering::Less),
        ComparisonOp::Greater => order == Some(Ordering::Greater),
        ComparisonOp::LessOrEquals => matches!(order, Some(Ordering::Less | Ordering::Equal)),
        ComparisonOp::GreaterOrEquals => matches!(order, Some(Ordering::Greater | Ordering::Equal)),
    }
}

/** The path the engine's `executeImpl` takes for `left` and `right`, as a kernel. */
fn plan(
    op: ComparisonOp,
    collations: &CompareCollation,
    left: &DataType,
    right: &DataType,
    result: &DataType,
) -> Result<Imp> {
    let collation = collations.whole;
    let different_times =
        matches!((time_family(left), time_family(right)), (Some(a), Some(b)) if a != b);
    let intervals_of_two_kinds =
        matches!((left, right), (DataType::Interval(a), DataType::Interval(b)) if a != b);
    if is_number_column(left)
        && is_number_column(right)
        && !different_times
        && !intervals_of_two_kinds
    {
        return Ok(Imp::Numbers);
    }
    if let (DataType::Tuple(x), DataType::Tuple(y)) = (left, right) {
        return TupleCompare::plan(op, collations, x, y, result);
    }
    if left.is_string_or_fixed_string() && right.is_string_or_fixed_string() {
        let padded =
            matches!(left, DataType::FixedString(_)) || matches!(right, DataType::FixedString(_));
        return Ok(Imp::Bytes { padded, collation });
    }
    let fixed16 = |t: &DataType| *t == DataType::FixedString(16);
    let is_ip = |t: &DataType| matches!(t, DataType::IPv4 | DataType::IPv6);
    if (*left == DataType::IPv6 && fixed16(right))
        || (*right == DataType::IPv6 && fixed16(left))
        || (is_ip(left) && is_ip(right))
    {
        // The side that is not an `IPv6` converts to the other side's type.
        let ty = if *left == DataType::IPv6 || *right == DataType::IPv6 {
            DataType::IPv6
        } else {
            DataType::IPv4
        };
        let cast_left = if *left == DataType::IPv6 {
            None
        } else {
            caster(left, right)?
        };
        let cast_right = if *right == DataType::IPv6 {
            None
        } else {
            caster(right, left)?
        };
        return Ok(converted(
            cast_left,
            cast_right,
            Imp::Ordered { ty, collation },
        ));
    }
    if is_decimal_column(left) || is_decimal_column(right) {
        if different_times {
            return through_supertype(op, collations, left, right, result);
        }
        let comparable = |t: &DataType| is_decimal_column(t) || comparable_to_decimal(t);
        if !comparable(left) || !comparable(right) {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                format!(
                    "No operation {} between {left} and {right}",
                    op.function_name()
                ),
            ));
        }
        // A decimal with a float compares as `Float64` on both sides.
        if FloatTy::of(left).is_some() || FloatTy::of(right).is_some() {
            let cast_left = caster(left, &DataType::Float64)?;
            let cast_right = caster(right, &DataType::Float64)?;
            return Ok(converted(cast_left, cast_right, Imp::Numbers));
        }
        return Ok(Imp::Decimal(DecimalCompare::new(left, right)));
    }
    if different_times {
        return through_supertype(op, collations, left, right, result);
    }
    if left == right {
        return Ok(Imp::Ordered {
            ty: left.clone(),
            collation,
        });
    }
    if let (DataType::Array(x), DataType::Array(y)) = (left, right) {
        let pair = [left.clone(), right.clone()];
        if least_supertype(&pair, SupertypeMode::Strict).is_err() {
            return Ok(Imp::Arrays(Box::new(ArrayCompare::new(
                op, collation, x, y,
            )?)));
        }
    }
    let common = least_supertype(&[left.clone(), right.clone()], SupertypeMode::Strict)?;
    Ok(converted(
        caster(left, &common)?,
        caster(right, &common)?,
        Imp::Ordered {
            ty: common,
            collation,
        },
    ))
}

/** Both operands converted to their least supertype, then compared by that type's own path. */
fn through_supertype(
    op: ComparisonOp,
    collations: &CompareCollation,
    left: &DataType,
    right: &DataType,
    result: &DataType,
) -> Result<Imp> {
    let common = least_supertype(&[left.clone(), right.clone()], SupertypeMode::Strict)?;
    let then = plan(op, collations, &common, &common, result)?;
    Ok(converted(
        caster(left, &common)?,
        caster(right, &common)?,
        then,
    ))
}

/** The conversion from `from` to `to` by `CAST`, `None` when the types are the same. */
fn caster(from: &DataType, to: &DataType) -> Result<Option<Caster>> {
    if from == to {
        return Ok(None);
    }
    Caster::new(from, to, CastMode::Cast).map(Some)
}

fn converted(left: Option<Caster>, right: Option<Caster>, then: Imp) -> Imp {
    if left.is_none() && right.is_none() {
        return then;
    }
    Imp::Converted {
        left,
        right,
        then: Box::new(then),
    }
}

/**
 * True for the types the engine keeps in a column of plain numbers: the integers, the
 * floats, `Bool`, `Enum`, `Date`, `Date32`, `DateTime`, `Time`, and the intervals.
 */
fn is_number_column(t: &DataType) -> bool {
    matches!(Num::of(t), Some(Num::Int(_) | Num::Float(_)))
}

/** True for the types the engine keeps as decimals: `Decimal`, `DateTime64`, and `Time64`. */
fn is_decimal_column(t: &DataType) -> bool {
    matches!(Num::of(t), Some(Num::Decimal(_)))
}

/** True for the numbers a decimal compares with: the integers, `Bool`, and the floats. */
fn comparable_to_decimal(t: &DataType) -> bool {
    IntTy::of(t).is_some() || FloatTy::of(t).is_some() || *t == DataType::Bool
}

/** The date or time family of `t`, which two types must share to compare without a conversion. */
fn time_family(t: &DataType) -> Option<u8> {
    Some(match t {
        DataType::Date => 0,
        DataType::Date32 => 1,
        DataType::DateTime(_) => 2,
        DataType::DateTime64(..) => 3,
        DataType::Time => 4,
        DataType::Time64(_) => 5,
        _ => return None,
    })
}

/**
 * The order of two numbers by their exact values, `None` when either is NaN. The
 * variant of a value tells how to read it: an integer of any width, or a float.
 */
#[inline]
fn compare_numbers(a: &Value, b: &Value) -> Option<Ordering> {
    match (a, b) {
        (Value::UInt64(x), Value::UInt64(y)) => Some(x.cmp(y)),
        (Value::Int64(x), Value::Int64(y)) => Some(x.cmp(y)),
        (Value::UInt64(x), Value::Int64(y)) => Some(if *y < 0 {
            Ordering::Greater
        } else {
            x.cmp(&(*y as u64))
        }),
        (Value::Int64(x), Value::UInt64(y)) => Some(if *x < 0 {
            Ordering::Less
        } else {
            (*x as u64).cmp(y)
        }),
        (Value::Float64(x), Value::Float64(y)) => x.partial_cmp(y),
        (Value::Float64(x), v) => compare_int_float(Int::of_value(v), *x).map(Ordering::reverse),
        (v, Value::Float64(y)) => compare_int_float(Int::of_value(v), *y),
        (x, y) => Some(compare_ints(Int::of_value(x), Int::of_value(y))),
    }
}

/** The order of two integers of any families. */
fn compare_ints(a: Int, b: Int) -> Ordering {
    match (a.is_negative(), b.is_negative()) {
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
        // Of one sign, the two's-complement bits order as the values do.
        _ => a.bits().cmp(&b.bits()),
    }
}

/** The order of the integer `i` to the float `f` by their exact values, `None` when `f` is NaN. */
fn compare_int_float(i: Int, f: f64) -> Option<Ordering> {
    // 2^256 and -2^255 bound every integer of every family (exact IEEE-754 powers of two).
    const ABOVE: f64 = f64::from_bits(0x4FF0_0000_0000_0000);
    const BELOW: f64 = f64::from_bits(0xCFE0_0000_0000_0000);
    if f.is_nan() {
        return None;
    }
    if f >= ABOVE {
        return Some(Ordering::Less);
    }
    if f < BELOW {
        return Some(Ordering::Greater);
    }
    // The whole part of a float in that range is an integer exactly; the fraction
    // decides a tie.
    let whole = f.trunc();
    Some(match compare_ints(i, Int::trunc_f64(whole)) {
        Ordering::Equal if f > whole => Ordering::Less,
        Ordering::Equal if f < whole => Ordering::Greater,
        order => order,
    })
}

/** The order of two strings: bytes and length, or, `padded`, as if the shorter ended in zero bytes. */
fn compare_strings(a: &[u8], b: &[u8], padded: bool, collation: Collation) -> Ordering {
    if collation != Collation::Binary {
        let trim = |s: &[u8]| -> usize {
            if padded {
                s.iter().rposition(|&c| c != 0).map_or(0, |i| i + 1)
            } else {
                s.len()
            }
        };
        return compare_bytes(&a[..trim(a)], &b[..trim(b)], collation);
    }
    if !padded {
        return a.cmp(b);
    }
    let n = a.len().min(b.len());
    match a[..n].cmp(&b[..n]) {
        Ordering::Equal => {
            let (rest, longer) = if a.len() > b.len() {
                (&a[n..], Ordering::Greater)
            } else {
                (&b[n..], Ordering::Less)
            };
            if rest.iter().all(|&c| c == 0) {
                Ordering::Equal
            } else {
                longer
            }
        }
        order => order,
    }
}

/**
 * A decimal compared with a decimal or an integer:
 * both are read as integers of `width` (the left operand's native width, unless the
 * right one is a decimal of a wider one), and the operand of the smaller scale is
 * multiplied up to the other's.
 */
#[derive(Debug)]
struct DecimalCompare {
    width: IntTy,
    /** The factor of the left operand, or of the right; at most one is set. */
    left: Option<I256>,
    right: Option<I256>,
}

impl DecimalCompare {
    fn new(left: &DataType, right: &DataType) -> DecimalCompare {
        let (a, b) = (native_bytes(left), native_bytes(right));
        let bytes = if !is_decimal_column(right) || a > b {
            a
        } else {
            b
        };
        let bits = match bytes {
            1 | 2 | 4 => 32,
            8 => 64,
            16 => 128,
            _ => 256,
        };
        let scale = |t: &DataType| match Num::of(t) {
            Some(Num::Decimal(s)) => Some(s),
            _ => None,
        };
        let factor = |from: u8, to: u8| (to > from).then(|| pow10(u32::from(to - from)));
        let (left_factor, right_factor) = match (scale(left), scale(right)) {
            (Some(x), Some(y)) => (factor(x, x.max(y)), factor(y, x.max(y))),
            (Some(x), None) => (None, factor(0, x)),
            (None, Some(y)) => (factor(0, y), None),
            (None, None) => (None, None),
        };
        // The engine scales the left operand when it has a factor, else the right one.
        let right_factor = if left_factor.is_some() {
            None
        } else {
            right_factor
        };
        DecimalCompare {
            width: IntTy { bits, signed: true },
            left: left_factor,
            right: right_factor,
        }
    }

    fn compare(&self, a: &Value, b: &Value) -> Result<Ordering> {
        Ok(self.read(a, self.left)?.cmp(&self.read(b, self.right)?))
    }

    /**
     * An operand as an integer of the width, multiplied by `factor`: a value that does not
     * fit fails, as does a 32- or 64-bit product that overflows; a 128- or 256-bit
     * product wraps, because the engine's `mulOverflow` does not check the wide integers.
     */
    fn read(&self, v: &Value, factor: Option<I256>) -> Result<I256> {
        let overflow = || {
            Error::new(
                ErrorCode::DecimalOverflow,
                "Can't compare decimal number due to overflow",
            )
        };
        let x = Int::of_value(v);
        if !x.fits(self.width) {
            return Err(overflow());
        }
        let x = x.as_i256();
        let Some(m) = factor else { return Ok(x) };
        match self.width.bits {
            32 | 64 => x
                .checked_mul(m)
                .filter(|p| Int::from_i256(*p).fits(self.width))
                .ok_or_else(overflow),
            128 => Ok(I256::from_i128(x.wrapping_mul(m).low_i128())),
            _ => Ok(x.wrapping_mul(m)),
        }
    }
}

/** The bytes of the integer a value of `t` is kept as, for the width of a decimal comparison. */
fn native_bytes(t: &DataType) -> u32 {
    match t {
        DataType::Decimal { .. } => match t.decimal_width() {
            Some(w) => match w {
                crate::DecimalWidth::W32 => 4,
                crate::DecimalWidth::W64 => 8,
                crate::DecimalWidth::W128 => 16,
                crate::DecimalWidth::W256 => 32,
            },
            None => 32,
        },
        DataType::DateTime64(..) | DataType::Time64(_) => 8,
        DataType::Bool => 1,
        t => IntTy::of(t).map_or(8, |i| i.bits / 8),
    }
}

/**
 * Two tuples element by element: `=` is the `and` of the
 * elements' `=`, `!=` the `or` of their `!=`, and `<` is `x1 < y1 or (x1 = y1 and
 * (x2 < y2 or ...))`, the last pair compared by the operator itself. Every element pair
 * is compared, under the element's collation, and the results combine by three-valued
 * logic.
 */
#[derive(Debug)]
enum TupleCompare {
    /** `=` (`all`) or `!=`: the elements' comparisons by the same operator. */
    Equality {
        calls: Box<[Dispatch<CompareSource>]>,
        all: bool,
    },
    /** `<`, `>`, `<=`, `>=`: the strict comparison and `=` of each pair but the last, and the operator over the last. */
    Order {
        heads: Box<[Dispatch<CompareSource>]>,
        equals: Box<[Dispatch<CompareSource>]>,
        tail: Box<Dispatch<CompareSource>>,
    },
}

impl TupleCompare {
    /** The kernel comparing two tuples of `x` and `y` by `op` into `result`, element `i` under `collations.element(i)`. */
    fn plan(
        op: ComparisonOp,
        collations: &CompareCollation,
        x: &TupleDef,
        y: &TupleDef,
        result: &DataType,
    ) -> Result<Imp> {
        if x.elements.is_empty() {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "Comparison of zero-sized tuples is not implemented",
            ));
        }
        if result.is_only_null()
            || x.elements
                .iter()
                .chain(y.elements.iter())
                .any(|t| matches!(t, DataType::Nothing) || t.is_only_null())
        {
            return Ok(Imp::Null);
        }
        let call = |op: ComparisonOp, i: usize| {
            let collation = collations.element(i);
            CompareSource::dispatch(
                op,
                collation,
                ArgType::column(&x.elements[i]),
                ArgType::column(&y.elements[i]),
            )
        };
        let n = x.elements.len();
        Ok(Imp::Tuple(match op {
            ComparisonOp::Equals | ComparisonOp::NotEquals => TupleCompare::Equality {
                calls: (0..n).map(|i| call(op, i)).collect::<Result<_>>()?,
                all: op == ComparisonOp::Equals,
            },
            _ => {
                let head = match op {
                    ComparisonOp::Less | ComparisonOp::LessOrEquals => ComparisonOp::Less,
                    _ => ComparisonOp::Greater,
                };
                TupleCompare::Order {
                    heads: (0..n - 1).map(|i| call(head, i)).collect::<Result<_>>()?,
                    equals: (0..n - 1)
                        .map(|i| call(ComparisonOp::Equals, i))
                        .collect::<Result<_>>()?,
                    tail: Box::new(call(op, n - 1)?),
                }
            }
        }))
    }

    fn compare(&self, a: &Value, b: &Value) -> Result<Option<bool>> {
        let (Value::Tuple(x), Value::Tuple(y)) = (a, b) else {
            return Ok(None);
        };
        let element = |call: &Dispatch<CompareSource>, i: usize| -> Result<Option<bool>> {
            Ok(truth(&call.apply(&[x[i].clone(), y[i].clone()])?))
        };
        match self {
            TupleCompare::Equality { calls, all } => {
                let mut acc = Some(*all);
                for (i, call) in calls.iter().enumerate() {
                    let t = element(call, i)?;
                    acc = if *all { and3(acc, t) } else { or3(acc, t) };
                }
                Ok(acc)
            }
            TupleCompare::Order {
                heads,
                equals,
                tail,
            } => {
                let n = heads.len();
                let mut acc = element(tail, n)?;
                for i in (0..n).rev() {
                    acc = or3(and3(acc, element(&equals[i], i)?), element(&heads[i], i)?);
                }
                Ok(acc)
            }
        }
    }
}

/**
 * Two arrays of element types without a common type (`Array(Int64)` with
 * `Array(UInt64)`): the first element pair
 * that differs decides by the operator over the elements, a NULL element equal only to
 * another NULL and beyond every other value; with no difference, the shorter array is
 * less. Elements are equal NULL-safe at every depth of their tuples, as by
 * The engine's `isNotDistinctFrom`: `[(1, NULL)] = [(1, NULL)]` is true.
 */
#[derive(Debug)]
struct ArrayCompare {
    /** Whether two elements are the same value. */
    same: SameValue,
    /** The operator over the elements without `LowCardinality` and `Nullable`, for `<`, `>`, `<=`, and `>=`. */
    order: Option<Dispatch<CompareSource>>,
}

impl ArrayCompare {
    fn new(
        op: ComparisonOp,
        collation: Collation,
        x: &DataType,
        y: &DataType,
    ) -> Result<ArrayCompare> {
        let order = match op {
            ComparisonOp::Equals | ComparisonOp::NotEquals => None,
            op => Some(CompareSource::dispatch(
                op,
                collation,
                ArgType::column(x.base()),
                ArgType::column(y.base()),
            )?),
        };
        Ok(ArrayCompare {
            same: SameValue::new(collation, x, y)?,
            order,
        })
    }

    fn compare(&self, op: ComparisonOp, a: &Value, b: &Value) -> Result<bool> {
        let (Value::Array(x), Value::Array(y)) = (a, b) else {
            return Ok(false);
        };
        let Some(order) = &self.order else {
            let mut same = x.len() == y.len();
            for (p, q) in x.iter().zip(y.iter()) {
                if !same {
                    break;
                }
                same = self.same.holds(p, q)?;
            }
            return Ok(same == (op == ComparisonOp::Equals));
        };
        let less = matches!(op, ComparisonOp::Less | ComparisonOp::LessOrEquals);
        for (p, q) in x.iter().zip(y.iter()) {
            if self.same.holds(p, q)? {
                continue;
            }
            // Exactly one of them can be NULL here, and it is beyond the other.
            if p.is_null() || q.is_null() {
                return Ok(if less { q.is_null() } else { p.is_null() });
            }
            return Ok(truth(&order.apply(&[p.clone(), q.clone()])?) == Some(true));
        }
        Ok(holds(op, Some(x.len().cmp(&y.len()))))
    }
}

/**
 * Whether two values are the same, NULL-safe at every depth of their tuples: a NULL is the same only as a NULL, two tuples
 * when each element pair is, and two other values when they are equal.
 */
#[derive(Debug)]
enum SameValue {
    Tuple(Box<[SameValue]>),
    /** `=` over the values without `LowCardinality` and `Nullable`. */
    Equals(Box<Dispatch<CompareSource>>),
}

impl SameValue {
    fn new(collation: Collation, x: &DataType, y: &DataType) -> Result<SameValue> {
        Ok(match (x.base(), y.base()) {
            (DataType::Tuple(a), DataType::Tuple(b)) if a.elements.len() == b.elements.len() => {
                SameValue::Tuple(
                    a.elements
                        .iter()
                        .zip(b.elements.iter())
                        .map(|(e, f)| SameValue::new(collation, e, f))
                        .collect::<Result<_>>()?,
                )
            }
            (a, b) => SameValue::Equals(Box::new(CompareSource::dispatch(
                ComparisonOp::Equals,
                collation,
                ArgType::column(a),
                ArgType::column(b),
            )?)),
        })
    }

    fn holds(&self, p: &Value, q: &Value) -> Result<bool> {
        if p.is_null() || q.is_null() {
            return Ok(p.is_null() && q.is_null());
        }
        match self {
            SameValue::Tuple(elements) => {
                let (Value::Tuple(x), Value::Tuple(y)) = (p, q) else {
                    return Ok(false);
                };
                for (i, element) in elements.iter().enumerate() {
                    if !element.holds(&x[i], &y[i])? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            SameValue::Equals(call) => {
                Ok(truth(&call.apply(&[p.clone(), q.clone()])?) == Some(true))
            }
        }
    }
}

#[cfg(test)]
mod tests;
