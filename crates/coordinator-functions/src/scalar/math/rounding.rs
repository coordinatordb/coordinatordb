/*!
 * `round`, `round_even`, `ceil`, `floor`, and `trunc` of a number to `N` decimal places
 * (`N` = 0 by default; negative `N` rounds to tens, hundreds, ...). The result has the
 * number's type.
 *
 * - A float is scaled by 10^N, rounded to an integer, and scaled back, in its own type:
 *   `round` breaks ties away from zero (`round(2.5)` is 3, `round(-2.5)` is -3);
 *   `round_even` breaks ties to the nearest even digit (`round_even(2.5)` is 2).
 * - An integer is unchanged for `N >= 0`; for `N < 0` it is rounded to a multiple of
 *   10^-N in its own type, `round` breaking ties away from zero and `round_even`
 *   breaking ties to even. The arithmetic wraps: a 32-bit or wider integer at every step,
 *   a narrower one only when the result is stored back (`round(to_uint8(255), -1)` is 4,
 *   `ceil(to_uint16(65535), -1)` is 0), and a multiple larger than the type holds gives 0.
 * - A `Decimal` is rounded on its unscaled integer to a multiple of 10^(S - N), in the
 *   integer of its width, `round` breaking ties away from zero and `round_even` breaking
 *   ties to even.
 *
 * `N` is any native integer, constant or not; a NULL `N` gives NULL.
 */

use coordinator_types::{
    ArgType, DataType, DecimalWidth, Error, ErrorCode, FunctionDefaults, I256, Result, U256, Value,
    u128_from_limbs, u128_to_limbs,
};

use crate::builtin::{Body, Call, body};
use crate::signature::{check_args, is_native_integer, is_numeric};

/** The direction a rounding function rounds in. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /** `round`: to the nearest, breaking ties away from zero. */
    Round,
    /** `round_even`: to the nearest, breaking ties to even (banker's rounding). */
    RoundEven,
    /** `floor`: toward negative infinity. */
    Floor,
    /** `ceil`: toward positive infinity. */
    Ceil,
    /** `trunc`: toward zero. */
    Trunc,
}

/** The defaults of the rounding functions: the standard ones. */
pub(crate) fn defaults(_: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
    FunctionDefaults::standard()
}

/**
 * The body of `mode(x[, N])` over the plain types `args`, and its result type, the type
 * of `x`.
 *
 * # Errors
 *
 * * `ILLEGAL_TYPE_OF_ARGUMENT` - `x` is not a number (an integer, a float, a `Decimal`,
 *   or `Bool`), or `N` is not a native integer.
 * * When the body runs: `INVALID_ARGUMENT` for an `N` outside the 16-bit range.
 */
pub(crate) fn build(mode: Mode, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |i, t| {
        if i == 0 {
            is_numeric(t)
        } else {
            is_native_integer(t)
        }
    })?;
    let ty = args[0].clone();
    let round = rounder(mode, &ty);
    let body = body(move |values| {
        let n = match values.get(1) {
            None => 0,
            Some(v) => scale_argument(v)?,
        };
        Ok(round(&values[0], n))
    });
    Ok((body, ty))
}

/** The rounding of a value to `N` places, for one number type. */
type Rounder = Box<dyn Fn(&Value, i16) -> Value + Send + Sync>;

/**
 * The rounding of a value of the number type `ty` to `N` places, chosen once for the
 * type.
 */
fn rounder(mode: Mode, ty: &DataType) -> Rounder {
    match ty {
        DataType::Float64 => Box::new(move |v, n| Value::Float64(round_f64(mode, as_f64(v), n))),
        DataType::Float32 => {
            Box::new(move |v, n| Value::Float64(round_f32(mode, as_f64(v) as f32, n) as f64))
        }
        DataType::Float16 => Box::new(move |v, n| {
            Value::Float64(coordinator_types::round_to_f16(
                round_f32(mode, as_f64(v) as f32, n) as f64,
            ))
        }),
        DataType::BFloat16 => Box::new(move |v, n| Value::Float64(round_bf16(mode, as_f64(v), n))),
        DataType::Decimal { precision, scale } => {
            let scale = *scale;
            match DecimalWidth::of_precision(*precision) {
                DecimalWidth::W32 => decimal::<i32>(mode, scale),
                DecimalWidth::W64 => decimal::<i64>(mode, scale),
                DecimalWidth::W128 => decimal::<i128>(mode, scale),
                DecimalWidth::W256 => decimal::<I256>(mode, scale),
            }
        }
        DataType::Int8 => integer::<i8>(mode),
        DataType::Int16 => integer::<i16>(mode),
        DataType::Int32 => integer::<i32>(mode),
        DataType::Int64 => integer::<i64>(mode),
        DataType::Int128 => integer::<i128>(mode),
        DataType::Int256 => integer::<I256>(mode),
        DataType::UInt8 => integer::<u8>(mode),
        // Preserve the `Bool` representation invariant (`0` or `1`) so `ceil(true, -1)`
        // never emits a non-boolean payload (`10` / `100`) that breaks equality, grouping,
        // or binary value codecs.
        DataType::Bool => {
            let inner = integer::<u8>(mode);
            Box::new(move |v, n| match inner(v, n) {
                Value::UInt64(0) => Value::UInt64(0),
                Value::UInt64(_) => Value::UInt64(1),
                other => other,
            })
        }
        DataType::UInt16 => integer::<u16>(mode),
        DataType::UInt32 => integer::<u32>(mode),
        DataType::UInt64 => integer::<u64>(mode),
        DataType::UInt128 => integer::<u128>(mode),
        _ => integer::<U256>(mode),
    }
}

/**
 * `N` from a value of a native integer type.
 *
 * # Errors
 *
 * `INVALID_ARGUMENT` when `N` is outside the 16-bit range.
 */
fn scale_argument(v: &Value) -> Result<i16> {
    let n = match v {
        Value::Int64(n) => *n,
        // A `UInt64` above the `Int64` range reads as the `Int64` of its bits, as the engine casts it.
        Value::UInt64(n) => *n as i64,
        _ => 0,
    };
    i16::try_from(n).map_err(|_| {
        Error::new(
            ErrorCode::InvalidArgument,
            "Scale argument for rounding function is too large",
        )
    })
}

fn as_f64(v: &Value) -> f64 {
    match v {
        Value::Float64(x) => *x,
        _ => 0.0,
    }
}

/** 10^x as a 64-bit unsigned integer: 0 for a negative `x`, `u64::MAX` past 10^19. */
fn int_exp10(x: i32) -> u64 {
    match x {
        x if x < 0 => 0,
        x if x > 19 => u64::MAX,
        x => 10u64.pow(x as u32),
    }
}

/** A float rounded to an integer in `mode`. */
fn round_with_mode(mode: Mode, x: f64) -> f64 {
    match mode {
        Mode::Round => x.round(),
        Mode::RoundEven => x.round_ties_even(),
        Mode::Floor => x.floor(),
        Mode::Ceil => x.ceil(),
        Mode::Trunc => x.trunc(),
    }
}

fn round_with_mode_f32(mode: Mode, x: f32) -> f32 {
    match mode {
        Mode::Round => x.round(),
        Mode::RoundEven => x.round_ties_even(),
        Mode::Floor => x.floor(),
        Mode::Ceil => x.ceil(),
        Mode::Trunc => x.trunc(),
    }
}

fn round_f64(mode: Mode, x: f64, n: i16) -> f64 {
    match n {
        0 => round_with_mode(mode, x),
        n if n > 0 => {
            let s = int_exp10(n.into()) as f64;
            round_with_mode(mode, x * s) / s
        }
        n => {
            let s = int_exp10(-i32::from(n)) as f64;
            round_with_mode(mode, x / s) * s
        }
    }
}

fn round_f32(mode: Mode, x: f32, n: i16) -> f32 {
    match n {
        0 => round_with_mode_f32(mode, x),
        n if n > 0 => {
            let s = int_exp10(n.into()) as f32;
            round_with_mode_f32(mode, x * s) / s
        }
        n => {
            let s = int_exp10(-i32::from(n)) as f32;
            round_with_mode_f32(mode, x / s) * s
        }
    }
}

/**
 * A `BFloat16` rounded as the engine's `BFloat16` arithmetic does it: every product,
 * quotient, and rounded value is computed as a `Float32` and cut back to `BFloat16`.
 */
fn round_bf16(mode: Mode, x: f64, n: i16) -> f64 {
    let bf = |x: f32| coordinator_types::round_to_bf16(f64::from(x)) as f32;
    let x = x as f32;
    let out = match n {
        0 => bf(round_with_mode_f32(mode, x)),
        n if n > 0 => {
            let s = bf(int_exp10(n.into()) as f32);
            bf(bf(round_with_mode_f32(mode, bf(x * s))) / s)
        }
        n => {
            let s = bf(int_exp10(-i32::from(n)) as f32);
            bf(bf(round_with_mode_f32(mode, bf(x / s))) * s)
        }
    };
    f64::from(out)
}

/**
 * The native integer a rounding computes in: the engine's `IntegerRoundingComputation`
 * over one integer type, with C++'s arithmetic on it.
 */
trait Native: Copy + Send + Sync + 'static {
    /** The value of a `Value` of this integer's type. */
    fn read(v: &Value) -> Self;
    /** The value as a `Value` of this integer's type. */
    fn write(self) -> Value;
    /** `s` as this integer, `None` when it is larger than the integer's maximum. */
    fn from_u64(s: u64) -> Option<Self>;
    /** `x` rounded to a multiple of `scale` (which is at least 1) in `mode`. */
    fn round(self, mode: Mode, scale: Self) -> Self;
}

/**
 * [`Native`] for a primitive integer `$t` whose C++ arithmetic happens in `$p`: `i32`
 * for the integers narrower than 32 bits (C++'s integer promotion), `$t` itself for the
 * others. A compound assignment (`x -= s`) stores into `$t`, wrapping; the expression
 * `(x + s / 2) / s * s` wraps only in `$p`.
 */
macro_rules! native {
    ($t:ty, $p:ty, $read:expr, $write:expr, $negative:expr) => {
        impl Native for $t {
            fn read(v: &Value) -> $t {
                $read(v)
            }

            fn write(self) -> Value {
                $write(self)
            }

            fn from_u64(s: u64) -> Option<$t> {
                <$t>::try_from(s).ok()
            }

            fn round(self, mode: Mode, scale: $t) -> $t {
                let s = scale as $p;
                let store = |p: $p| p as $t as $p;
                let negative: fn($p) -> bool = $negative;
                let mut x = self as $p;
                match mode {
                    Mode::Trunc => x.wrapping_sub(x % s) as $t,
                    Mode::Floor => {
                        if negative(x) {
                            x = store(x.wrapping_sub(s - 1));
                        }
                        (x / s).wrapping_mul(s) as $t
                    }
                    Mode::Ceil => {
                        if !negative(x) {
                            x = store(x.wrapping_add(s - 1));
                        }
                        (x / s).wrapping_mul(s) as $t
                    }
                    Mode::Round => {
                        if negative(x) {
                            x = store(x.wrapping_sub(s));
                        }
                        (x.wrapping_add(s / 2) / s).wrapping_mul(s) as $t
                    }
                    Mode::RoundEven => {
                        let q = x / s;
                        let r = x % s;
                        let half = s / 2;
                        let q = if negative(x) {
                            let abs_r = (0 as $p).wrapping_sub(r);
                            if abs_r > half || (abs_r == half && (q & 1) != 0) {
                                q.wrapping_sub(1)
                            } else {
                                q
                            }
                        } else if r > half || (r == half && (q & 1) != 0) {
                            q.wrapping_add(1)
                        } else {
                            q
                        };
                        q.wrapping_mul(s) as $t
                    }
                }
            }
        }
    };
}

fn read_i64(v: &Value) -> i64 {
    match v {
        Value::Int64(n) => *n,
        _ => 0,
    }
}

fn read_u64(v: &Value) -> u64 {
    match v {
        Value::UInt64(n) => *n,
        _ => 0,
    }
}

native!(
    i8,
    i32,
    |v| read_i64(v) as i8,
    |x: i8| Value::Int64(x.into()),
    |x| x < 0
);
native!(
    i16,
    i32,
    |v| read_i64(v) as i16,
    |x: i16| Value::Int64(x.into()),
    |x| x < 0
);
native!(
    i32,
    i32,
    |v| read_i64(v) as i32,
    |x: i32| Value::Int64(x.into()),
    |x| x < 0
);
native!(i64, i64, read_i64, Value::Int64, |x| x < 0);
native!(
    u8,
    i32,
    |v| read_u64(v) as u8,
    |x: u8| Value::UInt64(x.into()),
    |x| x < 0
);
native!(
    u16,
    i32,
    |v| read_u64(v) as u16,
    |x: u16| Value::UInt64(x.into()),
    |x| x < 0
);
native!(
    u32,
    u32,
    |v| read_u64(v) as u32,
    |x: u32| Value::UInt64(x.into()),
    |_| false
);
native!(u64, u64, read_u64, Value::UInt64, |_| false);
native!(
    i128,
    i128,
    |v: &Value| match v {
        Value::Int128(l) => u128_from_limbs(*l) as i128,
        _ => 0,
    },
    |x: i128| Value::Int128(u128_to_limbs(x as u128)),
    |x| x < 0
);
native!(
    u128,
    u128,
    |v: &Value| match v {
        Value::UInt128(l) => u128_from_limbs(*l),
        _ => 0,
    },
    |x: u128| Value::UInt128(u128_to_limbs(x)),
    |_| false
);

impl Native for I256 {
    fn read(v: &Value) -> I256 {
        match v {
            Value::Int256(x) => **x,
            _ => I256::ZERO,
        }
    }

    fn write(self) -> Value {
        Value::Int256(Box::new(self))
    }

    fn from_u64(s: u64) -> Option<I256> {
        Some(I256::from_u128(s.into()))
    }

    fn round(self, mode: Mode, s: I256) -> I256 {
        let one = I256::from_i64(1);
        let div = |a: I256| a.div_rem(s).map_or(I256::ZERO, |(q, _)| q);
        let mut x = self;
        match mode {
            Mode::Trunc => x.wrapping_sub(x.div_rem(s).map_or(I256::ZERO, |(_, r)| r)),
            Mode::Floor => {
                if x.is_negative() {
                    x = x.wrapping_sub(s.wrapping_sub(one));
                }
                div(x).wrapping_mul(s)
            }
            Mode::Ceil => {
                if !x.is_negative() {
                    x = x.wrapping_add(s.wrapping_sub(one));
                }
                div(x).wrapping_mul(s)
            }
            Mode::Round => {
                if x.is_negative() {
                    x = x.wrapping_sub(s);
                }
                let half = s.div_rem(I256::from_i64(2)).map_or(I256::ZERO, |(q, _)| q);
                div(x.wrapping_add(half)).wrapping_mul(s)
            }
            Mode::RoundEven => {
                let (q, r) = x.div_rem(s).unwrap_or((I256::ZERO, I256::ZERO));
                let half = s.div_rem(I256::from_i64(2)).map_or(I256::ZERO, |(q, _)| q);
                let q_is_odd = (q.0[0] & 1) != 0;
                let q = if x.is_negative() {
                    let abs_r = r.wrapping_neg();
                    if abs_r > half || (abs_r == half && q_is_odd) {
                        q.wrapping_sub(one)
                    } else {
                        q
                    }
                } else if r > half || (r == half && q_is_odd) {
                    q.wrapping_add(one)
                } else {
                    q
                };
                q.wrapping_mul(s)
            }
        }
    }
}

impl Native for U256 {
    fn read(v: &Value) -> U256 {
        match v {
            Value::UInt256(x) => **x,
            _ => U256::ZERO,
        }
    }

    fn write(self) -> Value {
        Value::UInt256(Box::new(self))
    }

    fn from_u64(s: u64) -> Option<U256> {
        Some(U256::from_u64(s))
    }

    fn round(self, mode: Mode, s: U256) -> U256 {
        let div = |a: U256| a.div_rem(s).map_or(U256::ZERO, |(q, _)| q);
        match mode {
            Mode::Trunc => self.wrapping_sub(self.div_rem(s).map_or(U256::ZERO, |(_, r)| r)),
            Mode::Floor => div(self).wrapping_mul(s),
            Mode::Ceil => div(self.wrapping_add(s.wrapping_sub(U256::ONE))).wrapping_mul(s),
            Mode::Round => {
                let half = s.div_rem(U256::from_u64(2)).map_or(U256::ZERO, |(q, _)| q);
                div(self.wrapping_add(half)).wrapping_mul(s)
            }
            Mode::RoundEven => {
                let (q, r) = self.div_rem(s).unwrap_or((U256::ZERO, U256::ZERO));
                let half = s.div_rem(U256::from_u64(2)).map_or(U256::ZERO, |(q, _)| q);
                let q_is_odd = (q.0[0] & 1) != 0;
                let q = if r > half || (r == half && q_is_odd) {
                    q.wrapping_add(U256::ONE)
                } else {
                    q
                };
                q.wrapping_mul(s)
            }
        }
    }
}

/**
 * The rounding of an integer type `T`: unchanged for `N >= 0`; for `N < 0` a multiple of
 * 10^-N, or 0 when that multiple is larger than `T` holds.
 */
fn integer<T: Native>(mode: Mode) -> Rounder {
    Box::new(move |v, n| {
        if n >= 0 {
            return v.clone();
        }
        match T::from_u64(int_exp10(-i32::from(n))) {
            Some(scale) => T::read(v).round(mode, scale).write(),
            None => T::from_u64(0).expect("zero fits every integer").write(),
        }
    })
}

/**
 * The native integer of a `Decimal` width, with the engine's `intExp10OfSize`: 10^x for
 * `x` up to the width's largest power, the width's maximum past it.
 */
trait DecimalNative: Native {
    fn exp10(x: i32) -> Self;
}

impl DecimalNative for i32 {
    fn exp10(x: i32) -> i32 {
        if x > 9 { i32::MAX } else { 10i32.pow(x as u32) }
    }
}

impl DecimalNative for i64 {
    fn exp10(x: i32) -> i64 {
        if x > 18 {
            i64::MAX
        } else {
            10i64.pow(x as u32)
        }
    }
}

impl DecimalNative for i128 {
    fn exp10(x: i32) -> i128 {
        if x > 38 {
            i128::MAX
        } else {
            10i128.pow(x as u32)
        }
    }
}

impl DecimalNative for I256 {
    fn exp10(x: i32) -> I256 {
        if x > 76 {
            I256::MAX
        } else {
            coordinator_types::pow10(x as u32)
        }
    }
}

/**
 * The rounding of a `Decimal` of scale `scale` whose unscaled values are `T`: to a
 * multiple of 10^(scale - N) when that exponent is positive, else unchanged. The
 * exponent is computed in 16 bits, as the engine computes it.
 */
fn decimal<T: DecimalNative>(mode: Mode, scale: u8) -> Rounder {
    Box::new(move |v, n| {
        let exponent = (i32::from(scale) - i32::from(n)) as i16;
        if exponent <= 0 {
            return v.clone();
        }
        T::read(v).round(mode, T::exp10(exponent.into())).write()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integers_wrap_as_reference_does() {
        assert_eq!(255u8.round(Mode::Round, 10), 4);
        assert_eq!(65535u16.round(Mode::Ceil, 10), 0);
        assert_eq!(i64::MAX.round(Mode::Round, 10), -9_223_372_036_854_775_800);
        assert_eq!(u64::MAX.round(Mode::Round, 10), 0);
        assert_eq!((-1250i32).round(Mode::Round, 100), -1300);
        assert_eq!((-1234i32).round(Mode::Floor, 100), -1300);
        assert_eq!((-1299i32).round(Mode::Trunc, 100), -1200);
    }

    #[test]
    fn wide_integers_round_like_narrow_ones() {
        let i = |n: i64| I256::from_i64(n);
        assert_eq!(i(-1250).round(Mode::Round, i(100)), i(-1300));
        assert_eq!(i(-1234).round(Mode::Floor, i(100)), i(-1300));
        assert_eq!(i(1234).round(Mode::Ceil, i(100)), i(1300));
        assert_eq!(i(-1299).round(Mode::Trunc, i(100)), i(-1200));
        let u = U256::from_u64;
        assert_eq!(u(1250).round(Mode::Round, u(100)), u(1300));
        assert_eq!(u(1201).round(Mode::Ceil, u(100)), u(1300));
    }

    #[test]
    fn floats_scale_round_and_scale_back() {
        assert_eq!(round_f64(Mode::Round, 0.15, 1), 0.2);
        assert_eq!(round_f64(Mode::Round, 2.5, 0), 3.0);
        assert_eq!(round_f64(Mode::Round, -2.5, 0), -3.0);
        assert_eq!(round_f64(Mode::RoundEven, 2.5, 0), 2.0);
        assert_eq!(round_f64(Mode::RoundEven, 3.5, 0), 4.0);
        assert_eq!(round_f64(Mode::RoundEven, -2.5, 0), -2.0);
        assert_eq!(round_f64(Mode::Round, 1234.5678, -2), 1200.0);
        assert!(round_f64(Mode::Round, 1e300, 20).is_infinite());
        assert_eq!(round_f32(Mode::Round, 1.25, 1), 1.3);
        assert_eq!(round_f32(Mode::RoundEven, 1.25, 1), 1.2);
    }

    #[test]
    fn integers_round_even_breaks_ties_to_even() {
        assert_eq!(250i32.round(Mode::RoundEven, 100), 200);
        assert_eq!(350i32.round(Mode::RoundEven, 100), 400);
        assert_eq!((-250i32).round(Mode::RoundEven, 100), -200);
        assert_eq!((-350i32).round(Mode::RoundEven, 100), -400);
        assert_eq!(250u64.round(Mode::RoundEven, 100), 200);
        assert_eq!(350u64.round(Mode::RoundEven, 100), 400);
    }

    #[test]
    fn bool_rounding_preserves_zero_or_one_invariant() {
        for mode in [
            Mode::Round,
            Mode::RoundEven,
            Mode::Floor,
            Mode::Ceil,
            Mode::Trunc,
        ] {
            let round = rounder(mode, &DataType::Bool);
            for raw in [0u64, 1u64] {
                for scale in [-3i16, -2, -1, 0, 1] {
                    let out = round(&Value::UInt64(raw), scale);
                    assert!(
                        matches!(out, Value::UInt64(0 | 1)),
                        "mode={mode:?} raw={raw} scale={scale} produced non-boolean {out:?}"
                    );
                }
            }
        }
        let ceil = rounder(Mode::Ceil, &DataType::Bool);
        assert_eq!(ceil(&Value::UInt64(1), -1), Value::UInt64(1));
        assert_eq!(ceil(&Value::UInt64(1), -2), Value::UInt64(1));
        assert_eq!(ceil(&Value::UInt64(0), -1), Value::UInt64(0));
        let round = rounder(Mode::Round, &DataType::Bool);
        assert_eq!(round(&Value::UInt64(1), -1), Value::UInt64(0));
        assert_eq!(round(&Value::UInt64(1), 0), Value::UInt64(1));
    }
}
