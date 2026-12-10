/*!
 * Conversions into the numbers, `Bool`, `UUID`, the IP types, `Decimal`, `Enum`, and the
 * `Interval` types, and the few pairs the engine converts before it looks at the target's
 * family (text into `Bool` and the IP types, `IPv6` into `IPv4`, `Enum` and `Bool` into
 * `FixedString`).
 *
 * Numeric `CAST` uses these conversion rules:
 * integers wrap modulo 2^N; a float into an 8- or 16-bit integer goes through a
 * saturating `Int32` and wraps, into a 32- or 64-bit integer it saturates, and into a
 * 128- or 256-bit integer it is truncated modulo 2^N; NaN and infinity into an integer are
 * an error. The accurate kinds instead require the value to be exactly a value of the
 * target.
 */

use super::temporal;
use super::{Kernel, Kind, Planner, failure, inexact, no_conversion, trim_padding};
pub(super) use crate::num::{FloatTy, Int, IntTy, Num};
use crate::num::{
    I256, bf16_from_f32, bf16_to_f32, decimal_from_float, decimal_from_integer, decimal_to_f64,
    decimal_whole_part, rescale_decimal, round_to_bf16, round_to_f16,
};
use crate::text::{read_text_checked, read_text_or_null};
use crate::{DataType, DecimalWidth, Error, ErrorCode, IntervalKind, Result, Value, read_text};

/** True for the integers, the floats, and `Bool`: the sources of the accurate number conversions. */
fn is_number_or_bool(t: &DataType) -> bool {
    t.is_number() || *t == DataType::Bool
}

/** True for the engine's native numbers: the integers of at most 64 bits, `Bool`, `Float16`, `Float32`, and `Float64`. */
fn is_native_number(t: &DataType) -> bool {
    is_native_integer(t) || matches!(t, DataType::Float16 | DataType::Float32 | DataType::Float64)
}

/** True for the integers of at most 64 bits and `Bool`. */
fn is_native_integer(t: &DataType) -> bool {
    *t == DataType::Bool || IntTy::of(t).is_some_and(|int| int.bits <= 64)
}

/** The float of `v`, an integer of `from`, as a value of `to`, rounded to the target precision. */
fn int_to_float(v: Int, from: IntTy, to: FloatTy) -> f64 {
    match to {
        FloatTy::F64 => v.to_f64(),
        FloatTy::F32 => int_to_f32(v, from) as f64,
        FloatTy::F16 => round_to_f16(v.to_f64()),
        FloatTy::BF16 => bf16_to_f32(bf16_from_f32(int_to_f32(v, from))) as f64,
    }
}

/**
 * `v`, an integer of `from`, as an `f32`. A signed integer of at most 64 bits converts
 * directly; the others (`UInt64` and the wide integers) go through `f64`, rounding
 * once at each conversion.
 */
fn int_to_f32(v: Int, from: IntTy) -> f32 {
    if from.signed && from.bits <= 64 {
        v.low_i64() as f32
    } else {
        v.to_f64() as f32
    }
}

/** `x` as a value of `to`: `Float32` and `Float16` round to nearest even, `BFloat16` drops the low 16 bits. */
fn float_to_float(x: f64, to: FloatTy) -> f64 {
    match to {
        FloatTy::F64 => x,
        FloatTy::F32 => x as f32 as f64,
        FloatTy::F16 => round_to_f16(x),
        FloatTy::BF16 => round_to_bf16(x),
    }
}

/** `x` as an integer of `to` by `CAST`; `None` for NaN and infinity. */
fn float_to_int(x: f64, to: IntTy) -> Option<Value> {
    if !x.is_finite() {
        return None;
    }
    Some(match (to.bits, to.signed) {
        (8 | 16, _) => Int::from_i64((x as i32) as i64).wrap(to),
        (32, true) => Value::Int64((x as i32) as i64),
        (32, false) => Value::UInt64((x as u32) as u64),
        (64, true) => Value::Int64(x as i64),
        (64, false) => Value::UInt64(x as u64),
        _ => Int::trunc_f64(x).wrap(to),
    })
}

/** 2^256 as an `f64`, the bound of the floats an integer can equal. */
const TWO_POW_256: f64 = 115_792_089_237_316_195_423_570_985_008_687_907_853_269_984_665_640_564_039_457_584_007_913_129_639_936.0;

/** `x` as an integer of `to` when it is exactly one. */
fn float_to_int_exact(x: f64, to: IntTy) -> Option<Value> {
    if !x.is_finite() || x.trunc() != x || x.abs() >= TWO_POW_256 {
        return None;
    }
    let v = Int::trunc_f64(x);
    v.fits(to).then(|| v.wrap(to))
}

/** True when the float `f` is exactly the integer `v`. */
fn float_equals_int(f: f64, v: Int) -> bool {
    f.is_finite() && f.trunc() == f && f.abs() < TWO_POW_256 && Int::trunc_f64(f) == v
}

/** The `CANNOT_CONVERT_TYPE` error of NaN or infinity converted to an integer type. */
fn nan_to_integer(to: &DataType) -> Error {
    Error::new(
        ErrorCode::CannotConvertType,
        format!("Unexpected inf or nan to integer conversion of type {to}"),
    )
}

/** True when a value of a number, `Decimal`, date, time, `UUID`, IP, `Enum`, or `Interval` type is zero. */
fn is_zero(v: &Value) -> bool {
    match v {
        Value::Float64(x) => *x == 0.0,
        Value::UInt64(_)
        | Value::Int64(_)
        | Value::UInt128(_)
        | Value::Int128(_)
        | Value::UInt256(_)
        | Value::Int256(_) => Int::of_value(v).is_zero(),
        _ => false,
    }
}

/** The step that makes a number-like value `Bool`: true for non-zero (NaN included). */
fn to_bool() -> Kernel {
    Kernel::map(|v| Value::UInt64(!is_zero(&v) as u64))
}

/**
 * The step that reads a string value as a value of `to` with `CAST`'s reader;
 * `trim` drops a `FixedString`'s padding first.
 */
pub(super) fn read_kernel(to: &DataType, trim: bool) -> Kernel {
    let to = to.clone();
    Kernel::try_map(move |v| {
        let bytes = v.as_bytes().unwrap_or_default();
        read_text(&to, if trim { trim_padding(bytes) } else { bytes })
    })
}

/** The step that reads a value of `from`, a `String` or a `FixedString`, as a value of `to` with `CAST`'s reader. */
pub(super) fn read_kernel_for(from: &DataType, to: &DataType) -> Kernel {
    read_kernel(to, matches!(from, DataType::FixedString(_)))
}

/** The step that reads a string value as a value of `to`, `None` when it is not one (`CAST` into `Nullable`). */
pub(super) fn read_or_null_kernel(to: &DataType) -> Kernel {
    let to = to.clone();
    Kernel::new(move |v| read_text_or_null(&to, v.as_bytes().unwrap_or_default()))
}

/**
 * The pairs the engine converts before it looks at the target's family, or `None` for
 * any other pair.
 *
 * - A `FixedString(16)` into `IPv6` or `UUID`: its bytes are the value, not its text,
 *   as the engine keeps the value in memory (an address in network order, a UUID as
 *   two little-endian halves, the high one first).
 * - Text into `IPv4` or `IPv6`: the address, which into `Nullable` is NULL when the text
 *   is none. A `FixedString` into `IPv4` has no conversion.
 * - Text into `Bool`: the whole text read as a `Bool`, padding included; the `OrNull`
 *   kind makes a text that is none NULL.
 * - `IPv6` into `IPv4`: an IPv4-mapped address (`::ffff:a.b.c.d`) gives its IPv4
 *   address; another does not convert.
 * - `Enum` and `Bool` into `FixedString`: the name or `true`/`false`, padded.
 */
pub(super) fn special_pair(
    planner: &Planner,
    from: &DataType,
    to: &DataType,
    nullable_result: bool,
) -> Result<Option<Kernel>> {
    let kind = planner.kind;
    let kernel = match (from, to) {
        (DataType::FixedString(16), DataType::IPv6) => {
            Kernel::map(|v| Value::from_u128(u128::from_be_bytes(sixteen_bytes(&v))))
        }
        (DataType::FixedString(16), DataType::Uuid) => Kernel::map(|v| {
            let b = sixteen_bytes(&v);
            let half =
                |i: usize| u64::from_le_bytes(b[i..i + 8].try_into().unwrap_or_default()) as u128;
            Value::from_u128(half(0) << 64 | half(8))
        }),
        (DataType::FixedString(_), DataType::IPv4) => return Err(no_conversion(from, to)),
        (DataType::String | DataType::FixedString(_), DataType::IPv4 | DataType::IPv6) => {
            let to = to.clone();
            Kernel::new(
                move |v| match read_text(&to, v.as_bytes().unwrap_or_default()) {
                    Ok(address) => Ok(Some(address)),
                    Err(e) => failure(nullable_result, || e),
                },
            )
        }
        (DataType::String | DataType::FixedString(_), DataType::Bool) => Kernel::new(move |v| {
            match read_text(&DataType::Bool, v.as_bytes().unwrap_or_default()) {
                Ok(b) => Ok(Some(b)),
                Err(e) => failure(kind.or_null(), || e),
            }
        }),
        (DataType::IPv6, DataType::IPv4) => {
            let null = nullable_result || kind.or_null();
            Kernel::new(move |v| {
                let address = v.as_u128().unwrap_or_default();
                if address >> 32 == 0xFFFF {
                    return Ok(Some(Value::UInt64(address as u32 as u64)));
                }
                failure(null, || {
                    Error::new(
                        ErrorCode::CannotConvertType,
                        "IPv6 address is not IPv4-mapped and cannot be converted to IPv4",
                    )
                })
            })
        }
        (DataType::Enum8(def) | DataType::Enum16(def), DataType::FixedString(n)) => {
            let (def, n, null) = (def.clone(), *n as usize, nullable_result || kind.or_null());
            Kernel::new(move |v| {
                let name = v
                    .as_i64()
                    .and_then(|value| def.name_of(value as i16))
                    .unwrap_or_default();
                padded(name.as_bytes(), n, null)
            })
        }
        (DataType::Bool, DataType::FixedString(n)) => {
            let n = *n as usize;
            Kernel::new(move |v| {
                padded(
                    if v.as_u64() == Some(0) {
                        b"false"
                    } else {
                        b"true"
                    },
                    n,
                    false,
                )
            })
        }
        _ => return Ok(None),
    };
    Ok(Some(kernel))
}

/** The 16 bytes of a `FixedString(16)` value. */
fn sixteen_bytes(v: &Value) -> [u8; 16] {
    let mut b = [0u8; 16];
    let bytes = v.as_bytes().unwrap_or_default();
    let n = bytes.len().min(16);
    b[..n].copy_from_slice(&bytes[..n]);
    b
}

/**
 * `bytes` as a `FixedString(n)` value, padded with zero bytes; longer than `n`, the
 * value does not convert (`None` when `null`).
 */
pub(super) fn padded(bytes: &[u8], n: usize, null: bool) -> Result<Option<Value>> {
    if bytes.len() > n {
        return failure(null, || {
            Error::new(
                ErrorCode::TooLargeStringSize,
                format!("String too long for type FixedString({n})"),
            )
        });
    }
    let mut out = vec![0; n];
    out[..bytes.len()].copy_from_slice(bytes);
    Ok(Some(Value::String(out.into())))
}

/**
 * The conversion into a scalar target: an integer, a float, `Bool`, `UUID`, an IP type,
 * `Date`, `Date32`, `DateTime`, or `Time`.
 *
 * A `String` into `Nullable` is read with NULL for a text that is no value. The accurate
 * kinds convert a native number exactly (into a date, within the date's range), and
 * `checked_cast` reads text into a native integer with a checked range; everything else
 * converts as `CAST` does.
 */
pub(super) fn scalar(
    planner: &Planner,
    from: &DataType,
    to: &DataType,
    nullable_result: bool,
) -> Result<Kernel> {
    let kind = planner.kind;
    if nullable_result && *from == DataType::String {
        return Ok(read_or_null_kernel(to));
    }
    let accurate_number = kind.accurate() && is_number_or_bool(from);
    let accurate_text =
        kind == Kind::Accurate && from.is_string_or_fixed_string() && is_native_integer(to);
    if accurate_text {
        let (to, trim) = (to.clone(), matches!(from, DataType::FixedString(_)));
        return Ok(Kernel::try_map(move |v| {
            let bytes = v.as_bytes().unwrap_or_default();
            read_text_checked(&to, if trim { trim_padding(bytes) } else { bytes })
        }));
    }
    if !accurate_number {
        return cast_scalar(planner, from, to);
    }
    match to {
        DataType::Date | DataType::Date32 | DataType::DateTime(_) | DataType::Time => {
            temporal::accurate_from_number(planner, from, to)
        }
        DataType::Bool => Ok(to_bool()),
        DataType::Uuid | DataType::IPv4 | DataType::IPv6 => {
            if kind.or_null() {
                Ok(Kernel::fail())
            } else {
                Err(no_conversion(from, to))
            }
        }
        _ => Ok(accurate_numeric(from, to, kind.or_null())),
    }
}

/** The exact conversion between two native numbers; a value that is not exact fails (`None` when `null`). */
fn accurate_numeric(from: &DataType, to: &DataType, null: bool) -> Kernel {
    let to_type = to.clone();
    let fail = move |shown: String| failure(null, || inexact(shown, &to_type));
    match (Num::of(from), IntTy::of(to), FloatTy::of(to)) {
        (Some(Num::Int(_)), Some(to_int), _) => Kernel::new(move |v| {
            let int = Int::of_value(&v);
            if int.fits(to_int) {
                Ok(Some(int.wrap(to_int)))
            } else {
                fail(int.to_string())
            }
        }),
        (Some(Num::Int(from_int)), None, Some(to_float)) => Kernel::new(move |v| {
            let int = Int::of_value(&v);
            let f = int_to_float(int, from_int, to_float);
            if float_equals_int(f, int) {
                Ok(Some(Value::Float64(f)))
            } else {
                fail(int.to_string())
            }
        }),
        (Some(Num::Float(_)), Some(to_int), _) => Kernel::new(move |v| {
            let x = v.as_f64().unwrap_or_default();
            match float_to_int_exact(x, to_int) {
                Some(d) => Ok(Some(d)),
                None => fail(x.to_string()),
            }
        }),
        _ => {
            let to_float = FloatTy::of(to).unwrap_or(FloatTy::F64);
            Kernel::new(move |v| {
                let x = v.as_f64().unwrap_or_default();
                let y = float_to_float(x, to_float);
                if y == x || !x.is_finite() {
                    Ok(Some(Value::Float64(y)))
                } else {
                    fail(x.to_string())
                }
            })
        }
    }
}

/**
 * `CAST` into a scalar target (see [`scalar`]) by the source's family.
 *
 * # Errors
 *
 * `CANNOT_CONVERT_TYPE` for a source that has no conversion into `to`: a composite, a
 * `UUID` or IP address into anything but its own number, a number into `UUID`.
 */
fn cast_scalar(planner: &Planner, from: &DataType, to: &DataType) -> Result<Kernel> {
    match to {
        DataType::Date | DataType::Date32 | DataType::DateTime(_) | DataType::Time => {
            temporal::cast(from, to, planner.timestamp_zone())
        }
        DataType::Bool => match from {
            _ if Num::of(from).is_some()
                || matches!(from, DataType::Uuid | DataType::IPv4 | DataType::IPv6) =>
            {
                Ok(to_bool())
            }
            _ => Err(no_conversion(from, to)),
        },
        DataType::Uuid if from.is_string_or_fixed_string() => Ok(read_kernel_for(from, to)),
        DataType::IPv4 => match from {
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::Bool => {
                Ok(Kernel::IDENTITY)
            }
            DataType::UInt64 => Ok(Kernel::map(|v| {
                Value::UInt64(v.as_u64().unwrap_or_default() as u32 as u64)
            })),
            _ => Err(no_conversion(from, to)),
        },
        DataType::IPv6 => match from {
            DataType::UInt128 => Ok(Kernel::IDENTITY),
            DataType::IPv4 => Ok(Kernel::map(|v| {
                Value::from_u128(0xFFFF_0000_0000 | v.as_u64().unwrap_or_default() as u128)
            })),
            _ => Err(no_conversion(from, to)),
        },
        _ => cast_number(from, to),
    }
}

/** `CAST` into an integer or a float. */
fn cast_number(from: &DataType, to: &DataType) -> Result<Kernel> {
    let (to_int, to_float) = (IntTy::of(to), FloatTy::of(to));
    match from {
        DataType::String | DataType::FixedString(_) => return Ok(read_kernel_for(from, to)),
        // A UUID and an IPv6 address are their 128-bit numbers; an IPv4 address widens.
        DataType::Uuid | DataType::IPv6 if *to == DataType::UInt128 => return Ok(Kernel::IDENTITY),
        DataType::IPv4 if to_int.is_some_and(|int| !int.signed && int.bits >= 32) => {
            let to_int = to_int.unwrap_or(IntTy::U32);
            return Ok(Kernel::map(move |v| Int::of_value(&v).wrap(to_int)));
        }
        _ => {}
    }
    let Some(num) = Num::of(from) else {
        return Err(no_conversion(from, to));
    };
    let to_type = to.clone();
    Ok(match (num, to_int, to_float) {
        (Num::Int(_), Some(to_int), _) => Kernel::map(move |v| Int::of_value(&v).wrap(to_int)),
        (Num::Int(from_int), None, Some(to_float)) => Kernel::map(move |v| {
            Value::Float64(int_to_float(Int::of_value(&v), from_int, to_float))
        }),
        (Num::Float(_), Some(to_int), _) => Kernel::try_map(move |v| {
            float_to_int(v.as_f64().unwrap_or_default(), to_int)
                .ok_or_else(|| nan_to_integer(&to_type))
        }),
        (Num::Float(_), None, Some(to_float)) => Kernel::map(move |v| {
            Value::Float64(float_to_float(v.as_f64().unwrap_or_default(), to_float))
        }),
        (Num::Decimal(scale), Some(to_int), _) => Kernel::try_map(move |v| {
            let unscaled = v.as_i256().unwrap_or_default();
            let whole = Int::from_i256(decimal_whole_part(unscaled, scale));
            if whole.fits(to_int) {
                return Ok(whole.wrap(to_int));
            }
            Err(Error::new(
                ErrorCode::DecimalOverflow,
                format!("Convert overflow: the whole part {whole} is out of range of {to_type}"),
            ))
        }),
        (Num::Decimal(scale), None, Some(to_float)) => Kernel::map(move |v| {
            Value::Float64(decimal_to_float(
                v.as_i256().unwrap_or_default(),
                scale,
                to_float,
            ))
        }),
        _ => return Err(no_conversion(from, to)),
    })
}

/**
 * The decimal `unscaled / 10^scale` as a float of `to`, computed: the
 * quotient in `Float64`, then rounded to `Float32` (and truncated to `BFloat16`).
 */
fn decimal_to_float(unscaled: I256, scale: u8, to: FloatTy) -> f64 {
    float_to_float(decimal_to_f64(unscaled, scale), to)
}

/**
 * The conversion into `Decimal`, `DateTime64`, or `Time64`.
 *
 * The sources are the native integers, the floats but `BFloat16`, `Decimal`, the dates
 * and times, and text; another source has no conversion (NULL for the `OrNull` kind). A
 * number out of the decimal's range is `DECIMAL_OVERFLOW`, NULL for the `OrNull` kind;
 * the dates and `Time` have no conversion into `Decimal`. The temporal targets convert
 * as `temporal` describes.
 */
pub(super) fn decimal(
    planner: &Planner,
    from: &DataType,
    to: &DataType,
    nullable_result: bool,
) -> Result<Kernel> {
    let kind = planner.kind;
    match from {
        DataType::String if nullable_result => return Ok(read_or_null_kernel(to)),
        DataType::String | DataType::FixedString(_) => return Ok(read_kernel_for(from, to)),
        DataType::BFloat16 => return Err(no_conversion(from, to)),
        _ => {}
    }
    let convertible = is_native_integer(from)
        || matches!(
            from,
            DataType::Float16
                | DataType::Float32
                | DataType::Float64
                | DataType::Decimal { .. }
                | DataType::Date
                | DataType::Date32
                | DataType::DateTime(_)
                | DataType::DateTime64(..)
                | DataType::Time
                | DataType::Time64(_)
        );
    if !convertible {
        return if kind.or_null() {
            Ok(Kernel::fail())
        } else {
            Err(no_conversion(from, to))
        };
    }
    let (precision, scale) = match to {
        DataType::DateTime64(precision, tz) => {
            return temporal::to_date_time64(from, *precision, tz.as_ref());
        }
        DataType::Time64(precision) => return temporal::to_time64(from, *precision),
        DataType::Decimal { precision, scale } => (*precision, *scale),
        _ => return Err(no_conversion(from, to)),
    };
    let width = DecimalWidth::of_precision(precision);
    let null = kind.or_null();
    let convert = move |result: Result<I256>| match result {
        Ok(unscaled) => Ok(Some(Value::from_decimal(unscaled, width))),
        Err(e) => failure(null, || e),
    };
    Ok(match Num::of(from) {
        Some(Num::Decimal(from_scale)) => Kernel::new(move |v| {
            convert(rescale_decimal(
                v.as_i256().unwrap_or_default(),
                from_scale,
                scale,
                width,
            ))
        }),
        Some(Num::Float(float)) => {
            let single = matches!(float, FloatTy::F16 | FloatTy::F32);
            Kernel::new(move |v| {
                convert(decimal_from_float(
                    v.as_f64().unwrap_or_default(),
                    single,
                    width,
                    scale,
                ))
            })
        }
        // The dates and `Time` have no decimal value.
        _ if !is_native_integer(from) => return Err(no_conversion(from, to)),
        _ => Kernel::new(move |v| {
            convert(decimal_from_integer(
                Int::of_value(&v).as_i256(),
                width,
                scale,
            ))
        }),
    })
}

/**
 * The conversion into an `Enum`, whose errors are
 * errors in every kind.
 *
 * - From an `Enum`: the number, which must be an element of the target; the names the
 *   two share must have the same numbers.
 * - From text: the element by name or by number.
 * - From a native number (an integer of at most 64 bits, `Bool`, `Float32`, `Float64`):
 *   the number truncated, which must fit the enum's integer and be an element.
 *
 * # Errors
 *
 * `CANNOT_CONVERT_TYPE` for another source, or for two enums whose common names have
 * different numbers (another source is NULL for the `OrNull` kind).
 */
pub(super) fn enumeration(planner: &Planner, from: &DataType, to: &DataType) -> Result<Kernel> {
    let (DataType::Enum8(def) | DataType::Enum16(def)) = to else {
        return Err(no_conversion(from, to));
    };
    let check = {
        let (def, to) = (def.clone(), to.clone());
        move |value: i64| {
            if i16::try_from(value)
                .ok()
                .and_then(|value| def.name_of(value))
                .is_some()
            {
                Ok(Value::Int64(value))
            } else {
                Err(Error::new(
                    ErrorCode::UnknownElementOfEnum,
                    format!("Unexpected value {value} in enum {to}"),
                ))
            }
        }
    };
    match from {
        DataType::Enum8(from_def) | DataType::Enum16(from_def) => {
            for (name, value) in from_def.items() {
                if let Some(to_value) = def.value_of(name)
                    && to_value != *value
                {
                    return Err(Error::new(
                        ErrorCode::CannotConvertType,
                        format!(
                            "Enum conversion changes the value of element '{name}' from {value} to {to_value}"
                        ),
                    ));
                }
            }
            Ok(Kernel::try_map(move |v| {
                check(v.as_i64().unwrap_or_default())
            }))
        }
        DataType::String | DataType::FixedString(_) => Ok(read_kernel(to, false)),
        _ if is_native_number(from) => {
            let range = if matches!(to, DataType::Enum8(_)) {
                (i8::MIN as f64, i8::MAX as f64)
            } else {
                (i16::MIN as f64, i16::MAX as f64)
            };
            let int_ty = if matches!(to, DataType::Enum8(_)) {
                IntTy::I8
            } else {
                IntTy::I16
            };
            let to = to.clone();
            Ok(Kernel::try_map(move |v| {
                let value = match &v {
                    Value::Float64(x) if x.is_nan() => 0,
                    Value::Float64(x) if *x >= range.0 && *x <= range.1 => x.trunc() as i64,
                    Value::Float64(_) => return Err(inexact(v.as_f64().unwrap_or_default(), &to)),
                    _ => {
                        let int = Int::of_value(&v);
                        if !int.fits(int_ty) {
                            return Err(inexact(int, &to));
                        }
                        int.low_i64()
                    }
                };
                check(value)
            }))
        }
        _ if planner.kind.or_null() => Ok(Kernel::fail()),
        _ => Err(no_conversion(from, to)),
    }
}

/**
 * The factor between each interval kind and the next finer one, in
 * [`IntervalKind::ALL`] order, as the engine converts intervals: a month counts as four
 * weeks, a quarter as three months, and a year as four quarters.
 */
const INTERVAL_FACTORS: [i64; 11] = [1, 1000, 1000, 1000, 60, 60, 24, 7, 4, 3, 4];

/**
 * The conversion into an `Interval` type, whose
 * errors are errors in every kind.
 *
 * An interval converts by the factors between the kinds: into a finer kind multiplied
 * (wrapping), into a coarser one divided (truncating). A number, `Bool`, a date,
 * `DateTime`, `Time`, or an `Enum` is the count of units as an `Int64`; text is read as
 * the count.
 *
 * # Errors
 *
 * `CANNOT_CONVERT_TYPE` for another source (`Decimal`, `DateTime64`, `UUID`, a
 * composite, ...).
 */
pub(super) fn interval(from: &DataType, to: &DataType) -> Result<Kernel> {
    let DataType::Interval(to_kind) = to else {
        return Err(no_conversion(from, to));
    };
    let position = |kind: IntervalKind| {
        IntervalKind::ALL
            .iter()
            .position(|&k| k == kind)
            .unwrap_or(0)
    };
    match from {
        DataType::Interval(from_kind) => {
            let (from_pos, to_pos) = (position(*from_kind), position(*to_kind));
            if from_pos < to_pos {
                let factor: i64 = INTERVAL_FACTORS[from_pos + 1..=to_pos].iter().product();
                Ok(Kernel::map(move |v| {
                    Value::Int64(v.as_i64().unwrap_or_default() / factor)
                }))
            } else {
                let factor: i64 = INTERVAL_FACTORS[to_pos + 1..=from_pos].iter().product();
                Ok(Kernel::map(move |v| {
                    Value::Int64(v.as_i64().unwrap_or_default().wrapping_mul(factor))
                }))
            }
        }
        DataType::String | DataType::FixedString(_) => Ok(read_kernel_for(from, to)),
        _ => match Num::of(from) {
            Some(Num::Int(_)) => Ok(Kernel::map(|v| Value::Int64(Int::of_value(&v).low_i64()))),
            Some(Num::Float(_)) => {
                let to = to.clone();
                Ok(Kernel::try_map(move |v| {
                    let x = v.as_f64().unwrap_or_default();
                    if x.is_finite() {
                        Ok(Value::Int64(x as i64))
                    } else {
                        Err(nan_to_integer(&to))
                    }
                }))
            }
            _ => Err(no_conversion(from, to)),
        },
    }
}
