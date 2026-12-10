/*!
 * Conversions into the dates and times: `Date`, `Date32`, `DateTime`, `Time`, and the
 * subsecond types `DateTime64` and `Time64`.
 *
 * A number converts by the engine's transforms with the default overflow behavior
 * (`date_time_overflow_behavior = 'ignore'`), which differ by the source type: the
 * narrow and the enum-like sources are cast to the target's integer and wrap; the others
 * saturate at the target's range, and a number into `Date` beyond 65535 is taken as a
 * timestamp. A date or a time converts through the calendar of the zone it is read in:
 * the source's zone for a `DateTime` source, the target's zone for a `DateTime` target,
 * and the caster's timestamp zone (the session zone, UTC, unless the caster was planned
 * with [`Caster::new_in_zone`](super::Caster::new_in_zone)) for a number taken as a
 * timestamp.
 */

use super::number::{FloatTy, Int, IntTy, Num, read_kernel_for};
use super::{Kernel, Planner, failure, inexact, no_conversion};
use crate::num::{I256, decimal_from_float, rescale_decimal};
use crate::time::{
    DATE_MAX_DAY, DATE_TIME_MAX_SECONDS, DATE32_MAX_DAY, DATE32_MIN_DAY, SECONDS_PER_DAY,
    TIME_MAX_SECONDS, TimeZone, ticks_per_second,
};
use crate::{DataType, DecimalWidth, Error, ErrorCode, Result, Value};

/** The last second of 9999-12-31, the largest timestamp a `Date32` or a `DateTime64` holds. */
const MAX_TIMESTAMP: i64 = 253_402_300_799;

/** The first second of 0000-01-01, the smallest timestamp a `DateTime64` holds. */
const MIN_TIMESTAMP: i64 = -62_167_219_200;

/** The day of the timestamp `seconds` in `zone`. */
fn day_of(seconds: i64, zone: &TimeZone) -> i64 {
    seconds
        .saturating_add(zone.offset_at(seconds) as i64)
        .div_euclid(SECONDS_PER_DAY)
}

/** The second of the day of the timestamp `seconds` in `zone`. */
fn second_of_day(seconds: i64, zone: &TimeZone) -> i64 {
    seconds
        .saturating_add(zone.offset_at(seconds) as i64)
        .rem_euclid(SECONDS_PER_DAY)
}

/** The timestamp of the first second of `day` in `zone`. */
fn day_start(day: i64, zone: &TimeZone) -> i64 {
    zone.local_to_utc(day * SECONDS_PER_DAY)
}

/**
 * The timestamp of the first second of `day`, a `Date`, in `zone`, saturated as
 * The engine's day table for `Date` is: a day that starts before the epoch (1970-01-01
 * in a zone east of UTC) gives the start of the first day that does not.
 */
fn date_start(mut day: i64, zone: &TimeZone) -> i64 {
    loop {
        let start = day_start(day, zone);
        if start >= 0 {
            return start;
        }
        day += 1;
    }
}

/** The zone a `DateTime` or `DateTime64` type reads its values in; the session zone for another type. */
fn zone_of(t: &DataType) -> TimeZone {
    match t {
        DataType::DateTime(tz) | DataType::DateTime64(_, tz) => {
            TimeZone::or_session(tz.as_ref()).clone()
        }
        _ => TimeZone::or_session(None).clone(),
    }
}

/** The `CANNOT_CONVERT_TYPE` error of NaN or infinity converted to a date or a time. */
fn non_finite(to: &DataType) -> Error {
    Error::new(
        ErrorCode::CannotConvertType,
        format!("Unexpected inf or nan in the conversion to {to}"),
    )
}

/**
 * How a number source is transformed into a date or a time: by a cast to the target's
 * integer (`Wrap`), or by a transform that clamps an integer (`Int`) or a float (`Float`).
 */
#[derive(Clone, Copy)]
enum Source {
    Wrap,
    Int,
    Float,
}

/**
 * `CAST` into `Date`, `Date32`, `DateTime`, or `Time`, with a number taken as a
 * timestamp read in `zone`.
 *
 * # Errors
 *
 * `CANNOT_CONVERT_TYPE` for a source with no conversion: `Decimal`, `Time64` into
 * `DateTime` or `Time`, `UUID`, the IP types, a composite.
 */
pub(super) fn cast(from: &DataType, to: &DataType, zone: &TimeZone) -> Result<Kernel> {
    match from {
        DataType::String | DataType::FixedString(_) => return Ok(read_kernel_for(from, to)),
        DataType::Date
        | DataType::Date32
        | DataType::DateTime(_)
        | DataType::DateTime64(..)
        | DataType::Time
        | DataType::Time64(_) => {
            return from_temporal(from, to);
        }
        _ => {}
    }
    let source = match (from, Num::of(from)) {
        (DataType::Enum8(_) | DataType::Enum16(_) | DataType::Interval(_) | DataType::Bool, _) => {
            Source::Wrap
        }
        (_, Some(Num::Int(_))) => Source::Int,
        (_, Some(Num::Float(_))) => Source::Float,
        _ => return Err(no_conversion(from, to)),
    };
    Ok(number_kernel(from, to, source, zone.clone()))
}

/** The transform of a number of `from` into `to`, a timestamp read in `zone` (see [`cast`]). */
fn number_kernel(from: &DataType, to: &DataType, source: Source, zone: TimeZone) -> Kernel {
    let to_type = to.clone();
    let float = move |v: &Value| -> Result<f64> {
        let x = v.as_f64().unwrap_or_default();
        if x.is_finite() {
            Ok(x)
        } else {
            Err(non_finite(&to_type))
        }
    };
    match to {
        DataType::Date => match (source, from) {
            (Source::Wrap, _) | (_, DataType::UInt8) => {
                Kernel::map(|v| Int::of_value(&v).wrap(IntTy::U16))
            }
            (Source::Int, _) => {
                Kernel::map(move |v| Value::UInt64(date_of_int(Int::of_value(&v), &zone)))
            }
            (Source::Float, _) => Kernel::try_map(move |v| {
                let x = float(&v)?;
                Ok(Value::UInt64(if x < 0.0 {
                    0
                } else if x > DATE_MAX_DAY as f64 {
                    timestamp_day(x.min(DATE_TIME_MAX_SECONDS as f64) as i64, &zone)
                } else {
                    x as u64
                }))
            }),
        },
        DataType::Date32 => match (source, from) {
            (Source::Wrap, _) | (_, DataType::UInt8 | DataType::Int8) => {
                Kernel::map(|v| Int::of_value(&v).wrap(IntTy::I32))
            }
            (Source::Int, _) => Kernel::map(move |v| {
                let int = Int::of_value(&v);
                Value::Int64(if int.fits(IntTy::I64) {
                    date32_of(int.low_i64(), &zone)
                } else if int.is_negative() {
                    DATE32_MIN_DAY
                } else {
                    day_of(MAX_TIMESTAMP, &zone).clamp(DATE32_MIN_DAY, DATE32_MAX_DAY)
                })
            }),
            (Source::Float, _) => Kernel::map(move |v| {
                let x = v.as_f64().unwrap_or_default();
                Value::Int64(if x.is_nan() || x < DATE32_MIN_DAY as f64 {
                    DATE32_MIN_DAY
                } else if x > DATE32_MAX_DAY as f64 {
                    day_of(x.min(MAX_TIMESTAMP as f64) as i64, &zone)
                        .clamp(DATE32_MIN_DAY, DATE32_MAX_DAY)
                } else {
                    x as i64
                })
            }),
        },
        DataType::DateTime(_) => match (source, from) {
            (Source::Wrap, _) | (_, DataType::UInt8 | DataType::UInt16 | DataType::UInt32) => {
                Kernel::map(|v| Int::of_value(&v).wrap(IntTy::U32))
            }
            (_, DataType::UInt128 | DataType::UInt256 | DataType::Int128 | DataType::Int256) => {
                Kernel::map(|v| Int::of_value(&v).wrap(IntTy::U32))
            }
            (_, DataType::UInt64) => Kernel::map(|v| {
                Value::UInt64(
                    v.as_u64()
                        .unwrap_or_default()
                        .min(DATE_TIME_MAX_SECONDS as u64),
                )
            }),
            (Source::Int, _) => Kernel::map(|v| {
                Value::UInt64(
                    v.as_i64()
                        .unwrap_or_default()
                        .clamp(0, DATE_TIME_MAX_SECONDS) as u64,
                )
            }),
            (Source::Float, _) => Kernel::try_map(move |v| {
                let x = float(&v)?;
                Ok(Value::UInt64(
                    x.clamp(0.0, DATE_TIME_MAX_SECONDS as f64) as u64
                ))
            }),
        },
        _ => match (source, from) {
            (Source::Wrap, _) => Kernel::map(|v| Int::of_value(&v).wrap(IntTy::I32)),
            (Source::Int, _) => Kernel::map(|v| {
                let int = Int::of_value(&v);
                Value::Int64(if int.fits(IntTy::I64) {
                    int.low_i64().clamp(-TIME_MAX_SECONDS, TIME_MAX_SECONDS)
                } else if int.is_negative() {
                    -TIME_MAX_SECONDS
                } else {
                    TIME_MAX_SECONDS
                })
            }),
            (Source::Float, _) => Kernel::try_map(move |v| {
                let x = float(&v)?;
                Ok(Value::Int64(
                    x.clamp(-TIME_MAX_SECONDS as f64, TIME_MAX_SECONDS as f64) as i64,
                ))
            }),
        },
    }
}

/** The day of the timestamp `seconds` in `zone`, as a `Date`. */
fn timestamp_day(seconds: i64, zone: &TimeZone) -> u64 {
    day_of(seconds, zone).clamp(0, DATE_MAX_DAY) as u64
}

/**
 * The `Date` of an integer: 0 for a negative number, the day number up to 65535, and the
 * day in `zone` of the timestamp (at most the last `DateTime`) beyond.
 */
fn date_of_int(int: Int, zone: &TimeZone) -> u64 {
    if int.is_negative() {
        return 0;
    }
    if !int.fits(IntTy::U64) {
        return timestamp_day(DATE_TIME_MAX_SECONDS, zone);
    }
    let v = int.low_i64() as u64;
    if v > DATE_MAX_DAY as u64 {
        timestamp_day(v.min(DATE_TIME_MAX_SECONDS as u64) as i64, zone)
    } else {
        v
    }
}

/**
 * The `Date32` of an `Int64`: clamped below, and beyond the last day the day in `zone` of
 * the timestamp.
 */
fn date32_of(v: i64, zone: &TimeZone) -> i64 {
    if v < DATE32_MIN_DAY {
        DATE32_MIN_DAY
    } else if v > DATE32_MAX_DAY {
        day_of(v.min(MAX_TIMESTAMP), zone).clamp(DATE32_MIN_DAY, DATE32_MAX_DAY)
    } else {
        v
    }
}

/**
 * The conversion of a date or a time into `Date`, `Date32`, `DateTime`, or `Time`. A
 * `DateTime64` is taken by its whole seconds: rounded down, except into `Date`, which
 * truncates toward zero.
 */
fn from_temporal(from: &DataType, to: &DataType) -> Result<Kernel> {
    let (from_zone, to_zone) = (zone_of(from), zone_of(to));
    let whole = |precision: u8| {
        let multiplier = ticks_per_second(precision);
        move |v: &Value| v.as_i64().unwrap_or_default().div_euclid(multiplier)
    };
    Ok(match (from, to) {
        (DataType::Time | DataType::Time64(_), DataType::Date) => {
            Kernel::constant(Value::UInt64(0))
        }
        (DataType::Time | DataType::Time64(_), DataType::Date32) => {
            Kernel::constant(Value::Int64(0))
        }
        (DataType::Date | DataType::Date32, DataType::Time) => Kernel::constant(Value::Int64(0)),
        (DataType::Time64(_), _) => return Err(no_conversion(from, to)),
        (DataType::Date, DataType::Date32) => {
            Kernel::map(|v| Value::Int64(v.as_u64().unwrap_or_default() as i64))
        }
        (DataType::Date32, DataType::Date) => Kernel::map(|v| Int::of_value(&v).wrap(IntTy::U16)),
        (DataType::Date, DataType::DateTime(_)) => Kernel::map(move |v| {
            Int::from_i64(date_start(v.as_u64().unwrap_or_default() as i64, &to_zone))
                .wrap(IntTy::U32)
        }),
        (DataType::Date32, DataType::DateTime(_)) => Kernel::map(move |v| {
            Int::from_i64(day_start(v.as_i64().unwrap_or_default(), &to_zone)).wrap(IntTy::U32)
        }),
        (DataType::DateTime(_), DataType::Date) => Kernel::map(move |v| {
            Value::UInt64(
                day_of(v.as_u64().unwrap_or_default() as i64, &from_zone).clamp(0, DATE_MAX_DAY)
                    as u64,
            )
        }),
        (DataType::DateTime(_), DataType::Date32) => Kernel::map(move |v| {
            Value::Int64(day_of(v.as_u64().unwrap_or_default() as i64, &from_zone))
        }),
        (DataType::DateTime(_), DataType::DateTime(_)) => Kernel::IDENTITY,
        (DataType::DateTime(_), DataType::Time) => Kernel::map(move |v| {
            Value::Int64(second_of_day(
                v.as_u64().unwrap_or_default() as i64,
                &from_zone,
            ))
        }),
        (DataType::DateTime64(precision, _), DataType::Date) => {
            let multiplier = ticks_per_second(*precision);
            Kernel::map(move |v| {
                let seconds = v.as_i64().unwrap_or_default() / multiplier;
                Int::from_i64(day_of(seconds, &from_zone)).wrap(IntTy::U16)
            })
        }
        (DataType::DateTime64(precision, _), DataType::Date32) => {
            let whole = whole(*precision);
            Kernel::map(move |v| Value::Int64(day_of(whole(&v), &from_zone)))
        }
        (DataType::DateTime64(precision, _), DataType::DateTime(_)) => {
            let whole = whole(*precision);
            Kernel::map(move |v| Int::from_i64(whole(&v)).wrap(IntTy::U32))
        }
        (DataType::DateTime64(precision, _), DataType::Time) => {
            let whole = whole(*precision);
            Kernel::map(move |v| Value::Int64(second_of_day(whole(&v), &from_zone)))
        }
        (DataType::Time, DataType::DateTime(_)) => {
            Kernel::map(|v| Int::of_value(&v).wrap(IntTy::U32))
        }
        _ => return Err(no_conversion(from, to)),
    })
}

/**
 * The accurate conversion of a native number into `Date`, `Date32`, `DateTime`, or
 * `Time`: the number must lie in the target's range (a float must also be whole), and
 * then converts as [`cast`] converts it. Out of range, it fails (`None` for the `OrNull`
 * kind).
 *
 * The range is the target's numbers, except that `Date` accepts timestamps up to the
 * last `DateTime`, as its `CAST` does. A 128- or 256-bit integer into `DateTime` is not
 * checked and wraps.
 */
pub(super) fn accurate_from_number(
    planner: &Planner,
    from: &DataType,
    to: &DataType,
) -> Result<Kernel> {
    let (min, max) = match to {
        DataType::Date | DataType::DateTime(_) => (0, DATE_TIME_MAX_SECONDS),
        DataType::Date32 => (DATE32_MIN_DAY, MAX_TIMESTAMP),
        _ => (-TIME_MAX_SECONDS, TIME_MAX_SECONDS),
    };
    let source = if matches!(Num::of(from), Some(Num::Float(_))) {
        Source::Float
    } else {
        Source::Int
    };
    let convert = cast(from, to, planner.timestamp_zone())?;
    // A wide integer is cast into `DateTime` without a transform, which is where
    // The engine checks the range, so it wraps in every kind.
    if matches!(to, DataType::DateTime(_)) && IntTy::of(from).is_some_and(|int| int.bits > 64) {
        return Ok(convert);
    }
    let (null, to) = (planner.kind.or_null(), to.clone());
    Ok(Kernel::new(move |v| {
        let in_range = match source {
            Source::Float => {
                let x = v.as_f64().unwrap_or_default();
                x.trunc() == x && x >= min as f64 && x <= max as f64
            }
            _ => {
                let int = Int::of_value(&v);
                int.fits(IntTy::I64) && (min..=max).contains(&int.low_i64())
            }
        };
        if !in_range {
            return failure(null, || inexact(shown(&v), &to));
        }
        convert.run(v)
    }))
}

/** A number value as text for an error message. */
fn shown(v: &Value) -> String {
    match v {
        Value::Float64(x) => x.to_string(),
        other => Int::of_value(other).to_string(),
    }
}

/**
 * The bounds of a `DateTime64(P)` with `multiplier` = 10^P: the whole seconds it holds
 * and the ticks, both limited by the `Int64` the ticks are stored in.
 */
#[derive(Clone, Copy)]
struct Bounds {
    min_whole: i64,
    max_whole: i64,
    min_ticks: i64,
    max_ticks: i64,
    multiplier: i64,
}

impl Bounds {
    /** The bounds of `DateTime64(precision)`: 0000-01-01 to 9999-12-31, as far as `Int64` ticks reach. */
    fn date_time64(precision: u8) -> Bounds {
        let multiplier = ticks_per_second(precision);
        let max_whole = MAX_TIMESTAMP.min(i64::MAX / multiplier);
        let min_whole = MIN_TIMESTAMP.max(i64::MIN / multiplier);
        let max_ticks =
            max_whole * multiplier + (multiplier - 1).min(i64::MAX - max_whole * multiplier);
        let min_ticks = if min_whole == MIN_TIMESTAMP {
            MIN_TIMESTAMP * multiplier
        } else {
            i64::MIN
        };
        Bounds {
            min_whole,
            max_whole,
            min_ticks,
            max_ticks,
            multiplier,
        }
    }

    /** The bounds of `Time64(precision)`: ±999:59:59 and the last tick of that second. */
    fn time64(precision: u8) -> Bounds {
        let multiplier = ticks_per_second(precision);
        let max_ticks = TIME_MAX_SECONDS * multiplier + multiplier - 1;
        Bounds {
            min_whole: -TIME_MAX_SECONDS,
            max_whole: TIME_MAX_SECONDS,
            min_ticks: -max_ticks,
            max_ticks,
            multiplier,
        }
    }

    /** The ticks of `whole` seconds, saturated at the bounds. */
    fn of_whole(self, whole: i64) -> i64 {
        if whole > self.max_whole {
            self.max_ticks
        } else if whole < self.min_whole {
            self.min_ticks
        } else {
            whole * self.multiplier
        }
    }

    /** The ticks of an integer number of seconds, saturated at the bounds. */
    fn of_int(self, int: Int) -> i64 {
        if int.fits(IntTy::I64) {
            self.of_whole(int.low_i64())
        } else if int.is_negative() {
            self.min_ticks
        } else {
            self.max_ticks
        }
    }

    /**
     * The ticks of a float number of seconds, fraction kept: saturated at the bounds.
     *
     * # Errors
     *
     * `DECIMAL_OVERFLOW` for NaN, which has no side to saturate at.
     */
    fn of_float(self, x: f64, single: bool, precision: u8) -> Result<i64> {
        if let Ok(ticks) = decimal_from_float(x, single, DecimalWidth::W64, precision)
            && let Some(ticks) = ticks.to_i64()
            && (self.min_ticks..=self.max_ticks).contains(&ticks)
        {
            return Ok(ticks);
        }
        if x > 0.0 {
            return Ok(self.max_ticks);
        }
        if x < 0.0 {
            return Ok(self.min_ticks);
        }
        decimal_from_float(x, single, DecimalWidth::W64, precision).map(|t| t.low_i64())
    }
}

/**
 * The step into a subsecond type of `precision` from a native number, which counts
 * seconds; `bounds` saturates the integers and the floats. `None` for another source.
 */
fn subsecond_from_number(from: &DataType, bounds: Bounds, precision: u8) -> Option<Kernel> {
    Some(match (from, Num::of(from)) {
        (DataType::UInt8 | DataType::UInt16 | DataType::Bool, _) => Kernel::map(move |v| {
            Value::Int64(v.as_u64().unwrap_or_default() as i64 * bounds.multiplier)
        }),
        (
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt32
            | DataType::UInt64,
            _,
        ) => Kernel::map(move |v| Value::Int64(bounds.of_int(Int::of_value(&v)))),
        (_, Some(Num::Float(float))) => {
            let single = matches!(float, FloatTy::F16 | FloatTy::F32);
            Kernel::try_map(move |v| {
                Ok(Value::Int64(bounds.of_float(
                    v.as_f64().unwrap_or_default(),
                    single,
                    precision,
                )?))
            })
        }
        _ => return None,
    })
}

/**
 * The step that rescales ticks or a decimal of `from_scale` into ticks of `precision`
 * (truncating toward zero), then saturates the whole seconds at `bounds` and keeps the
 * fraction.
 *
 * # Errors
 *
 * `DECIMAL_OVERFLOW` when the rescaled value does not fit `Int64`, in every kind.
 */
fn rescale(from_scale: u8, precision: u8, bounds: Bounds) -> Kernel {
    Kernel::try_map(move |v| {
        let ticks = rescale_decimal(
            v.as_i256().unwrap_or_default(),
            from_scale,
            precision,
            DecimalWidth::W64,
        )?
        .low_i64();
        let (whole, fraction) = (ticks / bounds.multiplier, ticks % bounds.multiplier);
        let whole = whole.clamp(bounds.min_whole, bounds.max_whole);
        Ok(Value::Int64(
            whole
                .saturating_mul(bounds.multiplier)
                .saturating_add(fraction)
                .clamp(bounds.min_ticks, bounds.max_ticks),
        ))
    })
}

/**
 * The conversion into `DateTime64(precision, tz)` from a native integer, a float other
 * than `BFloat16`, `Decimal`, or a date or a time (text is read by the caller). Numbers
 * are seconds; integers and floats saturate at the type's bounds.
 *
 * # Errors
 *
 * `CANNOT_CONVERT_TYPE` for another source.
 */
pub(super) fn to_date_time64(
    from: &DataType,
    precision: u8,
    tz: Option<&TimeZone>,
) -> Result<Kernel> {
    let bounds = Bounds::date_time64(precision);
    if let Some(kernel) = subsecond_from_number(from, bounds, precision) {
        return Ok(kernel);
    }
    let to_zone = TimeZone::or_session(tz).clone();
    Ok(match from {
        DataType::Date => Kernel::map(move |v| {
            Value::Int64(
                bounds.of_whole(date_start(v.as_u64().unwrap_or_default() as i64, &to_zone)),
            )
        }),
        DataType::Date32 => Kernel::map(move |v| {
            Value::Int64(bounds.of_whole(day_start(v.as_i64().unwrap_or_default(), &to_zone)))
        }),
        DataType::DateTime(_) => Kernel::map(move |v| {
            Value::Int64(v.as_u64().unwrap_or_default() as i64 * bounds.multiplier)
        }),
        DataType::Time => {
            Kernel::map(move |v| Value::Int64(v.as_i64().unwrap_or_default() * bounds.multiplier))
        }
        DataType::Decimal {
            scale: from_scale, ..
        }
        | DataType::DateTime64(from_scale, _)
        | DataType::Time64(from_scale) => rescale(*from_scale, precision, bounds),
        _ => {
            return Err(no_conversion(
                from,
                &DataType::DateTime64(precision, tz.cloned()),
            ));
        }
    })
}

/**
 * The conversion into `Time64(precision)`, with the sources of [`to_date_time64`]. A
 * `DateTime` or a `DateTime64` gives its time of day in its zone; a date gives zero.
 *
 * # Errors
 *
 * `CANNOT_CONVERT_TYPE` for another source.
 */
pub(super) fn to_time64(from: &DataType, precision: u8) -> Result<Kernel> {
    let bounds = Bounds::time64(precision);
    if let Some(kernel) = subsecond_from_number(from, bounds, precision) {
        return Ok(kernel);
    }
    let from_zone = zone_of(from);
    Ok(match from {
        DataType::Date | DataType::Date32 => Kernel::constant(Value::Int64(0)),
        DataType::DateTime(_) => Kernel::map(move |v| {
            Value::Int64(
                second_of_day(v.as_u64().unwrap_or_default() as i64, &from_zone)
                    * bounds.multiplier,
            )
        }),
        DataType::Time => {
            Kernel::map(move |v| Value::Int64(v.as_i64().unwrap_or_default() * bounds.multiplier))
        }
        DataType::DateTime64(from_precision, _) => {
            let from_multiplier = ticks_per_second(*from_precision);
            let from_precision = *from_precision;
            Kernel::try_map(move |v| {
                let ticks = v.as_i64().unwrap_or_default();
                let (whole, fraction) = (
                    ticks.div_euclid(from_multiplier),
                    ticks.rem_euclid(from_multiplier),
                );
                let fraction = rescale_decimal(
                    I256::from_i64(fraction),
                    from_precision,
                    precision,
                    DecimalWidth::W64,
                )?;
                Ok(Value::Int64(
                    second_of_day(whole, &from_zone) * bounds.multiplier + fraction.low_i64(),
                ))
            })
        }
        DataType::Decimal {
            scale: from_scale, ..
        }
        | DataType::Time64(from_scale) => rescale(*from_scale, precision, bounds),
        _ => return Err(no_conversion(from, &DataType::Time64(precision))),
    })
}
