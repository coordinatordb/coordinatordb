/*!
 * Time-series windowing scalar functions:
 * - `time_bucket(interval, ts [, origin] [, timezone])`
 * - `tumble_start(ts, interval [, timezone])`
 * - `tumble_end(ts, interval [, timezone])`
 * - `hop_start(ts, hop_interval, window_interval [, timezone])`
 * - `hop_end(ts, hop_interval, window_interval [, timezone])`
 */

use coordinator_types::time::{
    SECONDS_PER_DAY, TimeZone, days_from_civil, split_seconds, ticks_per_second,
};
use coordinator_types::{
    ArithKernel, ArithmeticOp, DataType, Error, ErrorCode, IntervalKind, Result, Value,
};

use super::{civil, declared_zone, integer, optional_zone, parts_number, zone_of};
use crate::builtin::{Body, Call, body, standard_scalar};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{check_args, illegal_argument};

/** True signed/unsigned integer types supported by integer `time_bucket` (excluding `Bool`). */
fn is_bucket_integer(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    )
}

/** Register time-series window functions into the scalar namespace. */
pub(super) fn register(reg: &mut FunctionRegistry) {
    reg.add_scalar(
        "time_bucket",
        Arity::Range(2, 4),
        standard_scalar(time_bucket),
    );
    reg.add_scalar(
        "tumble_start",
        Arity::Range(2, 3),
        standard_scalar(tumble_start),
    );
    reg.add_scalar(
        "tumble_end",
        Arity::Range(2, 3),
        standard_scalar(tumble_end),
    );
    reg.add_scalar("hop_start", Arity::Range(3, 4), standard_scalar(hop_start));
    reg.add_scalar("hop_end", Arity::Range(3, 4), standard_scalar(hop_end));
}

/** Minimum `DateTime64` precision required to represent sub-second `unit`, or 0 for >= 1s. */
fn subsecond_precision(unit: IntervalKind) -> u8 {
    match unit {
        IntervalKind::Nanosecond => 9,
        IntervalKind::Microsecond => 6,
        IntervalKind::Millisecond => 3,
        _ => 0,
    }
}

/** Whether `unit` has sub-day granularity (hour or finer). */
fn is_subday(unit: IntervalKind) -> bool {
    matches!(
        unit,
        IntervalKind::Nanosecond
            | IntervalKind::Microsecond
            | IntervalKind::Millisecond
            | IntervalKind::Second
            | IntervalKind::Minute
            | IntervalKind::Hour
    )
}

/** Number of days in `(year, month)` under the proleptic Gregorian calendar. */
fn days_in_month(year: i64, month: i64) -> i64 {
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => 30,
    }
}

/** Validate a positive interval count for temporal bucketing/windowing. */
fn positive_step(name: &str, count: i128) -> Result<i64> {
    if count <= 0 || count > i128::from(i64::MAX) {
        return Err(Error::new(
            ErrorCode::ArgumentOutOfBound,
            format!("{name} interval must be positive"),
        ));
    }
    Ok(count as i64)
}

/**
 * Parse a human-readable interval string such as `'5 minutes'`, `'1 hour'`, `'15s'`,
 * or `'1 day'` into `(count, IntervalKind)`.
 *
 * # Errors
 *
 * Returns `INVALID_ARGUMENT` when the string is empty, malformed, or names an unknown
 * unit, and `ARGUMENT_OUT_OF_BOUND` when the step is non-positive or overflows `i64`.
 */
fn parse_interval_str(name: &str, text: &str) -> Result<(i64, IntervalKind)> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("{name} interval string must not be empty"),
        ));
    }
    let bytes = trimmed.as_bytes();
    let mut i = 0;
    if bytes[i] == b'+' || bytes[i] == b'-' {
        i += 1;
    }
    let digits_start = i;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    if i == digits_start {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("{name} invalid interval '{trimmed}'"),
        ));
    }
    let count: i128 = trimmed[..i].parse().map_err(|_| {
        Error::new(
            ErrorCode::InvalidArgument,
            format!("{name} invalid interval '{trimmed}'"),
        )
    })?;
    let unit_str = trimmed[i..].trim();
    let unit = match unit_str.to_ascii_lowercase().as_str() {
        "ns" | "nsec" | "nsecs" | "nanosecond" | "nanoseconds" => IntervalKind::Nanosecond,
        "us" | "usec" | "usecs" | "microsecond" | "microseconds" => IntervalKind::Microsecond,
        "ms" | "msec" | "msecs" | "millisecond" | "milliseconds" => IntervalKind::Millisecond,
        "s" | "sec" | "secs" | "second" | "seconds" => IntervalKind::Second,
        "m" | "min" | "mins" | "minute" | "minutes" => IntervalKind::Minute,
        "h" | "hr" | "hrs" | "hour" | "hours" => IntervalKind::Hour,
        "d" | "day" | "days" => IntervalKind::Day,
        "w" | "wk" | "wks" | "week" | "weeks" => IntervalKind::Week,
        "mo" | "mon" | "mons" | "month" | "months" => IntervalKind::Month,
        "q" | "qtr" | "qtrs" | "quarter" | "quarters" => IntervalKind::Quarter,
        "y" | "yr" | "yrs" | "year" | "years" => IntervalKind::Year,
        _ => {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("{name} unknown interval unit '{unit_str}'"),
            ));
        }
    };
    let count = positive_step(name, count)?;
    Ok((count, unit))
}

/**
 * Nominal nanosecond length of an interval, used to verify `hop <= window` across
 * possibly different interval units.
 */
fn nominal_nanos(unit: IntervalKind, count: i64) -> i128 {
    let unit_ns: i128 = match unit {
        IntervalKind::Nanosecond => 1,
        IntervalKind::Microsecond => 1_000,
        IntervalKind::Millisecond => 1_000_000,
        IntervalKind::Second => 1_000_000_000,
        IntervalKind::Minute => 60 * 1_000_000_000,
        IntervalKind::Hour => 3_600 * 1_000_000_000,
        IntervalKind::Day => 86_400 * 1_000_000_000,
        IntervalKind::Week => 7 * 86_400 * 1_000_000_000,
        IntervalKind::Month => 30 * 86_400 * 1_000_000_000,
        IntervalKind::Quarter => 90 * 86_400 * 1_000_000_000,
        IntervalKind::Year => 365 * 86_400 * 1_000_000_000,
    };
    i128::from(count).saturating_mul(unit_ns)
}

/**
 * Convert any temporal `Value` of type `ty` into `(utc_seconds, subsec_nanos)` where
 * `0 <= subsec_nanos < 1_000_000_000`. Calendar `Date` / `Date32` values are interpreted
 * as local midnight in `zone` so day boundaries align without shifting across zones.
 */
fn temporal_to_utc_ns(ty: &DataType, value: &Value, zone: &TimeZone) -> Result<(i64, i64)> {
    let raw = integer(value) as i64;
    match ty {
        DataType::Date | DataType::Date32 => {
            let local_sec = raw.saturating_mul(SECONDS_PER_DAY);
            Ok((zone.local_to_utc(local_sec), 0))
        }
        DataType::DateTime(_) => Ok((raw, 0)),
        DataType::DateTime64(precision, _) => {
            let scale = ticks_per_second(*precision);
            let secs = raw.div_euclid(scale);
            let rem_ticks = raw.rem_euclid(scale);
            let nanos = rem_ticks * ticks_per_second(9 - *precision);
            Ok((secs, nanos))
        }
        _ => Err(Error::internal("expected temporal value")),
    }
}

/**
 * Encode `(utc_seconds, subsec_nanos)` into the physical `Value` representation of
 * `target_ty` (clamping `Date` / `DateTime` to their unsigned domains).
 */
fn utc_ns_to_value(
    target_ty: &DataType,
    utc_seconds: i64,
    subsec_nanos: i64,
    zone: &TimeZone,
) -> Value {
    match target_ty {
        DataType::Date => {
            let (days, _) =
                split_seconds(utc_seconds.saturating_add(i64::from(zone.offset_at(utc_seconds))));
            Value::UInt64(days.clamp(0, i64::from(u16::MAX)) as u64)
        }
        DataType::Date32 => {
            let (days, _) =
                split_seconds(utc_seconds.saturating_add(i64::from(zone.offset_at(utc_seconds))));
            Value::Int64(days)
        }
        DataType::DateTime(_) => Value::UInt64(utc_seconds.clamp(0, i64::from(u32::MAX)) as u64),
        DataType::DateTime64(precision, _) => {
            let scale = i128::from(ticks_per_second(*precision));
            let tick_ns = i128::from(ticks_per_second(9 - *precision));
            let ticks = i128::from(utc_seconds) * scale + i128::from(subsec_nanos) / tick_ns;
            Value::Int64(ticks.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64)
        }
        _ => Value::Null,
    }
}

/**
 * Floor-align a temporal instant `(utc_sec, subsec_ns)` to the start of its bucket of
 * width `(count, unit)` relative to `origin` (which may be before or after the instant)
 * in `zone`. Returns `(bucket_utc_sec, bucket_subsec_ns)`.
 */
fn align_temporal_ns(
    utc_sec: i64,
    subsec_ns: i64,
    unit: IntervalKind,
    count: i64,
    origin: Option<(i64, i64)>,
    zone: &TimeZone,
) -> Result<(i64, i64)> {
    const NS_PER_SEC: i128 = 1_000_000_000;
    let total_ns = i128::from(utc_sec) * NS_PER_SEC + i128::from(subsec_ns);

    let overflow_err = || {
        Error::new(
            ErrorCode::ArgumentOutOfBound,
            "time window alignment overflowed timestamp range",
        )
    };
    match unit {
        IntervalKind::Nanosecond
        | IntervalKind::Microsecond
        | IntervalKind::Millisecond
        | IntervalKind::Second
        | IntervalKind::Minute
        | IntervalKind::Hour => {
            let unit_ns: i128 = match unit {
                IntervalKind::Nanosecond => 1,
                IntervalKind::Microsecond => 1_000,
                IntervalKind::Millisecond => 1_000_000,
                IntervalKind::Second => NS_PER_SEC,
                IntervalKind::Minute => 60 * NS_PER_SEC,
                IntervalKind::Hour => 3_600 * NS_PER_SEC,
                _ => unreachable!(),
            };
            let step_ns = unit_ns
                .checked_mul(i128::from(count))
                .ok_or_else(overflow_err)?;
            let local_ns = total_ns + i128::from(zone.offset_at(utc_sec)) * NS_PER_SEC;
            let origin_local_ns = origin.map_or(0, |(os, ons)| {
                i128::from(os) * NS_PER_SEC
                    + i128::from(ons)
                    + i128::from(zone.offset_at(os)) * NS_PER_SEC
            });
            let aligned_local_ns = (local_ns - origin_local_ns)
                .div_euclid(step_ns)
                .checked_mul(step_ns)
                .and_then(|v| v.checked_add(origin_local_ns))
                .ok_or_else(overflow_err)?;
            let aligned_local_sec = i64::try_from(aligned_local_ns.div_euclid(NS_PER_SEC))
                .map_err(|_| overflow_err())?;
            let aligned_rem_ns = aligned_local_ns.rem_euclid(NS_PER_SEC) as i64;
            let aligned_utc_sec = zone.local_to_utc(aligned_local_sec);
            Ok((aligned_utc_sec, aligned_rem_ns))
        }
        IntervalKind::Day | IntervalKind::Week => {
            let local_sec = utc_sec
                .checked_add(i64::from(zone.offset_at(utc_sec)))
                .ok_or_else(overflow_err)?;
            let (days, sod) = split_seconds(local_sec);
            let step_days: i128 = if unit == IntervalKind::Week {
                i128::from(count) * 7
            } else {
                i128::from(count)
            };
            let (origin_days, origin_sod, origin_ns) = match origin {
                Some((os, ons)) => {
                    let olocal = os
                        .checked_add(i64::from(zone.offset_at(os)))
                        .ok_or_else(overflow_err)?;
                    let (od, osod) = split_seconds(olocal);
                    (i128::from(od), osod, ons)
                }
                None => {
                    // Weeks start on Monday (1970-01-05 is day 4); days start at 1970-01-01 (day 0).
                    (if unit == IntervalKind::Week { 4 } else { 0 }, 0, 0)
                }
            };
            let days_i128 = i128::from(days);
            let mut aligned_days = (days_i128 - origin_days)
                .div_euclid(step_days)
                .checked_mul(step_days)
                .and_then(|v| v.checked_add(origin_days))
                .ok_or_else(overflow_err)?;
            // If we landed on the same day as `ts` but `origin`'s time-of-day is later than `ts`,
            // step back one full bucket so `bucket_start <= ts`.
            if aligned_days == days_i128 && (origin_sod, origin_ns) > (sod, subsec_ns) {
                aligned_days = aligned_days
                    .checked_sub(step_days)
                    .ok_or_else(overflow_err)?;
            }
            let aligned_local_sec_128 = aligned_days
                .checked_mul(i128::from(SECONDS_PER_DAY))
                .and_then(|v| v.checked_add(i128::from(origin_sod)))
                .ok_or_else(overflow_err)?;
            let aligned_local_sec =
                i64::try_from(aligned_local_sec_128).map_err(|_| overflow_err())?;
            let aligned_utc_sec = zone.local_to_utc(aligned_local_sec);
            Ok((aligned_utc_sec, origin_ns))
        }
        IntervalKind::Month | IntervalKind::Quarter | IntervalKind::Year => {
            let ts_parts = parts_number(&DataType::DateTime(Some(zone.clone())), utc_sec, zone)?;
            let ts_date = civil(&ts_parts);
            let ts_month_idx = i128::from(ts_date.year) * 12 + i128::from(ts_date.month) - 1;
            let step_months: i128 = match unit {
                IntervalKind::Month => i128::from(count),
                IntervalKind::Quarter => i128::from(count) * 3,
                IntervalKind::Year => i128::from(count) * 12,
                _ => unreachable!(),
            };
            let (origin_month_idx, origin_day, origin_sod, origin_ns) = match origin {
                Some((os, ons)) => {
                    let op = parts_number(&DataType::DateTime(Some(zone.clone())), os, zone)?;
                    let od = civil(&op);
                    (
                        i128::from(od.year) * 12 + i128::from(od.month) - 1,
                        i64::from(od.day),
                        op.second_of_day,
                        ons,
                    )
                }
                None => {
                    let base = if unit == IntervalKind::Year {
                        0i128
                    } else {
                        1900 * 12
                    };
                    (base, 1, 0, 0)
                }
            };
            let make_instant = |month_idx: i128| -> Result<(i64, i64)> {
                let y = i64::try_from(month_idx.div_euclid(12)).map_err(|_| overflow_err())?;
                // Keep civil year well within `days_from_civil` and `i64` second range.
                if !(-1_000_000_000..=1_000_000_000).contains(&y) {
                    return Err(overflow_err());
                }
                let m = month_idx.rem_euclid(12) as i64 + 1;
                let d = origin_day.min(days_in_month(y, m));
                let local_sec_128 = i128::from(days_from_civil(y, m, d))
                    .checked_mul(i128::from(SECONDS_PER_DAY))
                    .and_then(|v| v.checked_add(i128::from(origin_sod)))
                    .ok_or_else(overflow_err)?;
                let local_sec = i64::try_from(local_sec_128).map_err(|_| overflow_err())?;
                Ok((zone.local_to_utc(local_sec), origin_ns))
            };
            let mut aligned_month = (ts_month_idx - origin_month_idx)
                .div_euclid(step_months)
                .checked_mul(step_months)
                .and_then(|v| v.checked_add(origin_month_idx))
                .ok_or_else(overflow_err)?;
            let mut candidate = make_instant(aligned_month)?;
            if candidate > (utc_sec, subsec_ns) {
                aligned_month = aligned_month
                    .checked_sub(step_months)
                    .ok_or_else(overflow_err)?;
                candidate = make_instant(aligned_month)?;
            }
            Ok(candidate)
        }
    }
}

/** Determine the output temporal type for a time-window function given input `source`, interval `unit`, and optional `output_zone`. */
fn window_output_type(
    source: &DataType,
    unit: IntervalKind,
    output_zone: Option<TimeZone>,
) -> DataType {
    let sub_p = subsecond_precision(unit);
    match source {
        DataType::Date => {
            if is_subday(unit) {
                if sub_p > 0 {
                    DataType::DateTime64(sub_p, output_zone)
                } else {
                    DataType::DateTime(output_zone)
                }
            } else {
                DataType::Date
            }
        }
        DataType::Date32 => {
            if is_subday(unit) {
                if sub_p > 0 {
                    DataType::DateTime64(sub_p, output_zone)
                } else {
                    DataType::DateTime(output_zone)
                }
            } else {
                DataType::Date32
            }
        }
        DataType::DateTime(_) => {
            if sub_p > 0 {
                DataType::DateTime64(sub_p, output_zone)
            } else {
                DataType::DateTime(output_zone)
            }
        }
        DataType::DateTime64(p, _) => DataType::DateTime64((*p).max(sub_p), output_zone),
        other => other.clone(),
    }
}

/**
 * `time_bucket(interval, ts [, origin] [, timezone])` — align `ts` (temporal or integer)
 * down to the start of its bucket of width `interval`, optionally shifted by `origin`
 * (which may lie before or after `ts`) and evaluated in `timezone`.
 *
 * # Errors
 *
 * Returns `ILLEGAL_TYPE_OF_ARGUMENT` on incompatible argument types, `INVALID_ARGUMENT`
 * on malformed interval strings, and `ARGUMENT_OUT_OF_BOUND` on non-positive intervals.
 */
fn time_bucket(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    // Integer bucketing: `time_bucket(interval_or_int, int_value [, origin])`
    if is_bucket_integer(&args[1]) {
        if !matches!(&args[0], DataType::Interval(_)) && !is_bucket_integer(&args[0]) {
            return Err(illegal_argument(&call.name, 0, &args[0]));
        }
        if args.len() > 3 {
            return Err(illegal_argument(&call.name, 3, &args[3]));
        }
        if args.len() == 3 && !is_bucket_integer(&args[2]) {
            return Err(illegal_argument(&call.name, 2, &args[2]));
        }
        let output = args[1].clone();
        let out_ty = output.clone();
        let name = call.name.clone();
        return Ok((
            body(move |values| {
                let step = i128::from(positive_step(&name, integer(&values[0]))?);
                let val = integer(&values[1]);
                let origin = values.get(2).map_or(0, integer);
                let aligned = (val - origin)
                    .div_euclid(step)
                    .checked_mul(step)
                    .and_then(|v| v.checked_add(origin))
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::ArgumentOutOfBound,
                            format!("{name} integer bucket alignment overflowed"),
                        )
                    })?;
                let (min_val, max_val, unsigned): (i128, i128, bool) = match out_ty {
                    DataType::Int8 => (i128::from(i8::MIN), i128::from(i8::MAX), false),
                    DataType::Int16 => (i128::from(i16::MIN), i128::from(i16::MAX), false),
                    DataType::Int32 => (i128::from(i32::MIN), i128::from(i32::MAX), false),
                    DataType::Int64 => (i128::from(i64::MIN), i128::from(i64::MAX), false),
                    DataType::UInt8 => (0, i128::from(u8::MAX), true),
                    DataType::UInt16 => (0, i128::from(u16::MAX), true),
                    DataType::UInt32 => (0, i128::from(u32::MAX), true),
                    DataType::UInt64 => (0, i128::from(u64::MAX), true),
                    _ => (i128::from(i64::MIN), i128::from(i64::MAX), false),
                };
                if aligned < min_val || aligned > max_val {
                    return Err(Error::new(
                        ErrorCode::ArgumentOutOfBound,
                        format!("{name} result {aligned} is out of range for {out_ty}"),
                    ));
                }
                if unsigned {
                    Ok(Value::UInt64(aligned as u64))
                } else {
                    Ok(Value::Int64(aligned as i64))
                }
            }),
            output,
        ));
    }

    // Argument 0 for temporal bucketing: Interval or interval string.
    let (interval_unit, const_str_interval) = match &args[0] {
        DataType::Interval(unit) => (Some(*unit), None),
        ty if ty.is_string_or_fixed_string() => {
            let parsed = match call.constant(0) {
                Some(Value::String(bytes)) => Some(parse_interval_str(
                    &call.name,
                    &String::from_utf8_lossy(bytes),
                )?),
                _ => None,
            };
            (None, parsed)
        }
        other => return Err(illegal_argument(&call.name, 0, other)),
    };

    // Temporal bucketing: `ts` must be Date/Date32/DateTime/DateTime64.
    check_args(&call.name, &args[1..2], |_, ty| ty.is_date_or_date_time())?;

    let (origin_idx, zone_idx) = match args.len() {
        2 => (None, None),
        3 if args[2].is_date_or_date_time() => (Some(2), None),
        3 if args[2].is_string_or_fixed_string() => (None, Some(2)),
        3 => return Err(illegal_argument(&call.name, 2, &args[2])),
        4 => {
            if !args[2].is_date_or_date_time() {
                return Err(illegal_argument(&call.name, 2, &args[2]));
            }
            if !args[3].is_string_or_fixed_string() {
                return Err(illegal_argument(&call.name, 3, &args[3]));
            }
            (Some(2), Some(3))
        }
        _ => return Err(Error::internal("arity checked by registry")),
    };

    let source_ty = args[1].clone();
    let origin_ty = origin_idx.map(|i| args[i].clone());
    let zone = match zone_idx {
        Some(idx) => optional_zone(call, args, idx)?,
        None => zone_of(&source_ty),
    };
    let output_zone = zone_idx
        .map(|_| zone.clone())
        .or_else(|| declared_zone(&source_ty));

    let static_unit = interval_unit.or_else(|| const_str_interval.map(|(_, u)| u));
    let output_ty = match static_unit {
        Some(u) => window_output_type(&source_ty, u, output_zone),
        // Dynamic string interval: preserve DateTime64(p) or promote to DateTime(output_zone).
        None => match &source_ty {
            DataType::DateTime64(p, _) => DataType::DateTime64(*p, output_zone),
            _ => DataType::DateTime(output_zone),
        },
    };
    let out_ty_eval = output_ty.clone();
    let name = call.name.clone();

    Ok((
        body(move |values| {
            let (count, unit) = if let Some(u) = interval_unit {
                (positive_step(&name, integer(&values[0]))?, u)
            } else if let Some(parsed) = const_str_interval {
                parsed
            } else {
                let text = String::from_utf8_lossy(values[0].as_bytes().unwrap_or_default());
                parse_interval_str(&name, &text)?
            };
            let (utc_sec, subsec_ns) = temporal_to_utc_ns(&source_ty, &values[1], &zone)?;
            let origin = match (&origin_ty, origin_idx) {
                (Some(oty), Some(idx)) => Some(temporal_to_utc_ns(oty, &values[idx], &zone)?),
                _ => None,
            };
            let (aligned_sec, aligned_ns) =
                align_temporal_ns(utc_sec, subsec_ns, unit, count, origin, &zone)?;
            Ok(utc_ns_to_value(
                &out_ty_eval,
                aligned_sec,
                aligned_ns,
                &zone,
            ))
        }),
        output_ty,
    ))
}

/** Shared implementation of `tumble_start` (`end = false`) and `tumble_end` (`end = true`). */
fn tumble_impl(call: &Call, args: &[DataType], end: bool) -> Result<(Body, DataType)> {
    check_args(&call.name, &args[..1], |_, ty| ty.is_date_or_date_time())?;
    let DataType::Interval(unit) = &args[1] else {
        return Err(illegal_argument(&call.name, 1, &args[1]));
    };
    let unit = *unit;
    let source_ty = args[0].clone();
    let zone = if args.len() == 3 {
        optional_zone(call, args, 2)?
    } else {
        zone_of(&source_ty)
    };
    let output_zone = if args.len() == 3 {
        Some(zone.clone())
    } else {
        declared_zone(&source_ty)
    };
    let start_ty = window_output_type(&source_ty, unit, output_zone);
    let add_kernel = if end {
        let (k, res_ty) =
            ArithKernel::new(ArithmeticOp::Plus, &start_ty, &DataType::Interval(unit))?;
        Some((k, res_ty))
    } else {
        None
    };
    let output_ty = add_kernel
        .as_ref()
        .map_or_else(|| start_ty.clone(), |(_, ty)| ty.clone());
    let name = call.name.clone();

    Ok((
        body(move |values| {
            let count = positive_step(&name, integer(&values[1]))?;
            let (utc_sec, subsec_ns) = temporal_to_utc_ns(&source_ty, &values[0], &zone)?;
            let (aligned_sec, aligned_ns) =
                align_temporal_ns(utc_sec, subsec_ns, unit, count, None, &zone)?;
            let start_val = utc_ns_to_value(&start_ty, aligned_sec, aligned_ns, &zone);
            if let Some((ref kernel, _)) = add_kernel {
                kernel.apply(&start_val, &values[1])
            } else {
                Ok(start_val)
            }
        }),
        output_ty,
    ))
}

/** `tumble_start(ts, interval [, timezone])` — inclusive lower bound of the tumbling window containing `ts`. */
fn tumble_start(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    tumble_impl(call, args, false)
}

/** `tumble_end(ts, interval [, timezone])` — exclusive upper bound (`start + interval`) of the tumbling window containing `ts`. */
fn tumble_end(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    tumble_impl(call, args, true)
}

/** Shared implementation of `hop_start` (`end = false`) and `hop_end` (`end = true`). */
fn hop_impl(call: &Call, args: &[DataType], end: bool) -> Result<(Body, DataType)> {
    check_args(&call.name, &args[..1], |_, ty| ty.is_date_or_date_time())?;
    let DataType::Interval(hop_unit) = &args[1] else {
        return Err(illegal_argument(&call.name, 1, &args[1]));
    };
    let DataType::Interval(win_unit) = &args[2] else {
        return Err(illegal_argument(&call.name, 2, &args[2]));
    };
    let hop_unit = *hop_unit;
    let win_unit = *win_unit;

    let source_ty = args[0].clone();
    let zone = if args.len() == 4 {
        optional_zone(call, args, 3)?
    } else {
        zone_of(&source_ty)
    };
    let output_zone = if args.len() == 4 {
        Some(zone.clone())
    } else {
        declared_zone(&source_ty)
    };

    // Determine common output precision capable of holding both `hop_unit` and `win_unit`.
    let base_ty = window_output_type(&source_ty, hop_unit, output_zone.clone());
    let base_ty = window_output_type(&base_ty, win_unit, output_zone);

    let (add_hop, end_ty) =
        ArithKernel::new(ArithmeticOp::Plus, &base_ty, &DataType::Interval(hop_unit))?;
    let sub_win = if !end {
        Some(ArithKernel::new(
            ArithmeticOp::Minus,
            &end_ty,
            &DataType::Interval(win_unit),
        )?)
    } else {
        None
    };
    let output_ty = sub_win
        .as_ref()
        .map_or_else(|| end_ty.clone(), |(_, ty)| ty.clone());
    let name = call.name.clone();

    Ok((
        body(move |values| {
            let hop_count = positive_step(&name, integer(&values[1]))?;
            let win_count = positive_step(&name, integer(&values[2]))?;
            if nominal_nanos(hop_unit, hop_count) > nominal_nanos(win_unit, win_count) {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("{name}: hop interval must not be greater than window interval"),
                ));
            }
            let (utc_sec, subsec_ns) = temporal_to_utc_ns(&source_ty, &values[0], &zone)?;
            let (aligned_sec, aligned_ns) =
                align_temporal_ns(utc_sec, subsec_ns, hop_unit, hop_count, None, &zone)?;
            let aligned_val = utc_ns_to_value(&base_ty, aligned_sec, aligned_ns, &zone);
            let hop_end_val = add_hop.apply(&aligned_val, &values[1])?;
            if let Some((ref sub_kernel, _)) = sub_win {
                sub_kernel.apply(&hop_end_val, &values[2])
            } else {
                Ok(hop_end_val)
            }
        }),
        output_ty,
    ))
}

/** `hop_start(ts, hop_interval, window_interval [, timezone])` — inclusive lower bound of the earliest hopping window containing `ts`. */
fn hop_start(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    hop_impl(call, args, false)
}

/** `hop_end(ts, hop_interval, window_interval [, timezone])` — exclusive upper bound of the earliest hopping window containing `ts`. */
fn hop_end(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    hop_impl(call, args, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hour_buckets_partition_time_without_midnight_reset() {
        let utc = TimeZone::utc();
        // 48-hour buckets must span two full days rather than resetting every midnight.
        // 2024-01-02 is day 19_724 (even), so 2024-01-02 and 2024-01-03 share one 48h bucket.
        let day1_noon = days_from_civil(2024, 1, 2) * SECONDS_PER_DAY + 12 * 3_600;
        let day2_noon = days_from_civil(2024, 1, 3) * SECONDS_PER_DAY + 12 * 3_600;
        let b1 = align_temporal_ns(day1_noon, 0, IntervalKind::Hour, 48, None, &utc).unwrap();
        let b2 = align_temporal_ns(day2_noon, 0, IntervalKind::Hour, 48, None, &utc).unwrap();
        assert_eq!(b1, b2);
        assert_eq!(b1.0, days_from_civil(2024, 1, 2) * SECONDS_PER_DAY);

        // 5-hour buckets across midnight must not overlap or shorten to 4 hours.
        let t1 = 23 * 3_600; // 1970-01-01 23:00:00 -> bucket [20:00, 01:00 next day)
        let t2 = 24 * 3_600 + 1_800; // 1970-01-02 00:30:00 -> same bucket [20:00, 01:00)
        let t3 = 25 * 3_600; // 1970-01-02 01:00:00 -> next bucket [01:00, 06:00)
        let a1 = align_temporal_ns(t1, 0, IntervalKind::Hour, 5, None, &utc).unwrap();
        let a2 = align_temporal_ns(t2, 0, IntervalKind::Hour, 5, None, &utc).unwrap();
        let a3 = align_temporal_ns(t3, 0, IntervalKind::Hour, 5, None, &utc).unwrap();
        assert_eq!(a1.0, 20 * 3_600);
        assert_eq!(a2.0, 20 * 3_600);
        assert_eq!(a3.0, 25 * 3_600);

        // Divisors of 24 still align to local midnight even in half-hour offset zones (UTC+05:30).
        let kolkata = TimeZone::get("Asia/Kolkata").unwrap();
        // 2024-01-01 07:30:00 +05:30 == 2024-01-01 02:00:00 UTC -> 6h bucket 06:00 +05:30 == 00:30 UTC
        let local_0730_utc = days_from_civil(2024, 1, 1) * SECONDS_PER_DAY + 2 * 3_600;
        let expected_0600_utc = days_from_civil(2024, 1, 1) * SECONDS_PER_DAY + 1_800;
        let aligned =
            align_temporal_ns(local_0730_utc, 0, IntervalKind::Hour, 6, None, &kolkata).unwrap();
        assert_eq!(aligned.0, expected_0600_utc);
    }
}
