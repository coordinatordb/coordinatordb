/*! Current values, calendar extraction, period starts, zones, and Unix timestamps. */

use std::sync::Arc;

use coordinator_columns::{Column, ColumnBuffer, ColumnView, RowSelection};
use coordinator_types::time::{
    CivilDate, DATE_MAX_DAY, DATE_TIME_MAX_SECONDS, DATE32_MAX_DAY, DATE32_MIN_DAY,
    SECONDS_PER_DAY, TimeZone, days_from_civil, iso_weekday, parse_best_effort, ticks_per_second,
};
use coordinator_types::{DataType, Error, ErrorCode, Result, Value};

use super::{civil, declared_zone, integer, optional_zone, parts, zone_of};
use crate::builtin::{Body, Builtin, Call, body, scalar, standard_scalar};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{check_args, is_native_integer, is_string};

#[derive(Debug, Clone, Copy)]
enum ClockKind {
    Today,
    Yesterday,
    Now,
    Now64,
}

#[derive(Debug)]
struct Clock(ClockKind);

impl Builtin for Clock {
    fn build(&self, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        let zone_index = usize::from(matches!(self.0, ClockKind::Now64) && !args.is_empty());
        let zone = optional_zone(call, args, zone_index)?;
        match self.0 {
            ClockKind::Today | ClockKind::Yesterday => {
                let delta = i64::from(matches!(self.0, ClockKind::Yesterday));
                Ok((
                    Box::new(move |_, ctx| {
                        let seconds = (ctx.now_unix_nanos() / 1_000_000_000) as i64;
                        let days = (seconds + i64::from(zone.offset_at(seconds)))
                            .div_euclid(86_400)
                            - delta;
                        Ok(Value::UInt64(days.clamp(0, i64::from(u16::MAX)) as u64))
                    }),
                    DataType::Date,
                ))
            }
            ClockKind::Now => Ok((
                Box::new(move |_, ctx| {
                    let seconds = (ctx.now_unix_nanos() / 1_000_000_000)
                        .clamp(0, i128::from(DATE_TIME_MAX_SECONDS))
                        as i64;
                    Ok(Value::UInt64(seconds as u64))
                }),
                DataType::DateTime(if args.is_empty() { None } else { Some(zone) }),
            )),
            ClockKind::Now64 => {
                if !args.is_empty() && !is_native_integer(&args[0]) {
                    return Err(crate::signature::illegal_argument(&call.name, 0, &args[0]));
                }
                let scale = if args.is_empty() {
                    3
                } else {
                    integer_constant(call, 0)?
                };
                if !(0..=9).contains(&scale) {
                    return Err(Error::new(
                        ErrorCode::ArgumentOutOfBound,
                        "now64 scale must be between 0 and 9",
                    ));
                }
                let scale = scale as u8;
                Ok((
                    Box::new(move |_, ctx| {
                        let ticks = ctx.now_unix_nanos() / i128::from(ticks_per_second(9 - scale));
                        Ok(Value::Int64(
                            ticks.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64,
                        ))
                    }),
                    DataType::DateTime64(
                        scale,
                        if args.len() > zone_index {
                            Some(zone)
                        } else {
                            None
                        },
                    ),
                ))
            }
        }
    }

    fn deterministic(&self) -> bool {
        false
    }
}

#[derive(Debug)]
struct SessionZone;

impl Builtin for SessionZone {
    fn build(&self, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        time_zone(call, args)
    }

    fn deterministic(&self) -> bool {
        false
    }
}

pub(super) fn register(reg: &mut FunctionRegistry) {
    for name in ["today", "yesterday"] {
        reg.add_scalar(
            name,
            Arity::Range(0, 1),
            scalar(Clock(if name == "today" {
                ClockKind::Today
            } else {
                ClockKind::Yesterday
            })),
        );
    }
    reg.add_scalar("now", Arity::Range(0, 1), scalar(Clock(ClockKind::Now)));
    reg.add_scalar("now64", Arity::Range(0, 2), scalar(Clock(ClockKind::Now64)));

    macro_rules! extract {
        ($name:literal, $build:ident, $kind:expr) => {
            fn $build(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
                extraction(call, args, $kind)
            }
            reg.add_scalar($name, Arity::Range(1, 2), standard_scalar($build));
        };
    }
    extract!("year", year, ExtractKind::Year);
    extract!("quarter", quarter, ExtractKind::Quarter);
    extract!("month", month, ExtractKind::Month);
    extract!("day_of_month", day_of_month, ExtractKind::DayOfMonth);
    reg.add_scalar(
        "day_of_week",
        Arity::Range(1, 3),
        standard_scalar(day_of_week),
    );
    fn day_of_week(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        extraction(call, args, ExtractKind::DayOfWeek)
    }
    extract!("day_of_year", day_of_year, ExtractKind::DayOfYear);
    extract!("hour", hour, ExtractKind::Hour);
    extract!("minute", minute, ExtractKind::Minute);
    extract!("second", second, ExtractKind::Second);
    extract!("to_yyyymm", yyyymm, ExtractKind::YearMonth);
    extract!("to_yyyymmdd", yyyymmdd, ExtractKind::YearMonthDay);
    extract!(
        "to_yyyymmdd_hhmmss",
        yyyymmddhhmmss,
        ExtractKind::YearMonthDayHourMinuteSecond
    );

    macro_rules! start {
        ($name:literal, $build:ident, $kind:expr, $arity:expr) => {
            fn $build(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
                start_of(call, args, $kind)
            }
            reg.add_scalar($name, $arity, standard_scalar($build));
        };
    }
    start!(
        "start_of_day",
        start_day,
        StartKind::Day,
        Arity::Range(1, 2)
    );
    start!(
        "start_of_week",
        start_week,
        StartKind::Week,
        Arity::Range(1, 3)
    );
    start!(
        "start_of_month",
        start_month,
        StartKind::Month,
        Arity::Range(1, 2)
    );
    start!(
        "start_of_quarter",
        start_quarter,
        StartKind::Quarter,
        Arity::Range(1, 2)
    );
    start!(
        "start_of_year",
        start_year,
        StartKind::Year,
        Arity::Range(1, 2)
    );

    let zone = scalar(SessionZone);
    reg.add_scalar("timezone", Arity::Exact(0), zone);
    reg.add_scalar(
        "timezone_offset",
        Arity::Exact(1),
        standard_scalar(time_zone_offset),
    );
    reg.add_scalar(
        "to_timezone",
        Arity::Exact(2),
        standard_scalar(to_time_zone),
    );
    reg.add_scalar(
        "to_unix_timestamp",
        Arity::Range(1, 2),
        standard_scalar(to_unix),
    );
    reg.add_scalar(
        "date_trunc",
        Arity::Range(2, 3),
        standard_scalar(date_trunc),
    );
    reg.add_scalar("date_part", Arity::Range(2, 3), standard_scalar(date_part));
    reg.add_scalar("extract", Arity::Range(2, 3), standard_scalar(date_part));
}

#[derive(Debug, Clone, Copy)]
enum ExtractKind {
    Year,
    Quarter,
    Month,
    DayOfMonth,
    DayOfWeek,
    DayOfYear,
    Hour,
    Minute,
    Second,
    YearMonth,
    YearMonthDay,
    YearMonthDayHourMinuteSecond,
}

fn extraction(call: &Call, args: &[DataType], kind: ExtractKind) -> Result<(Body, DataType)> {
    check_temporal(&call.name, &args[0])?;
    let day_of_week = matches!(kind, ExtractKind::DayOfWeek);
    if day_of_week && args.len() > 1 && args[1] != DataType::UInt8 {
        return Err(crate::signature::illegal_argument(&call.name, 1, &args[1]));
    }
    let zone_index = if day_of_week { 2 } else { 1 };
    let dynamic_zone = day_of_week && args.len() == 3 && call.constant(2).is_none();
    if dynamic_zone && !args[2].is_string_or_fixed_string() {
        return Err(crate::signature::illegal_argument(&call.name, 2, &args[2]));
    }
    let zone = if dynamic_zone {
        TimeZone::utc()
    } else if args.len() > zone_index {
        optional_zone(call, args, zone_index)?
    } else {
        zone_of(&args[0])
    };
    let source = args[0].clone();
    let output = match kind {
        ExtractKind::Year | ExtractKind::DayOfYear => DataType::UInt16,
        ExtractKind::YearMonth | ExtractKind::YearMonthDay => DataType::UInt32,
        ExtractKind::YearMonthDayHourMinuteSecond => DataType::UInt64,
        _ => DataType::UInt8,
    };
    Ok((
        body(move |values| {
            let row_zone = if dynamic_zone {
                TimeZone::get(&String::from_utf8_lossy(
                    values[2].as_bytes().unwrap_or_default(),
                ))?
            } else {
                zone.clone()
            };
            let parts = parts(&source, &values[0], &row_zone)?;
            let date = civil(&parts);
            let year = date.year as i64;
            let month = i64::from(date.month);
            let day = i64::from(date.day);
            let hour = i64::from(parts.second_of_day / 3600);
            let minute = i64::from((parts.second_of_day / 60) % 60);
            let second = i64::from(parts.second_of_day % 60);
            Ok(match kind {
                ExtractKind::Year => Value::UInt64(year as u64),
                ExtractKind::Quarter => Value::UInt64(((month - 1) / 3 + 1) as u64),
                ExtractKind::Month => Value::UInt64(month as u64),
                ExtractKind::DayOfMonth => Value::UInt64(day as u64),
                ExtractKind::DayOfWeek => {
                    let weekday = i64::from(iso_weekday(parts.days));
                    let mode = values.get(1).map_or(0, integer) as u8 % 4;
                    Value::UInt64(match mode {
                        1 => (weekday - 1) as u64,
                        2 => (weekday % 7) as u64,
                        3 => (weekday % 7 + 1) as u64,
                        _ => weekday as u64,
                    })
                }
                ExtractKind::DayOfYear => {
                    Value::UInt64((parts.days - days_from_civil(year, 1, 1) + 1) as u64)
                }
                ExtractKind::Hour => Value::UInt64(hour as u64),
                ExtractKind::Minute => Value::UInt64(minute as u64),
                ExtractKind::Second => Value::UInt64(second as u64),
                ExtractKind::YearMonth => Value::UInt64((year * 100 + month) as u64),
                ExtractKind::YearMonthDay => {
                    Value::UInt64((year * 10000 + month * 100 + day) as u64)
                }
                ExtractKind::YearMonthDayHourMinuteSecond => {
                    let packed = i128::from(year) * 10_000_000_000
                        + i128::from(month) * 100_000_000
                        + i128::from(day) * 1_000_000
                        + i128::from(hour) * 10_000
                        + i128::from(minute) * 100
                        + i128::from(second);
                    Value::UInt64(packed.clamp(0, i128::from(u64::MAX)) as u64)
                }
            })
        }),
        output,
    ))
}

#[derive(Debug, Clone, Copy)]
enum StartKind {
    Day,
    Week,
    Month,
    Quarter,
    Year,
}

fn start_of(call: &Call, args: &[DataType], kind: StartKind) -> Result<(Body, DataType)> {
    check_temporal(&call.name, &args[0])?;
    let zone_index = if matches!(kind, StartKind::Week) {
        2
    } else {
        1
    };
    let zone = if args.len() > zone_index {
        optional_zone(call, args, zone_index)?
    } else {
        zone_of(&args[0])
    };
    let source = args[0].clone();
    let week_mode = if matches!(kind, StartKind::Week) && args.len() > 1 {
        if !is_native_integer(&args[1]) {
            return Err(crate::signature::illegal_argument(&call.name, 1, &args[1]));
        }
        integer_constant(call, 1)?
    } else {
        0
    };
    if !(0..=1).contains(&week_mode) {
        return Err(Error::new(
            ErrorCode::ArgumentOutOfBound,
            "start_of_week mode must be 0 or 1",
        ));
    }
    let output_zone = zone.clone();
    let source_zone = declared_zone(&source);
    Ok((
        body(move |values| {
            let parts = parts(&source, &values[0], &zone)?;
            let date = civil(&parts);
            let days = match kind {
                StartKind::Day => parts.days,
                StartKind::Week => {
                    let weekday = i64::from(iso_weekday(parts.days));
                    parts.days
                        - if week_mode == 1 {
                            weekday - 1
                        } else {
                            weekday % 7
                        }
                }
                StartKind::Month => days_from_civil(date.year as i64, i64::from(date.month), 1),
                StartKind::Quarter => {
                    let month = (i64::from(date.month) - 1) / 3 * 3 + 1;
                    days_from_civil(date.year as i64, month, 1)
                }
                StartKind::Year => days_from_civil(date.year as i64, 1, 1),
            };
            if matches!(kind, StartKind::Day) {
                Ok(Value::UInt64(
                    zone.local_to_utc(days.saturating_mul(86_400))
                        .clamp(0, i64::from(u32::MAX)) as u64,
                ))
            } else {
                Ok(Value::UInt64(days.clamp(0, i64::from(u16::MAX)) as u64))
            }
        }),
        if matches!(kind, StartKind::Day) {
            DataType::DateTime(if args.len() > zone_index {
                Some(output_zone)
            } else {
                source_zone
            })
        } else {
            DataType::Date
        },
    ))
}

fn time_zone(_call: &Call, _args: &[DataType]) -> Result<(Body, DataType)> {
    Ok((body(|_| Ok(Value::string("UTC"))), DataType::String))
}

fn time_zone_offset(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    if args.is_empty() {
        return Ok((
            Box::new(|_, ctx| {
                Ok(Value::Int64(
                    TimeZone::utc()
                        .offset_at((ctx.now_unix_nanos() / 1_000_000_000) as i64)
                        .into(),
                ))
            }),
            DataType::Int32,
        ));
    }
    if is_string(&args[0]) {
        let zone = optional_zone(call, args, 0)?;
        return Ok((
            Box::new(move |_, ctx| {
                Ok(Value::Int64(
                    zone.offset_at((ctx.now_unix_nanos() / 1_000_000_000) as i64)
                        .into(),
                ))
            }),
            DataType::Int32,
        ));
    }
    check_temporal(&call.name, &args[0])?;
    let source = args[0].clone();
    let zone = zone_of(&source);
    Ok((
        body(move |values| {
            Ok(Value::Int64(
                zone.offset_at(parts(&source, &values[0], &zone)?.seconds)
                    .into(),
            ))
        }),
        DataType::Int32,
    ))
}

fn to_time_zone(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_temporal(&call.name, &args[0])?;
    let zone = optional_zone(call, args, 1)?;
    let output = match &args[0] {
        DataType::DateTime(_) => DataType::DateTime(Some(zone)),
        DataType::DateTime64(precision, _) => DataType::DateTime64(*precision, Some(zone)),
        ty => ty.clone(),
    };
    Ok((body(|values| Ok(values[0].clone())), output))
}

fn to_unix(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let zone = optional_zone(call, args, 1)?;
    let source = args[0].clone();
    if is_string(&source) {
        return Ok((
            Box::new(move |values, ctx| {
                let seconds = parse_best_effort(
                    values[0].as_bytes().unwrap_or_default(),
                    &zone,
                    false,
                    (ctx.now_unix_nanos() / 1_000_000_000) as i64,
                )?;
                Ok(Value::UInt64(seconds.clamp(0, i64::from(u32::MAX)) as u64))
            }),
            DataType::UInt32,
        ));
    }
    check_temporal(&call.name, &source)?;
    Ok((
        body(move |values| {
            let seconds = parts(&source, &values[0], &zone)?.seconds;
            Ok(Value::UInt64(seconds.clamp(0, i64::from(u32::MAX)) as u64))
        }),
        DataType::UInt32,
    ))
}

fn integer_constant(call: &Call, index: usize) -> Result<i128> {
    call.constant(index).map(integer).ok_or_else(|| {
        Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "argument {} of function {} must be constant",
                index + 1,
                call.name
            ),
        )
    })
}

fn check_temporal(name: &str, ty: &DataType) -> Result<()> {
    check_args(name, std::slice::from_ref(ty), |_, ty| {
        ty.is_date_or_date_time()
    })
}

/** Trim trailing NUL padding from a `FixedString` payload. */
fn trim_fixed_nul<'a>(bytes: &'a [u8], ty: &DataType) -> &'a [u8] {
    if matches!(ty, DataType::FixedString(_)) {
        let end = bytes
            .iter()
            .rposition(|&b| b != 0)
            .map_or(0, |index| index + 1);
        &bytes[..end]
    } else {
        bytes
    }
}

/** Extract a required constant string argument as UTF-8 text. */
fn constant_unit_text(call: &Call, args: &[DataType], index: usize) -> Result<String> {
    if !args[index].is_string_or_fixed_string() {
        return Err(crate::signature::illegal_argument(
            &call.name,
            index,
            &args[index],
        ));
    }
    let Some(Value::String(raw)) = call.constant(index) else {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "argument {} of function {} must be constant",
                index + 1,
                call.name
            ),
        ));
    };
    let trimmed = trim_fixed_nul(raw, &args[index]);
    Ok(String::from_utf8_lossy(trimmed).into_owned())
}

/** Truncation granularity accepted by `date_trunc`. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TruncUnit {
    Nanosecond,
    Microsecond,
    Millisecond,
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
    Decade,
    Century,
    Millennium,
}

impl TruncUnit {
    /**
     * Parse a case-insensitive `date_trunc` unit name.
     *
     * # Errors
     *
     * `INVALID_ARGUMENT` when `name` is not a recognized truncation unit.
     */
    fn parse(fn_name: &str, name: &str) -> Result<Self> {
        match name.to_ascii_lowercase().as_str() {
            "nanosecond" | "nanoseconds" | "ns" => Ok(Self::Nanosecond),
            "microsecond" | "microseconds" | "us" => Ok(Self::Microsecond),
            "millisecond" | "milliseconds" | "ms" => Ok(Self::Millisecond),
            "second" | "seconds" | "sec" | "secs" | "s" => Ok(Self::Second),
            "minute" | "minutes" | "min" | "mins" | "mi" => Ok(Self::Minute),
            "hour" | "hours" | "hr" | "hrs" | "h" => Ok(Self::Hour),
            "day" | "days" | "d" => Ok(Self::Day),
            "week" | "weeks" | "w" => Ok(Self::Week),
            "month" | "months" | "mon" | "mons" | "m" => Ok(Self::Month),
            "quarter" | "quarters" | "qtr" | "q" => Ok(Self::Quarter),
            "year" | "years" | "yr" | "yrs" | "y" => Ok(Self::Year),
            "decade" | "decades" => Ok(Self::Decade),
            "century" | "centuries" => Ok(Self::Century),
            "millennium" | "millennia" => Ok(Self::Millennium),
            _ => Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("Unknown {fn_name} unit '{name}'"),
            )),
        }
    }

    /** Sub-second decimal precision target, or `None` for whole-second and coarser units. */
    const fn subsecond_precision(self) -> Option<u8> {
        match self {
            Self::Millisecond => Some(3),
            Self::Microsecond => Some(6),
            Self::Nanosecond => Some(9),
            _ => None,
        }
    }

    /** Fixed step in UTC seconds for units that align uniformly against Unix epoch 0. */
    const fn utc_fixed_seconds(self) -> Option<i64> {
        match self {
            Self::Second => Some(1),
            Self::Minute => Some(60),
            Self::Hour => Some(3_600),
            Self::Day => Some(SECONDS_PER_DAY),
            _ => None,
        }
    }
}

/**
 * Truncate a calendar day number to the start of `unit`.
 *
 * Sub-day units and `Day` return `days` unchanged. `Week` starts on ISO Monday;
 * `Century` and `Millennium` follow ISO/PostgreSQL boundaries (`2001-01-01` for 2026).
 */
fn truncate_days(days: i64, unit: TruncUnit) -> i64 {
    match unit {
        TruncUnit::Nanosecond
        | TruncUnit::Microsecond
        | TruncUnit::Millisecond
        | TruncUnit::Second
        | TruncUnit::Minute
        | TruncUnit::Hour
        | TruncUnit::Day => days,
        TruncUnit::Week => days - i64::from(iso_weekday(days) - 1),
        TruncUnit::Month => {
            let date = CivilDate::from_days(days);
            days_from_civil(i64::from(date.year), i64::from(date.month), 1)
        }
        TruncUnit::Quarter => {
            let date = CivilDate::from_days(days);
            let month = (i64::from(date.month) - 1) / 3 * 3 + 1;
            days_from_civil(i64::from(date.year), month, 1)
        }
        TruncUnit::Year => {
            let date = CivilDate::from_days(days);
            days_from_civil(i64::from(date.year), 1, 1)
        }
        TruncUnit::Decade => {
            let date = CivilDate::from_days(days);
            let year = i64::from(date.year).div_euclid(10) * 10;
            days_from_civil(year, 1, 1)
        }
        TruncUnit::Century => {
            let date = CivilDate::from_days(days);
            let year = (i64::from(date.year) - 1).div_euclid(100) * 100 + 1;
            days_from_civil(year, 1, 1)
        }
        TruncUnit::Millennium => {
            let date = CivilDate::from_days(days);
            let year = (i64::from(date.year) - 1).div_euclid(1000) * 1000 + 1;
            days_from_civil(year, 1, 1)
        }
    }
}

/**
 * Truncate decomposed timestamp parts to whole UTC seconds for `unit` in `zone`.
 *
 * For `Minute` and `Hour`, preserves the active DST offset when no transition falls
 * inside the truncated window so fall-back overlaps stay on the same side of the fold.
 */
fn truncate_whole_seconds(parts: &super::Parts, unit: TruncUnit, zone: &TimeZone) -> i64 {
    if zone.is_utc()
        && let Some(step) = unit.utc_fixed_seconds()
    {
        return if step == 1 {
            parts.seconds
        } else {
            parts.seconds.div_euclid(step).saturating_mul(step)
        };
    }
    match unit {
        TruncUnit::Nanosecond
        | TruncUnit::Microsecond
        | TruncUnit::Millisecond
        | TruncUnit::Second => parts.seconds,
        TruncUnit::Minute | TruncUnit::Hour => {
            let step = if unit == TruncUnit::Minute { 60 } else { 3_600 };
            let remainder = i64::from(parts.second_of_day % step);
            let candidate = parts.seconds.saturating_sub(remainder);
            if zone.offset_at(candidate) == zone.offset_at(parts.seconds) {
                candidate
            } else {
                let local_sod = i64::from(parts.second_of_day - (parts.second_of_day % step));
                let local = parts
                    .days
                    .saturating_mul(SECONDS_PER_DAY)
                    .saturating_add(local_sod);
                zone.local_to_utc(local)
            }
        }
        _ => {
            let days = truncate_days(parts.days, unit);
            zone.local_to_utc(days.saturating_mul(SECONDS_PER_DAY))
        }
    }
}

/**
 * Truncate a date or timestamp to the start of a calendar or time unit:
 * `date_trunc(unit, dt[, timezone])`.
 *
 * Preserves the input temporal type (`Date`, `Date32`, `DateTime`, or `DateTime64`).
 * When a third `timezone` argument is provided, truncation runs in that zone and
 * `DateTime`/`DateTime64` outputs carry it as their declared time zone.
 *
 * # Errors
 *
 * * `ILLEGAL_TYPE_OF_ARGUMENT` - when `unit` or `timezone` is not a constant string,
 *   or `dt` is not a date or timestamp.
 * * `INVALID_ARGUMENT` - when `unit` is not a recognized truncation unit.
 * * `UNKNOWN_TIMEZONE` - when `timezone` does not name a valid IANA time zone.
 */
fn date_trunc(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let unit_text = constant_unit_text(call, args, 0)?;
    let unit = TruncUnit::parse(&call.name, &unit_text)?;
    if !args[1].is_date_or_date_time() {
        return Err(crate::signature::illegal_argument(&call.name, 1, &args[1]));
    }
    let has_zone = args.len() > 2;
    let zone = if has_zone {
        optional_zone(call, args, 2)?
    } else {
        zone_of(&args[1])
    };
    let out_tz = if has_zone {
        Some(zone.clone())
    } else {
        declared_zone(&args[1])
    };
    let source = args[1].clone();
    let output = match &source {
        DataType::Date => DataType::Date,
        DataType::Date32 => DataType::Date32,
        DataType::DateTime(_) => DataType::DateTime(out_tz),
        DataType::DateTime64(precision, _) => DataType::DateTime64(*precision, out_tz),
        _ => unreachable!("checked temporal argument"),
    };
    Ok((
        body(move |values| match &source {
            DataType::Date => {
                let parts = parts(&source, &values[1], &zone)?;
                let days = truncate_days(parts.days, unit).clamp(0, DATE_MAX_DAY);
                Ok(Value::UInt64(days as u64))
            }
            DataType::Date32 => {
                let parts = parts(&source, &values[1], &zone)?;
                let days = truncate_days(parts.days, unit).clamp(DATE32_MIN_DAY, DATE32_MAX_DAY);
                Ok(Value::Int64(days))
            }
            DataType::DateTime(_) => {
                let parts = parts(&source, &values[1], &zone)?;
                let utc =
                    truncate_whole_seconds(&parts, unit, &zone).clamp(0, DATE_TIME_MAX_SECONDS);
                Ok(Value::UInt64(utc as u64))
            }
            DataType::DateTime64(precision, _) => {
                let ticks = integer(&values[1]) as i64;
                if let Some(target_precision) = unit.subsecond_precision() {
                    if *precision <= target_precision {
                        return Ok(Value::Int64(ticks));
                    }
                    let step = i128::from(ticks_per_second(*precision - target_precision));
                    let truncated = (i128::from(ticks).div_euclid(step) * step)
                        .clamp(i128::from(i64::MIN), i128::from(i64::MAX))
                        as i64;
                    return Ok(Value::Int64(truncated));
                }
                let parts = parts(&source, &values[1], &zone)?;
                let utc = truncate_whole_seconds(&parts, unit, &zone);
                let scale = i128::from(ticks_per_second(*precision));
                let scaled = (i128::from(utc) * scale)
                    .clamp(i128::from(i64::MIN), i128::from(i64::MAX))
                    as i64;
                Ok(Value::Int64(scaled))
            }
            _ => unreachable!("checked temporal argument"),
        }),
        output,
    ))
}

/**
 * Evaluate `date_trunc` directly over dense UTC `DateTime` and `DateTime64` columns
 * for fixed-step units (`second`, `minute`, `hour`, `day`).
 *
 * # Returns
 *
 * `Ok(Some(column))` when the fast path applies, or `Ok(None)` to fall back to the
 * row-wise kernel.
 */
pub(crate) fn date_trunc_block(
    call: &Call,
    types: &[DataType],
    args: &[Column],
    result: &DataType,
) -> Result<Option<Column>> {
    if !matches!(types.len(), 2 | 3) || args.len() != types.len() {
        return Ok(None);
    }
    if args.iter().any(|column| column.data_type().is_nullable()) || result.is_nullable() {
        return Ok(None);
    }
    let Some(Value::String(raw_unit)) = call.constant(0).or_else(|| args[0].constant_value())
    else {
        return Ok(None);
    };
    let unit_text = String::from_utf8_lossy(trim_fixed_nul(raw_unit, &types[0]));
    let Ok(unit) = TruncUnit::parse(&call.name, &unit_text) else {
        return Ok(None);
    };
    let Some(step_seconds) = unit.utc_fixed_seconds() else {
        return Ok(None);
    };
    let zone = if types.len() == 3 {
        optional_zone(call, types, 2)?
    } else {
        zone_of(&types[1])
    };
    if !zone.is_utc() {
        return Ok(None);
    }
    let Some((buffer, selection)) = args[1].buffer() else {
        return Ok(None);
    };
    let view = buffer.view();
    if view.nulls.is_some() {
        return Ok(None);
    }
    let rows = args[1].len();
    match (&types[1], result, view.values) {
        (DataType::DateTime(_), DataType::DateTime(out_zone), ColumnView::UInt32(seconds)) => {
            let step = step_seconds as u32;
            let truncated: Vec<u32> = if let Some(dense) = selection.contiguous(seconds) {
                match step {
                    1 => dense.to_vec(),
                    60 => dense.iter().map(|&s| s / 60 * 60).collect(),
                    3_600 => dense.iter().map(|&s| s / 3_600 * 3_600).collect(),
                    86_400 => dense.iter().map(|&s| s / 86_400 * 86_400).collect(),
                    _ => unreachable!("fixed UTC units"),
                }
            } else if let RowSelection::Indices(indices) = selection {
                match step {
                    1 => indices.iter().map(|&i| seconds[i as usize]).collect(),
                    60 => indices
                        .iter()
                        .map(|&i| seconds[i as usize] / 60 * 60)
                        .collect(),
                    3_600 => indices
                        .iter()
                        .map(|&i| seconds[i as usize] / 3_600 * 3_600)
                        .collect(),
                    86_400 => indices
                        .iter()
                        .map(|&i| seconds[i as usize] / 86_400 * 86_400)
                        .collect(),
                    _ => unreachable!("fixed UTC units"),
                }
            } else {
                (0..rows)
                    .map(|row| {
                        let s = seconds[selection.source_row(row)];
                        if step == 1 { s } else { s / step * step }
                    })
                    .collect()
            };
            Ok(Some(Column::new(Arc::new(ColumnBuffer::from_datetime(
                truncated,
                out_zone.clone(),
            )))))
        }
        (
            DataType::DateTime64(precision, _),
            DataType::DateTime64(out_precision, _),
            ColumnView::Int64(ticks),
        ) if precision == out_precision => {
            let step = step_seconds * ticks_per_second(*precision);
            let trunc = |t: i64| {
                if step == 1 {
                    t
                } else if t >= 0 {
                    (t / step) * step
                } else {
                    t.div_euclid(step).saturating_mul(step)
                }
            };
            let mut output = ColumnBuffer::new(result);
            output.reserve(rows);
            if let Some(dense) = selection.contiguous(ticks) {
                for &t in dense {
                    output.push_i64(trunc(t))?;
                }
            } else if let RowSelection::Indices(indices) = selection {
                for &i in indices.iter() {
                    output.push_i64(trunc(ticks[i as usize]))?;
                }
            } else {
                for row in 0..rows {
                    output.push_i64(trunc(ticks[selection.source_row(row)]))?;
                }
            }
            Ok(Some(Column::new(Arc::new(output))))
        }
        _ => Ok(None),
    }
}

/** Field selector accepted by `date_part` and `extract`. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DatePartUnit {
    Year,
    IsoYear,
    Quarter,
    Month,
    Week,
    Day,
    Dow,
    IsoDow,
    Doy,
    Hour,
    Minute,
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
    Decade,
    Century,
    Millennium,
    Timezone,
    TimezoneHour,
    TimezoneMinute,
    Epoch,
}

impl DatePartUnit {
    /**
     * Parse a case-insensitive `date_part`/`extract` field name.
     *
     * # Errors
     *
     * `INVALID_ARGUMENT` when `name` is not a recognized temporal field.
     */
    fn parse(fn_name: &str, name: &str) -> Result<Self> {
        match name.to_ascii_lowercase().as_str() {
            "year" | "years" | "y" => Ok(Self::Year),
            "isoyear" | "isoyears" => Ok(Self::IsoYear),
            "quarter" | "quarters" | "q" => Ok(Self::Quarter),
            "month" | "months" | "mon" | "mons" => Ok(Self::Month),
            "week" | "weeks" | "isoweek" => Ok(Self::Week),
            "day" | "days" | "d" | "day_of_month" => Ok(Self::Day),
            "dow" | "dayofweek" | "day_of_week" => Ok(Self::Dow),
            "isodow" => Ok(Self::IsoDow),
            "doy" | "dayofyear" | "day_of_year" => Ok(Self::Doy),
            "hour" | "hours" | "h" => Ok(Self::Hour),
            "minute" | "minutes" | "min" | "mins" | "mi" => Ok(Self::Minute),
            "second" | "seconds" | "sec" | "secs" | "s" => Ok(Self::Second),
            "millisecond" | "milliseconds" | "ms" => Ok(Self::Millisecond),
            "microsecond" | "microseconds" | "us" => Ok(Self::Microsecond),
            "nanosecond" | "nanoseconds" | "ns" => Ok(Self::Nanosecond),
            "decade" | "decades" => Ok(Self::Decade),
            "century" | "centuries" => Ok(Self::Century),
            "millennium" | "millennia" => Ok(Self::Millennium),
            "timezone" => Ok(Self::Timezone),
            "timezone_hour" => Ok(Self::TimezoneHour),
            "timezone_minute" => Ok(Self::TimezoneMinute),
            "epoch" => Ok(Self::Epoch),
            _ => Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("Unknown {fn_name} unit '{name}'"),
            )),
        }
    }

    /** Whether this field is valid on a zone-naive `Time` or `Time64` value. */
    const fn supports_time(self) -> bool {
        matches!(
            self,
            Self::Hour
                | Self::Minute
                | Self::Second
                | Self::Millisecond
                | Self::Microsecond
                | Self::Nanosecond
                | Self::Epoch
        )
    }
}

/** ISO-8601 week-numbering `(year, week)` for day number `days`. */
fn iso_year_week(days: i64) -> (i64, i64) {
    let thursday = days + (4 - i64::from(iso_weekday(days)));
    let year = i64::from(CivilDate::from_days(thursday).year);
    let jan4 = days_from_civil(year, 1, 4);
    let week1 = jan4 - i64::from(iso_weekday(jan4) - 1);
    (year, (thursday - week1) / 7 + 1)
}

/**
 * Extract a named field from a date, timestamp, or time value:
 * `date_part(unit, dt[, timezone])` / `extract(unit, dt[, timezone])`.
 *
 * Returns `Float64` for `'epoch'` and `Int64` for all other fields.
 *
 * # Errors
 *
 * * `ILLEGAL_TYPE_OF_ARGUMENT` - when `unit` or `timezone` is not a constant string,
 *   when `dt` is not temporal, or when a calendar/timezone field is requested on
 *   `Time`/`Time64`.
 * * `INVALID_ARGUMENT` - when `unit` is not a recognized field name.
 * * `UNKNOWN_TIMEZONE` - when `timezone` does not name a valid IANA time zone.
 */
fn date_part(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let unit_text = constant_unit_text(call, args, 0)?;
    let unit = DatePartUnit::parse(&call.name, &unit_text)?;
    let is_time = matches!(args[1], DataType::Time | DataType::Time64(_));
    if is_time {
        if !unit.supports_time() {
            return Err(crate::signature::illegal_argument(&call.name, 1, &args[1]));
        }
    } else if !args[1].is_date_or_date_time() {
        return Err(crate::signature::illegal_argument(&call.name, 1, &args[1]));
    }
    let zone = if args.len() > 2 {
        optional_zone(call, args, 2)?
    } else {
        zone_of(&args[1])
    };
    let source = args[1].clone();
    let output = if unit == DatePartUnit::Epoch {
        DataType::Float64
    } else {
        DataType::Int64
    };
    Ok((
        body(move |values| {
            if is_time {
                let raw = integer(&values[1]) as i64;
                let (whole_seconds, subsec_ns) = match &source {
                    DataType::Time => (raw, 0i64),
                    DataType::Time64(precision) => {
                        let scale = ticks_per_second(*precision);
                        let whole = raw / scale;
                        let frac = (raw % scale) * ticks_per_second(9 - *precision);
                        (whole, frac)
                    }
                    _ => unreachable!("checked time type"),
                };
                let second = whole_seconds % 60;
                return Ok(match unit {
                    DatePartUnit::Hour => Value::Int64(whole_seconds / 3_600),
                    DatePartUnit::Minute => Value::Int64((whole_seconds / 60) % 60),
                    DatePartUnit::Second => Value::Int64(second),
                    DatePartUnit::Millisecond => {
                        Value::Int64(second * 1_000 + subsec_ns / 1_000_000)
                    }
                    DatePartUnit::Microsecond => {
                        Value::Int64(second * 1_000_000 + subsec_ns / 1_000)
                    }
                    DatePartUnit::Nanosecond => Value::Int64(second * 1_000_000_000 + subsec_ns),
                    DatePartUnit::Epoch => {
                        Value::Float64(whole_seconds as f64 + (subsec_ns as f64) / 1e9)
                    }
                    _ => unreachable!("checked time unit"),
                });
            }

            let parts = parts(&source, &values[1], &zone)?;
            let subsec_ns = match &source {
                DataType::DateTime64(precision, _) => {
                    let ticks = integer(&values[1]) as i64;
                    let scale = ticks_per_second(*precision);
                    ticks.rem_euclid(scale) * ticks_per_second(9 - *precision)
                }
                _ => 0,
            };
            let date = civil(&parts);
            let year = i64::from(date.year);
            let month = i64::from(date.month);
            let day = i64::from(date.day);
            let hour = i64::from(parts.second_of_day / 3_600);
            let minute = i64::from((parts.second_of_day / 60) % 60);
            let second = i64::from(parts.second_of_day % 60);

            Ok(match unit {
                DatePartUnit::Year => Value::Int64(year),
                DatePartUnit::IsoYear => Value::Int64(iso_year_week(parts.days).0),
                DatePartUnit::Quarter => Value::Int64((month - 1) / 3 + 1),
                DatePartUnit::Month => Value::Int64(month),
                DatePartUnit::Week => Value::Int64(iso_year_week(parts.days).1),
                DatePartUnit::Day => Value::Int64(day),
                DatePartUnit::Dow => Value::Int64(i64::from(iso_weekday(parts.days) % 7)),
                DatePartUnit::IsoDow => Value::Int64(i64::from(iso_weekday(parts.days))),
                DatePartUnit::Doy => Value::Int64(parts.days - days_from_civil(year, 1, 1) + 1),
                DatePartUnit::Hour => Value::Int64(hour),
                DatePartUnit::Minute => Value::Int64(minute),
                DatePartUnit::Second => Value::Int64(second),
                DatePartUnit::Millisecond => Value::Int64(second * 1_000 + subsec_ns / 1_000_000),
                DatePartUnit::Microsecond => Value::Int64(second * 1_000_000 + subsec_ns / 1_000),
                DatePartUnit::Nanosecond => Value::Int64(second * 1_000_000_000 + subsec_ns),
                DatePartUnit::Decade => Value::Int64(year.div_euclid(10)),
                DatePartUnit::Century => Value::Int64(if year > 0 {
                    (year - 1) / 100 + 1
                } else {
                    year / 100 - 1
                }),
                DatePartUnit::Millennium => Value::Int64(if year > 0 {
                    (year - 1) / 1000 + 1
                } else {
                    year / 1000 - 1
                }),
                DatePartUnit::Timezone => Value::Int64(i64::from(zone.offset_at(parts.seconds))),
                DatePartUnit::TimezoneHour => {
                    Value::Int64(i64::from(zone.offset_at(parts.seconds)) / 3_600)
                }
                DatePartUnit::TimezoneMinute => {
                    Value::Int64((i64::from(zone.offset_at(parts.seconds)) % 3_600) / 60)
                }
                DatePartUnit::Epoch => {
                    Value::Float64(parts.seconds as f64 + (subsec_ns as f64) / 1e9)
                }
            })
        }),
        output,
    ))
}
