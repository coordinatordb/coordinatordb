/*! Current values, calendar extraction, period starts, zones, and Unix timestamps. */

use coordinator_types::time::{
    DATE_TIME_MAX_SECONDS, TimeZone, days_from_civil, iso_weekday, parse_best_effort,
    ticks_per_second,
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
