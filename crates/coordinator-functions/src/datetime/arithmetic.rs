/*! Interval movement and alignment, date differences, and Unix timestamp construction. */

use coordinator_types::time::{TimeZone, days_from_civil, ticks_per_second};
use coordinator_types::{
    ArithKernel, ArithmeticOp, DataType, Error, ErrorCode, IntervalKind, Result, Value,
};

use super::{civil, declared_zone, integer, optional_zone, parts, parts_number, zone_of};
use crate::builtin::{Body, Call, body, standard_scalar};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{check_args, is_native_integer};

pub(super) fn register(reg: &mut FunctionRegistry) {
    macro_rules! movement {
        ($name:literal, $build:ident, $unit:expr, $subtract:expr) => {
            fn $build(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
                move_date(call, args, $unit, $subtract)
            }
            reg.add_scalar($name, Arity::Exact(2), standard_scalar($build));
        };
    }
    movement!("add_days", add_days, IntervalKind::Day, false);
    movement!("add_weeks", add_weeks, IntervalKind::Week, false);
    movement!("add_months", add_months, IntervalKind::Month, false);
    movement!("add_quarters", add_quarters, IntervalKind::Quarter, false);
    movement!("add_years", add_years, IntervalKind::Year, false);
    movement!("subtract_days", subtract_days, IntervalKind::Day, true);
    movement!("subtract_weeks", subtract_weeks, IntervalKind::Week, true);
    movement!(
        "subtract_months",
        subtract_months,
        IntervalKind::Month,
        true
    );
    movement!(
        "subtract_quarters",
        subtract_quarters,
        IntervalKind::Quarter,
        true
    );
    movement!("subtract_years", subtract_years, IntervalKind::Year, true);
    reg.add_scalar(
        "start_of_interval",
        Arity::Range(2, 4),
        standard_scalar(start_interval),
    );
    reg.add_scalar("date_diff", Arity::Range(3, 4), standard_scalar(date_diff));
    reg.add_scalar("age", Arity::Range(3, 4), standard_scalar(age));
    reg.add_scalar(
        "from_unix_timestamp",
        Arity::Range(1, 3),
        standard_scalar(from_unix),
    );
}

fn move_date(
    call: &Call,
    args: &[DataType],
    unit: IntervalKind,
    subtract: bool,
) -> Result<(Body, DataType)> {
    check_args(&call.name, &args[..1], |_, ty| ty.is_date_or_date_time())?;
    let (kernel, output) = ArithKernel::new(
        if subtract {
            ArithmeticOp::Minus
        } else {
            ArithmeticOp::Plus
        },
        &args[0],
        &DataType::Interval(unit),
    )?;
    Ok((
        body(move |values| kernel.apply(&values[0], &values[1])),
        output,
    ))
}

fn start_interval(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let DataType::Interval(unit) = &args[1] else {
        return Err(crate::signature::illegal_argument(&call.name, 1, &args[1]));
    };
    let unit = *unit;
    if is_native_integer(&args[0]) {
        if args.len() > 3 {
            return Err(crate::signature::illegal_argument(&call.name, 3, &args[3]));
        }
        if let Some(origin_ty) = args.get(2)
            && !is_native_integer(origin_ty)
        {
            return Err(crate::signature::illegal_argument(&call.name, 2, origin_ty));
        }
        let output = args[0].clone();
        return Ok((
            body(move |values| {
                let step = numeric_step(integer(&values[1]))?;
                let origin = values.get(2).map_or(0, integer);
                let aligned = align_number(integer(&values[0]), step, origin);
                Ok(match values[0] {
                    Value::UInt64(_) => Value::UInt64(aligned as u64),
                    _ => Value::Int64(aligned as i64),
                })
            }),
            output,
        ));
    }
    check_args(&call.name, &args[..1], |_, ty| ty.is_date_or_date_time())?;
    if matches!(args[0], DataType::Date | DataType::Date32)
        && !matches!(
            unit,
            IntervalKind::Day
                | IntervalKind::Week
                | IntervalKind::Month
                | IntervalKind::Quarter
                | IntervalKind::Year
        )
    {
        return Err(crate::signature::illegal_argument(&call.name, 1, &args[1]));
    }
    let origin = match (args.len(), args.get(2), args.get(3)) {
        (3, Some(ty), _) if ty.is_date_or_date_time() => Some(2),
        (4, Some(ty), _) if ty.is_date_or_date_time() => Some(2),
        (2..=4, ..) => None,
        _ => return Err(Error::internal("arity checked by the registry")),
    };
    if args.len() == 4 && origin != Some(2) {
        return Err(crate::signature::illegal_argument(&call.name, 3, &args[3]));
    }
    if let Some(index) = origin
        && args[index] != args[0]
    {
        return Err(crate::signature::illegal_argument(
            &call.name,
            index,
            &args[index],
        ));
    }
    let zone_index = match (origin, args.len()) {
        (Some(2), 4) => Some(3),
        (None, 3) => Some(2),
        _ => None,
    };
    let source = args[0].clone();
    let zone = match zone_index {
        Some(index) => optional_zone(call, args, index)?,
        None => zone_of(&source),
    };
    let output_zone = zone_index
        .map(|_| zone.clone())
        .or_else(|| declared_zone(&source));
    let calendar_date = origin.is_none()
        && matches!(
            unit,
            IntervalKind::Week | IntervalKind::Month | IntervalKind::Quarter | IntervalKind::Year
        );
    let output = if calendar_date {
        DataType::Date
    } else {
        match &source {
            DataType::DateTime(_) => DataType::DateTime(output_zone),
            DataType::DateTime64(precision, _) if origin.is_some() => {
                DataType::DateTime64(*precision, output_zone)
            }
            DataType::DateTime64(_, _) => match unit {
                IntervalKind::Nanosecond => DataType::DateTime64(9, output_zone),
                IntervalKind::Microsecond => DataType::DateTime64(6, output_zone),
                IntervalKind::Millisecond => DataType::DateTime64(3, output_zone),
                _ => DataType::DateTime(output_zone),
            },
            ty => ty.clone(),
        }
    };
    let round = IntervalRound {
        source,
        unit,
        zone,
        calendar_date,
    };
    let signed = signed_interval_result(&output);
    Ok((
        body(move |values| {
            let count = temporal_step(integer(&values[1]))?;
            let value = integer(&values[0]) as i64;
            let origin = origin.map(|index| integer(&values[index]) as i64);
            let aligned = round.align(value, count, origin)?;
            Ok(if signed {
                Value::Int64(aligned)
            } else {
                Value::UInt64(aligned as u64)
            })
        }),
        output,
    ))
}

fn numeric_step(step: i128) -> Result<i128> {
    if step <= 0 {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "interval step must be positive",
        ));
    }
    Ok(step)
}

fn align_number(value: i128, step: i128, origin: i128) -> i128 {
    (value - origin).div_euclid(step) * step + origin
}

fn temporal_step(count: i128) -> Result<i64> {
    if count <= 0 || count > i128::from(i64::MAX) {
        return Err(Error::new(
            ErrorCode::ArgumentOutOfBound,
            "interval step must be positive",
        ));
    }
    Ok(count as i64)
}

fn signed_interval_result(ty: &DataType) -> bool {
    matches!(ty, DataType::Date32 | DataType::DateTime64(..))
}

struct IntervalRound {
    source: DataType,
    unit: IntervalKind,
    zone: TimeZone,
    calendar_date: bool,
}

impl IntervalRound {
    /** Align a timestamp or date in its native representation. */
    fn align(&self, value: i64, count: i64, origin: Option<i64>) -> Result<i64> {
        let Self {
            source,
            unit,
            zone,
            calendar_date,
        } = self;
        let (unit, calendar_date) = (*unit, *calendar_date);
        if origin.is_some_and(|origin| origin > value) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "start_of_interval origin must not be after its value",
            ));
        }
        // UTC second and minute intervals need neither calendar fields nor a zone conversion.
        if origin.is_none()
            && zone.is_utc()
            && matches!(unit, IntervalKind::Second | IntervalKind::Minute)
        {
            let seconds = match *source {
                DataType::DateTime(_) => value,
                DataType::DateTime64(precision, _) => value.div_euclid(ticks_per_second(precision)),
                _ => unreachable!("subday intervals require a timestamp"),
            };
            return Ok(align_epoch_seconds(seconds, unit, count).clamp(0, i64::from(u32::MAX)));
        }
        let parts = parts_number(source, value, zone)?;
        let origin_parts = origin
            .map(|value| parts_number(source, value, zone))
            .transpose()?;
        let aligned = match *source {
            DataType::Date | DataType::Date32 => {
                let days = align_days(&parts, unit, count, origin_parts.as_ref());
                if matches!(source, DataType::Date) {
                    days.clamp(0, i64::from(u16::MAX))
                } else {
                    days
                }
            }
            _ if calendar_date => {
                align_days(&parts, unit, count, origin_parts.as_ref()).clamp(0, i64::from(u16::MAX))
            }
            DataType::DateTime(_) => {
                let local = align_seconds(&parts, unit, count, zone, origin_parts.as_ref());
                zone.local_to_utc(local).clamp(0, i64::from(u32::MAX))
            }
            DataType::DateTime64(_, _)
                if origin.is_none()
                    && !matches!(
                        unit,
                        IntervalKind::Nanosecond
                            | IntervalKind::Microsecond
                            | IntervalKind::Millisecond
                    ) =>
            {
                let local = align_seconds(&parts, unit, count, zone, origin_parts.as_ref());
                zone.local_to_utc(local).clamp(0, i64::from(u32::MAX))
            }
            DataType::DateTime64(precision, _) => {
                let output_precision = if origin.is_some() {
                    precision
                } else {
                    match unit {
                        IntervalKind::Nanosecond => 9,
                        IntervalKind::Microsecond => 6,
                        IntervalKind::Millisecond => 3,
                        _ => unreachable!("whole-second intervals return DateTime"),
                    }
                };
                let scale = i128::from(ticks_per_second(output_precision));
                let nanos_per_second = i128::from(ticks_per_second(9));
                let nanos_per_tick = i128::from(ticks_per_second(9 - precision));
                let origin_nanos = origin.map(|ticks| i128::from(ticks) * nanos_per_tick);
                let (local, remainder) = if matches!(
                    unit,
                    IntervalKind::Nanosecond
                        | IntervalKind::Microsecond
                        | IntervalKind::Millisecond
                ) {
                    let local = i128::from(value) * nanos_per_tick
                        + i128::from(zone.offset_at(parts.seconds)) * nanos_per_second;
                    let origin_local = origin_nanos.map(|nanos| {
                        let seconds = nanos.div_euclid(nanos_per_second) as i64;
                        nanos + i128::from(zone.offset_at(seconds)) * nanos_per_second
                    });
                    let unit_nanos = match unit {
                        IntervalKind::Nanosecond => 1,
                        IntervalKind::Microsecond => 1_000,
                        _ => 1_000_000,
                    } * i128::from(count);
                    let origin = origin_local.unwrap_or(0);
                    let aligned = (local - origin).div_euclid(unit_nanos) * unit_nanos + origin;
                    (
                        aligned.div_euclid(nanos_per_second),
                        aligned.rem_euclid(nanos_per_second),
                    )
                } else {
                    let local = align_seconds(&parts, unit, count, zone, origin_parts.as_ref());
                    let remainder =
                        origin_nanos.map_or(0, |nanos| nanos.rem_euclid(nanos_per_second));
                    (i128::from(local), remainder)
                };
                let utc = zone.local_to_utc(local as i64);
                let ticks = i128::from(utc) * scale + remainder / (nanos_per_second / scale);
                ticks.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
            }
            _ => return Err(Error::internal("checked temporal source")),
        };
        Ok(aligned)
    }
}

/** Evaluate a constant interval directly over native date and timestamp columns. */
pub(crate) fn start_interval_block(
    call: &Call,
    types: &[DataType],
    args: &[coordinator_columns::Column],
    result: &DataType,
) -> Result<Option<coordinator_columns::Column>> {
    use coordinator_columns::{Column, ColumnBuffer};
    let source = &types[0];
    let (DataType::Interval(unit), Some(step)) = (
        &types[1],
        call.constant(1).or_else(|| args[1].constant_value()),
    ) else {
        return Ok(None);
    };
    if is_native_integer(source) {
        if types.get(2).is_some_and(|ty| !is_native_integer(ty)) {
            return Ok(None);
        }
        let step = numeric_step(integer(step));
        let signed = |ty: &DataType| {
            matches!(
                ty,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            )
        };
        let integer = |column: &Column, ty: &DataType, row| {
            if signed(ty) {
                i128::from(column.as_i64(row).expect("signed interval argument"))
            } else {
                i128::from(column.as_u64(row).expect("unsigned interval argument"))
            }
        };
        let mut output = ColumnBuffer::new(result);
        output.reserve(args[0].len());
        for row in 0..args[0].len() {
            if args.iter().any(|arg| arg.is_null(row)) {
                output.push_default();
                continue;
            }
            let origin = args
                .get(2)
                .map_or(0, |column| integer(column, &types[2], row));
            let aligned = align_number(
                integer(&args[0], source, row),
                *step.as_ref().map_err(Clone::clone)?,
                origin,
            );
            if signed(source) {
                output.push_i64(aligned as i64)?;
            } else {
                output.push_u64(aligned as u64)?;
            }
        }
        return Ok(Some(Column::new(std::sync::Arc::new(output))));
    }
    if !source.is_date_or_date_time() {
        return Ok(None);
    }
    let origin = (args.len() >= 3 && types[2].is_date_or_date_time()).then_some(2);
    let zone_index = match (origin, args.len()) {
        (Some(_), 4) => Some(3),
        (None, 3) => Some(2),
        _ => None,
    };
    let zone = match zone_index {
        Some(index) => optional_zone(call, types, index)?,
        None => zone_of(source),
    };
    let round = IntervalRound {
        source: source.clone(),
        unit: *unit,
        zone,
        calendar_date: origin.is_none()
            && matches!(
                unit,
                IntervalKind::Week
                    | IntervalKind::Month
                    | IntervalKind::Quarter
                    | IntervalKind::Year
            ),
    };
    let count = temporal_step(integer(step));
    let signed = signed_interval_result(result.remove_nullable());
    let physical = |column: &Column, row| {
        column
            .as_i64(row)
            .or_else(|| column.as_u64(row).map(|v| v as i64))
            .expect("temporal argument is stored as an integer")
    };
    // An hour interval starts at midnight. When its width divides a UTC day,
    // rounding from the epoch yields the same boundary for every timestamp.
    let epoch_unit_seconds = match unit {
        IntervalKind::Second => Some(1),
        IntervalKind::Minute => Some(60),
        IntervalKind::Hour if count.as_ref().is_ok_and(|hours| 24 % hours == 0) => Some(3600),
        _ => None,
    };
    if args.len() == 2
        && !args[0].is_empty()
        && !step.is_null()
        && matches!(source, DataType::DateTime(_))
        && let DataType::DateTime(zone) = result
        && round.zone.is_utc()
        && let Some(unit_seconds) = epoch_unit_seconds
        && let Some((buffer, selection)) = args[0].buffer()
        && let coordinator_columns::ColumnView::UInt32(seconds) = buffer.view().values
        && buffer.view().nulls.is_none()
    {
        // A positive step wider than the timestamp domain aligns every row to the epoch.
        let width = (count? as u64).saturating_mul(unit_seconds);
        let aligned = if let Ok(step) = u32::try_from(width) {
            // The reciprocal is shared by the block. Its rounded-down quotient
            // can be one short, so correct the boundary before returning it.
            let reciprocal = (1u64 << 32) / u64::from(step);
            let floor = |&second: &u32| {
                let quotient = ((u64::from(second) * reciprocal) >> 32) as u32;
                let boundary = quotient * step;
                if second - boundary >= step {
                    boundary + step
                } else {
                    boundary
                }
            };
            if let Some(seconds) = selection.contiguous(seconds) {
                match step {
                    60 => seconds.iter().map(|s| s / 60 * 60).collect(),
                    3600 => seconds.iter().map(|s| s / 3600 * 3600).collect(),
                    86400 => seconds.iter().map(|s| s / 86400 * 86400).collect(),
                    step if step.is_power_of_two() => {
                        seconds.iter().map(|s| s & !(step - 1)).collect()
                    }
                    _ => seconds.iter().map(floor).collect(),
                }
            } else if let coordinator_columns::RowSelection::Indices(indices) = selection {
                match step {
                    60 => indices
                        .iter()
                        .map(|&i| seconds[i as usize] / 60 * 60)
                        .collect(),
                    3600 => indices
                        .iter()
                        .map(|&i| seconds[i as usize] / 3600 * 3600)
                        .collect(),
                    86400 => indices
                        .iter()
                        .map(|&i| seconds[i as usize] / 86400 * 86400)
                        .collect(),
                    step if step.is_power_of_two() => indices
                        .iter()
                        .map(|&i| seconds[i as usize] & !(step - 1))
                        .collect(),
                    _ => indices
                        .iter()
                        .map(|&i| floor(&seconds[i as usize]))
                        .collect(),
                }
            } else {
                (0..args[0].len())
                    .map(|row| floor(&seconds[selection.source_row(row)]))
                    .collect()
            }
        } else {
            vec![0; args[0].len()]
        };
        return Ok(Some(Column::new(std::sync::Arc::new(
            ColumnBuffer::from_datetime(aligned, zone.clone()),
        ))));
    }
    let mut output = ColumnBuffer::new(result);
    output.reserve(args[0].len());
    for row in 0..args[0].len() {
        if args.iter().any(|arg| arg.is_null(row)) {
            output.push_default();
            continue;
        }
        let aligned = round.align(
            physical(&args[0], row),
            *count.as_ref().map_err(Clone::clone)?,
            origin.map(|index| physical(&args[index], row)),
        )?;
        if signed {
            output.push_i64(aligned)?;
        } else {
            output.push_u64(aligned as u64)?;
        }
    }
    Ok(Some(Column::new(std::sync::Arc::new(output))))
}

fn align_days(
    parts: &super::Parts,
    unit: IntervalKind,
    count: i64,
    origin: Option<&super::Parts>,
) -> i64 {
    let origin_days = i128::from(
        origin.map_or(if unit == IntervalKind::Week { 4 } else { 0 }, |parts| {
            parts.days
        }),
    );
    match unit {
        IntervalKind::Day | IntervalKind::Week => {
            let step = if unit == IntervalKind::Week {
                i128::from(count) * 7
            } else {
                i128::from(count)
            };
            let aligned = (i128::from(parts.days) - origin_days)
                .div_euclid(step)
                .saturating_mul(step)
                .saturating_add(origin_days);
            aligned.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
        }
        IntervalKind::Month | IntervalKind::Quarter | IntervalKind::Year => {
            let date = civil(parts);
            let months = match unit {
                IntervalKind::Month => i128::from(count),
                IntervalKind::Quarter => i128::from(count) * 3,
                _ => i128::from(count) * 12,
            };
            let index = i128::from(date.year) * 12 + i128::from(date.month) - 1;
            let origin_index = origin.map_or(
                if unit == IntervalKind::Year {
                    0i128
                } else {
                    1900 * 12
                },
                |parts| {
                    let date = civil(parts);
                    i128::from(date.year) * 12 + i128::from(date.month) - 1
                },
            );
            let aligned = (index - origin_index)
                .div_euclid(months)
                .saturating_mul(months)
                .saturating_add(origin_index);
            let year = aligned.div_euclid(12).clamp(-1_000_000_000, 1_000_000_000) as i64;
            let month = aligned.rem_euclid(12) as i64 + 1;
            let day = i64::from(origin.map_or(1, |parts| civil(parts).day))
                .min(days_in_month(year, month));
            days_from_civil(year, month, day)
        }
        _ => unreachable!("subday intervals require DateTime input"),
    }
}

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

fn align_seconds(
    parts: &super::Parts,
    unit: IntervalKind,
    count: i64,
    zone: &TimeZone,
    origin: Option<&super::Parts>,
) -> i64 {
    let local = i128::from(parts.seconds) + i128::from(zone.offset_at(parts.seconds));
    let origin_local = origin.map_or(0i128, |parts| {
        i128::from(parts.seconds) + i128::from(zone.offset_at(parts.seconds))
    });
    let aligned = match unit {
        IntervalKind::Second | IntervalKind::Minute if origin.is_none() => {
            return align_epoch_seconds(
                local.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64,
                unit,
                count,
            );
        }
        IntervalKind::Hour if origin.is_none() => {
            let day = i128::from(parts.days) * 86_400;
            let step = i128::from(count) * 3600;
            (local - day)
                .div_euclid(step)
                .saturating_mul(step)
                .saturating_add(day)
        }
        IntervalKind::Second | IntervalKind::Minute | IntervalKind::Hour => {
            let seconds = match unit {
                IntervalKind::Second => i128::from(count),
                IntervalKind::Minute => i128::from(count) * 60,
                _ => i128::from(count) * 3600,
            };
            (local - origin_local)
                .div_euclid(seconds)
                .saturating_mul(seconds)
                .saturating_add(origin_local)
        }
        _ => i128::from(align_days(parts, unit, count, origin))
            .saturating_mul(86_400)
            .saturating_add(origin.map_or(0, |parts| i128::from(parts.second_of_day))),
    };
    aligned.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
}

fn align_epoch_seconds(seconds: i64, unit: IntervalKind, count: i64) -> i64 {
    let step = if unit == IntervalKind::Second {
        i128::from(count)
    } else {
        i128::from(count) * 60
    };
    let aligned = i128::from(seconds).div_euclid(step).saturating_mul(step);
    aligned.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
}

fn date_diff(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    difference(call, args, false)
}

fn age(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    difference(call, args, true)
}

fn difference(call: &Call, args: &[DataType], age: bool) -> Result<(Body, DataType)> {
    if !args[0].is_string_or_fixed_string()
        || !args[1].is_date_or_date_time()
        || !args[2].is_date_or_date_time()
    {
        return Err(crate::signature::illegal_argument(&call.name, 0, &args[0]));
    }
    let constant_unit = match call.constant(0) {
        Some(Value::String(unit)) => Some(parse_unit(&String::from_utf8_lossy(unit))?),
        _ => None,
    };
    let start = args[1].clone();
    let end = args[2].clone();
    let zone = if args.len() > 3 {
        optional_zone(call, args, 3)?
    } else {
        declared_zone(&start)
            .or_else(|| declared_zone(&end))
            .unwrap_or_else(TimeZone::utc)
    };
    Ok((
        body(move |values| {
            let unit = match constant_unit {
                Some(unit) => unit,
                None => parse_unit(&String::from_utf8_lossy(
                    values[0].as_bytes().unwrap_or_default(),
                ))?,
            };
            let a = parts(&start, &values[1], &zone)?;
            let b = parts(&end, &values[2], &zone)?;
            let start_ns = timestamp_nanos(&start, &values[1], &a);
            let end_ns = timestamp_nanos(&end, &values[2], &b);
            let start_sub = subsec_nanos(&start, &values[1]);
            let end_sub = subsec_nanos(&end, &values[2]);
            let diff = compute_difference(&a, &b, start_ns, end_ns, start_sub, end_sub, unit, age);
            Ok(Value::Int64(diff))
        }),
        DataType::Int64,
    ))
}

/**
 * Compute either `date_diff` (`age = false`, calendar/clock boundary crossings) or
 * `age` (`age = true`, completed full units with nanosecond precision) between `start` and `end`.
 */
#[allow(clippy::too_many_arguments)]
fn compute_difference(
    start: &super::Parts,
    end: &super::Parts,
    start_ns: i128,
    end_ns: i128,
    start_subsec_ns: i64,
    end_subsec_ns: i64,
    unit: IntervalKind,
    age: bool,
) -> i64 {
    if age {
        return match unit {
            IntervalKind::Nanosecond
            | IntervalKind::Microsecond
            | IntervalKind::Millisecond
            | IntervalKind::Second
            | IntervalKind::Minute
            | IntervalKind::Hour => {
                let scale: i128 = match unit {
                    IntervalKind::Nanosecond => 1,
                    IntervalKind::Microsecond => 1_000,
                    IntervalKind::Millisecond => 1_000_000,
                    IntervalKind::Second => 1_000_000_000,
                    IntervalKind::Minute => 60 * 1_000_000_000,
                    IntervalKind::Hour => 3_600 * 1_000_000_000,
                    _ => unreachable!(),
                };
                ((end_ns - start_ns) / scale) as i64
            }
            IntervalKind::Day | IntervalKind::Week => {
                let raw_days = (i128::from(end.days) - i128::from(start.days)) as i64;
                let start_tod = (start.second_of_day, start_subsec_ns);
                let end_tod = (end.second_of_day, end_subsec_ns);
                let completed_days = if raw_days > 0 && end_tod < start_tod {
                    raw_days - 1
                } else if raw_days < 0 && end_tod > start_tod {
                    raw_days + 1
                } else {
                    raw_days
                };
                if unit == IntervalKind::Week {
                    completed_days / 7
                } else {
                    completed_days
                }
            }
            IntervalKind::Month | IntervalKind::Quarter | IntervalKind::Year => {
                let a = civil(start);
                let b = civil(end);
                let raw_months = (i64::from(b.year) - i64::from(a.year)) * 12 + i64::from(b.month)
                    - i64::from(a.month);
                let start_dom = (a.day, start.second_of_day, start_subsec_ns);
                let end_dom = (b.day, end.second_of_day, end_subsec_ns);
                let completed_months = if raw_months > 0 && end_dom < start_dom {
                    raw_months - 1
                } else if raw_months < 0 && end_dom > start_dom {
                    raw_months + 1
                } else {
                    raw_months
                };
                match unit {
                    IntervalKind::Month => completed_months,
                    IntervalKind::Quarter => completed_months / 3,
                    IntervalKind::Year => completed_months / 12,
                    _ => unreachable!(),
                }
            }
        };
    }

    match unit {
        IntervalKind::Nanosecond | IntervalKind::Microsecond | IntervalKind::Millisecond => {
            let scale: i128 = match unit {
                IntervalKind::Nanosecond => 1,
                IntervalKind::Microsecond => 1_000,
                IntervalKind::Millisecond => 1_000_000,
                _ => unreachable!(),
            };
            (end_ns.div_euclid(scale) - start_ns.div_euclid(scale)) as i64
        }
        IntervalKind::Second => (i128::from(end.seconds) - i128::from(start.seconds)) as i64,
        IntervalKind::Minute | IntervalKind::Hour => {
            let scale: i128 = if unit == IntervalKind::Minute {
                60
            } else {
                3_600
            };
            let start_local = i128::from(start.days) * 86_400 + i128::from(start.second_of_day);
            let end_local = i128::from(end.days) * 86_400 + i128::from(end.second_of_day);
            (end_local.div_euclid(scale) - start_local.div_euclid(scale)) as i64
        }
        IntervalKind::Day => (i128::from(end.days) - i128::from(start.days)) as i64,
        IntervalKind::Week => {
            ((i128::from(end.days) - 4).div_euclid(7) - (i128::from(start.days) - 4).div_euclid(7))
                as i64
        }
        IntervalKind::Month => {
            let a = civil(start);
            let b = civil(end);
            (i64::from(b.year) - i64::from(a.year)) * 12 + i64::from(b.month) - i64::from(a.month)
        }
        IntervalKind::Quarter => {
            let a = civil(start);
            let b = civil(end);
            (i64::from(b.year) * 4 + (i64::from(b.month) - 1) / 3)
                - (i64::from(a.year) * 4 + (i64::from(a.month) - 1) / 3)
        }
        IntervalKind::Year => {
            let a = civil(start);
            let b = civil(end);
            i64::from(b.year) - i64::from(a.year)
        }
    }
}

/** Exact timestamp in nanoseconds, converting Date/Date32 via their UTC seconds. */
fn timestamp_nanos(ty: &DataType, value: &Value, parts: &super::Parts) -> i128 {
    match ty {
        DataType::DateTime64(precision, _) => {
            integer(value) * i128::from(ticks_per_second(9 - *precision))
        }
        _ => i128::from(parts.seconds) * 1_000_000_000,
    }
}

/** Sub-second nanoseconds in `0..1_000_000_000` for `DateTime64` values, or `0` otherwise. */
fn subsec_nanos(ty: &DataType, value: &Value) -> i64 {
    match ty {
        DataType::DateTime64(precision, _) => {
            let ticks = integer(value);
            let scale = i128::from(ticks_per_second(*precision));
            (ticks.rem_euclid(scale) * i128::from(ticks_per_second(9 - *precision))) as i64
        }
        _ => 0,
    }
}

fn parse_unit(text: &str) -> Result<IntervalKind> {
    let unit = match text.to_ascii_lowercase().as_str() {
        "nanosecond" | "nanoseconds" | "ns" => IntervalKind::Nanosecond,
        "microsecond" | "microseconds" | "us" | "u" => IntervalKind::Microsecond,
        "millisecond" | "milliseconds" | "ms" => IntervalKind::Millisecond,
        "second" | "seconds" | "ss" | "s" => IntervalKind::Second,
        "minute" | "minutes" | "mi" | "n" => IntervalKind::Minute,
        "hour" | "hours" | "hh" | "h" => IntervalKind::Hour,
        "day" | "days" | "dd" | "d" => IntervalKind::Day,
        "week" | "weeks" | "wk" | "ww" => IntervalKind::Week,
        "month" | "months" | "mm" | "m" => IntervalKind::Month,
        "quarter" | "quarters" | "qq" | "q" => IntervalKind::Quarter,
        "year" | "years" | "yyyy" | "yy" => IntervalKind::Year,
        _ => {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("unknown date difference unit {text}"),
            ));
        }
    };
    Ok(unit)
}

fn from_unix(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let integer_source = is_native_integer(&args[0]);
    if args.len() == 1 {
        check_args(&call.name, &args[..1], |_, ty| is_native_integer(ty))?;
    } else {
        check_args(&call.name, &args[..1], |_, ty| {
            is_native_integer(ty) || ty.is_date_or_date_time()
        })?;
        if !args[1].is_string_or_fixed_string() {
            return Err(crate::signature::illegal_argument(&call.name, 1, &args[1]));
        }
    }
    let dynamic_zone = args.len() > 2 && call.constant(2).is_none();
    if dynamic_zone && !args[2].is_string_or_fixed_string() {
        return Err(crate::signature::illegal_argument(&call.name, 2, &args[2]));
    }
    let source = if integer_source {
        DataType::DateTime(None)
    } else {
        args[0].clone()
    };
    let zone = if dynamic_zone {
        TimeZone::utc()
    } else if args.len() > 2 {
        optional_zone(call, args, 2)?
    } else {
        zone_of(&source)
    };
    Ok((
        body(move |values| {
            let seconds = integer(&values[0]).clamp(0, i128::from(u32::MAX)) as u64;
            if values.len() == 1 {
                return Ok(Value::UInt64(seconds));
            }
            let value = if integer_source {
                Value::UInt64(seconds)
            } else {
                values[0].clone()
            };
            let row_zone = if dynamic_zone {
                TimeZone::get(&String::from_utf8_lossy(
                    values[2].as_bytes().unwrap_or_default(),
                ))?
            } else {
                zone.clone()
            };
            let text = super::format::write_temporal(
                &source,
                &value,
                values[1].as_bytes().unwrap_or_default(),
                &row_zone,
            )?;
            Ok(Value::String(text.into_boxed_slice()))
        }),
        if args.len() == 1 {
            DataType::DateTime(None)
        } else {
            DataType::String
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_of_interval_in_non_utc_zone_does_not_double_apply_offset() {
        let moscow = TimeZone::get("Etc/GMT-3").unwrap();
        // 2024-01-01 09:05:30 UTC == 2024-01-01 12:05:30 +03:00
        let ts = 1_704_099_930i64;
        let round = IntervalRound {
            source: DataType::DateTime(Some(moscow.clone())),
            unit: IntervalKind::Minute,
            zone: moscow,
            calendar_date: false,
        };
        assert_eq!(round.align(ts, 1, None).unwrap(), 1_704_099_900);
    }

    #[test]
    fn date_diff_subsecond_converts_date_days_to_nanoseconds() {
        let utc = TimeZone::utc();
        let d1 = Value::UInt64(19_723); // 2024-01-01
        let d2 = Value::UInt64(19_724); // 2024-01-02
        let p1 = parts(&DataType::Date, &d1, &utc).unwrap();
        let p2 = parts(&DataType::Date, &d2, &utc).unwrap();
        let diff_ms = ((timestamp_nanos(&DataType::Date, &d2, &p2)
            - timestamp_nanos(&DataType::Date, &d1, &p1))
            / 1_000_000) as i64;
        assert_eq!(diff_ms, 86_400_000);
    }

    #[test]
    fn date_diff_counts_calendar_and_clock_boundaries_and_age_counts_completed_units() {
        let utc = TimeZone::utc();
        let eval = |ty: &DataType, a: Value, b: Value, unit: IntervalKind, age: bool| {
            let pa = parts(ty, &a, &utc).unwrap();
            let pb = parts(ty, &b, &utc).unwrap();
            compute_difference(
                &pa,
                &pb,
                timestamp_nanos(ty, &a, &pa),
                timestamp_nanos(ty, &b, &pb),
                subsec_nanos(ty, &a),
                subsec_nanos(ty, &b),
                unit,
                age,
            )
        };
        let date_val = |y: i64, m: i64, d: i64| Value::UInt64(days_from_civil(y, m, d) as u64);
        let dt_val = |y: i64, m: i64, d: i64, h: i64, min: i64, s: i64| {
            Value::UInt64((days_from_civil(y, m, d) * 86_400 + h * 3_600 + min * 60 + s) as u64)
        };

        // `date_diff` counts calendar boundaries crossed (year, quarter, hour, minute).
        assert_eq!(
            eval(
                &DataType::Date,
                date_val(2021, 12, 29),
                date_val(2022, 1, 1),
                IntervalKind::Year,
                false
            ),
            1
        );
        assert_eq!(
            eval(
                &DataType::Date,
                date_val(2024, 3, 31),
                date_val(2024, 4, 1),
                IntervalKind::Quarter,
                false
            ),
            1
        );
        assert_eq!(
            eval(
                &DataType::DateTime(None),
                dt_val(2024, 1, 1, 0, 59, 59),
                dt_val(2024, 1, 1, 1, 0, 0),
                IntervalKind::Hour,
                false
            ),
            1
        );
        assert_eq!(
            eval(
                &DataType::DateTime(None),
                dt_val(2024, 1, 1, 0, 0, 59),
                dt_val(2024, 1, 1, 0, 1, 0),
                IntervalKind::Minute,
                false
            ),
            1
        );

        // `age` counts completed full units without double-subtracting partial remainders.
        assert_eq!(
            eval(
                &DataType::Date,
                date_val(2023, 6, 15),
                date_val(2025, 5, 20),
                IntervalKind::Year,
                true
            ),
            1
        );
        assert_eq!(
            eval(
                &DataType::Date,
                date_val(2025, 5, 20),
                date_val(2023, 6, 15),
                IntervalKind::Year,
                true
            ),
            -1
        );
        assert_eq!(
            eval(
                &DataType::Date,
                date_val(2024, 1, 20),
                date_val(2024, 5, 10),
                IntervalKind::Quarter,
                true
            ),
            1
        );
        assert_eq!(
            eval(
                &DataType::DateTime(None),
                dt_val(2024, 1, 1, 12, 0, 0),
                dt_val(2024, 1, 10, 8, 0, 0),
                IntervalKind::Week,
                true
            ),
            1
        );
        // Sub-second precision for `age('second', ...)` vs boundary crossing for `date_diff`.
        let dt64 = DataType::DateTime64(3, None);
        assert_eq!(
            eval(
                &dt64,
                Value::Int64(900),
                Value::Int64(1_100),
                IntervalKind::Second,
                true
            ),
            0
        );
        assert_eq!(
            eval(
                &dt64,
                Value::Int64(900),
                Value::Int64(1_100),
                IntervalKind::Second,
                false
            ),
            1
        );
    }
}
