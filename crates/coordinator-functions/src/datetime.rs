/*! Native temporal extraction, arithmetic, parsing, and formatting. */

mod arithmetic;
pub(crate) use arithmetic::start_interval_block;
mod extract;
pub(crate) use extract::date_trunc_block;
mod format;
mod parse;
mod windows;

use crate::builtin::{Body, Call, body, standard_scalar};
use crate::signature::check_args;
use crate::{Arity, FunctionRegistry};
use coordinator_types::time::{
    CivilDate, SECONDS_PER_DAY, TimeZone, split_seconds, ticks_per_second,
};
use coordinator_types::{DataType, Error, ErrorCode, Result, Value};

pub(crate) fn register(reg: &mut FunctionRegistry) {
    let date = reg
        .resolve_scalar("to_date", 1)
        .expect("conversion functions precede date aliases");
    reg.add_scalar("date", Arity::Range(1, 2), date);
    reg.add_scalar(
        "time_diff_seconds",
        Arity::Exact(2),
        standard_scalar(time_diff),
    );
    extract::register(reg);
    arithmetic::register(reg);
    windows::register(reg);
    parse::register(reg);
    format::register(reg);
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Parts {
    pub days: i64,
    pub second_of_day: u32,
    pub seconds: i64,
}

pub(crate) fn zone_of(ty: &DataType) -> TimeZone {
    match ty {
        DataType::DateTime(zone) | DataType::DateTime64(_, zone) => {
            TimeZone::or_session(zone.as_ref()).clone()
        }
        _ => TimeZone::utc(),
    }
}

pub(super) fn declared_zone(ty: &DataType) -> Option<TimeZone> {
    match ty {
        DataType::DateTime(zone) | DataType::DateTime64(_, zone) => zone.clone(),
        _ => None,
    }
}

pub(crate) fn optional_zone(call: &Call, args: &[DataType], index: usize) -> Result<TimeZone> {
    if index >= args.len() {
        return Ok(TimeZone::utc());
    }
    if !args[index].is_string_or_fixed_string() {
        return Err(crate::signature::illegal_argument(
            &call.name,
            index,
            &args[index],
        ));
    }
    let Some(Value::String(name)) = call.constant(index) else {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!("time zone of function {} must be constant", call.name),
        ));
    };
    let bytes = if matches!(args[index].base(), DataType::FixedString(_)) {
        let trimmed_len = name
            .iter()
            .rposition(|&b| b != 0)
            .map_or(0, |last| last + 1);
        &name[..trimmed_len]
    } else {
        name.as_ref()
    };
    TimeZone::get(&String::from_utf8_lossy(bytes))
}

pub(super) fn parts(ty: &DataType, value: &Value, zone: &TimeZone) -> Result<Parts> {
    let integer = match value {
        Value::UInt64(value) => *value as i64,
        Value::Int64(value) => *value,
        _ => {
            return Err(Error::internal(
                "temporal value has a non-integer representation",
            ));
        }
    };
    parts_number(ty, integer, zone)
}

pub(crate) fn parts_number(ty: &DataType, integer: i64, zone: &TimeZone) -> Result<Parts> {
    match ty {
        DataType::Date | DataType::Date32 => Ok(Parts {
            days: integer,
            second_of_day: 0,
            seconds: integer.saturating_mul(SECONDS_PER_DAY),
        }),
        DataType::DateTime(_) => {
            let (days, second_of_day) =
                split_seconds(integer.saturating_add(i64::from(zone.offset_at(integer))));
            Ok(Parts {
                days,
                second_of_day,
                seconds: integer,
            })
        }
        DataType::DateTime64(precision, _) => {
            let scale = ticks_per_second(*precision);
            let seconds = integer.div_euclid(scale);
            let (days, second_of_day) =
                split_seconds(seconds.saturating_add(i64::from(zone.offset_at(seconds))));
            Ok(Parts {
                days,
                second_of_day,
                seconds,
            })
        }
        _ => Err(crate::signature::illegal_argument(
            "temporal function",
            0,
            ty,
        )),
    }
}

pub(crate) fn integer(value: &Value) -> i128 {
    match value {
        Value::UInt64(value) => i128::from(*value),
        Value::Int64(value) => i128::from(*value),
        value @ Value::UInt128(_) => {
            value.as_u128().unwrap_or(u128::MAX).min(i128::MAX as u128) as i128
        }
        value @ Value::Int128(_) => value.as_i128().unwrap_or_default(),
        _ => 0,
    }
}

pub(crate) fn civil(parts: &Parts) -> CivilDate {
    CivilDate::from_days(parts.days)
}

fn time_diff(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, ty| ty.is_date_or_date_time())?;
    let types = args[..2].to_vec();
    Ok((
        body(move |values| {
            let seconds = |i: usize| {
                let value = match values[i] {
                    Value::UInt64(value) => value as i64,
                    Value::Int64(value) => value,
                    _ => 0,
                };
                match types[i] {
                    DataType::Date | DataType::Date32 => value.saturating_mul(SECONDS_PER_DAY),
                    DataType::DateTime64(precision, _) => {
                        value.div_euclid(ticks_per_second(precision))
                    }
                    _ => value,
                }
            };
            Ok(Value::Int64(seconds(1).saturating_sub(seconds(0))))
        }),
        DataType::Int64,
    ))
}

#[cfg(test)]
mod tests {
    use coordinator_types::{DataType, ErrorCode, Value};

    use crate::testing::{call, column, constant};

    #[test]
    fn fixed_string_timezone_trims_trailing_nul_padding() {
        // 2024-01-01 00:00:00 UTC in Etc/GMT-5 is 2024-01-01 05:00:00 -> hour 5.
        let ts = || column("DateTime", Value::UInt64(1_704_067_200));
        let fixed_tz = constant(
            "FixedString(12)",
            Value::String(b"Etc/GMT-5\0\0\0".to_vec().into_boxed_slice()),
        );
        let (val, ty) = call("hour", &[ts(), fixed_tz]).unwrap();
        assert_eq!(ty, DataType::UInt8);
        assert_eq!(val, Value::UInt64(5));

        // Embedded NUL inside FixedString remains rejected as an invalid time zone.
        let embedded_nul = constant(
            "FixedString(12)",
            Value::String(b"UTC\0x\0\0\0\0\0\0\0".to_vec().into_boxed_slice()),
        );
        let err = call("hour", &[ts(), embedded_nul]).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UnknownTimezone);

        // Plain String keeps strict rejection of trailing NUL bytes.
        let string_nul = constant(
            "String",
            Value::String(b"UTC\0".to_vec().into_boxed_slice()),
        );
        let err = call("hour", &[ts(), string_nul]).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::UnknownTimezone);
    }
}
