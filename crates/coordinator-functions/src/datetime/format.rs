/*! Date/time pattern formatting. */

use coordinator_types::time::{CivilDate, TimeZone, days_from_civil, iso_weekday};
use coordinator_types::{DataType, Error, ErrorCode, Result, Value};

use super::{civil, optional_zone, parts, zone_of};
use crate::builtin::{Body, Call, body, standard_scalar};
use crate::registry::{Arity, FunctionRegistry};

pub(super) fn register(reg: &mut FunctionRegistry) {
    reg.add_scalar(
        "format_datetime",
        Arity::Range(2, 3),
        standard_scalar(format_date_time),
    );
}

fn format_date_time(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    if !args[0].is_date_or_date_time() {
        return Err(crate::signature::illegal_argument(&call.name, 0, &args[0]));
    }
    if !args[1].is_string_or_fixed_string() {
        return Err(crate::signature::illegal_argument(&call.name, 1, &args[1]));
    }
    let pattern_fixed = matches!(args[1], DataType::FixedString(_));
    let dynamic_zone = args.len() == 3 && call.constant(2).is_none();
    if dynamic_zone && !args[2].is_string_or_fixed_string() {
        return Err(crate::signature::illegal_argument(&call.name, 2, &args[2]));
    }
    let zone_fixed = args
        .get(2)
        .is_some_and(|ty| matches!(ty, DataType::FixedString(_)));
    let source = args[0].clone();
    let zone = if dynamic_zone {
        TimeZone::utc()
    } else if args.len() == 3 {
        optional_zone(call, args, 2)?
    } else {
        zone_of(&source)
    };
    Ok((
        body(move |values| {
            let pattern = trim_fixed_nul(values[1].as_bytes().unwrap_or_default(), pattern_fixed);
            let row_zone = if dynamic_zone {
                let raw_zone = trim_fixed_nul(values[2].as_bytes().unwrap_or_default(), zone_fixed);
                TimeZone::get(&String::from_utf8_lossy(raw_zone))?
            } else {
                zone.clone()
            };
            Ok(Value::String(
                write_temporal(&source, &values[0], pattern, &row_zone)?.into_boxed_slice(),
            ))
        }),
        DataType::String,
    ))
}

fn trim_fixed_nul(bytes: &[u8], is_fixed: bool) -> &[u8] {
    if is_fixed {
        let end = bytes
            .iter()
            .rposition(|&b| b != 0)
            .map_or(0, |index| index + 1);
        &bytes[..end]
    } else {
        bytes
    }
}

/** Format one temporal value with its source precision and the selected timezone. */
pub(super) fn write_temporal(
    source: &DataType,
    value: &Value,
    pattern: &[u8],
    zone: &TimeZone,
) -> Result<Vec<u8>> {
    let parts = parts(source, value, zone)?;
    let date = civil(&parts);
    let fraction = match source {
        DataType::DateTime64(precision, _) => {
            let ticks = super::integer(value) as i64;
            let scale = coordinator_types::time::ticks_per_second(*precision);
            ticks.rem_euclid(scale) * coordinator_types::time::ticks_per_second(9 - *precision)
        }
        _ => 0,
    } as u32;
    format(
        pattern,
        date,
        parts.second_of_day,
        parts.seconds,
        fraction,
        zone,
    )
}

fn format(
    pattern: &[u8],
    date: CivilDate,
    second_of_day: u32,
    seconds: i64,
    fraction: u32,
    zone: &TimeZone,
) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    let hour = second_of_day / 3600;
    let minute = second_of_day / 60 % 60;
    let second = second_of_day % 60;
    let weekday = iso_weekday(date.to_days());
    let (iso_year, iso_week) = iso_year_week(date);
    let mut index = 0;
    while index < pattern.len() {
        if pattern[index] != b'%' {
            out.push(pattern[index]);
            index += 1;
            continue;
        }
        index += 1;
        if index == pattern.len() {
            out.push(b'%');
            break;
        }
        if pattern[index] == b':' && index + 1 < pattern.len() && pattern[index + 1] == b'z' {
            offset(&mut out, zone.offset_at(seconds), true);
            index += 2;
            continue;
        }
        match pattern[index] {
            b'a' => text(&mut out, WEEKDAYS_SHORT[(weekday - 1) as usize]),
            b'b' => text(&mut out, MONTHS_SHORT[(date.month - 1) as usize]),
            b'c' | b'm' => number(&mut out, i64::from(date.month), 2),
            b'C' => number(&mut out, i64::from(date.year) / 100, 2),
            b'd' => number(&mut out, i64::from(date.day), 2),
            b'D' => {
                number(&mut out, i64::from(date.month), 2);
                out.push(b'/');
                number(&mut out, i64::from(date.day), 2);
                out.push(b'/');
                number(&mut out, (i64::from(date.year)).rem_euclid(100), 2);
            }
            b'e' => number(&mut out, i64::from(date.day), 1),
            b'f' => number(&mut out, i64::from(fraction / 1000), 6),
            b'F' => {
                signed_year(&mut out, date.year);
                out.push(b'-');
                number(&mut out, i64::from(date.month), 2);
                out.push(b'-');
                number(&mut out, i64::from(date.day), 2);
            }
            b'g' => number(&mut out, iso_year.rem_euclid(100), 2),
            b'G' => signed_year(&mut out, iso_year as i32),
            b'h' | b'I' | b'l' => number(&mut out, i64::from((hour + 11) % 12 + 1), 2),
            b'H' | b'k' => number(&mut out, i64::from(hour), 2),
            b'i' => number(&mut out, i64::from(minute), 2),
            b'M' => text(&mut out, MONTHS_LONG[(date.month - 1) as usize]),
            b'Q' => number(&mut out, i64::from((date.month - 1) / 3 + 1), 1),
            b'j' => number(
                &mut out,
                date.to_days() - days_from_civil(date.year as i64, 1, 1) + 1,
                3,
            ),
            b'n' => out.push(b'\n'),
            b'p' => text(&mut out, if hour < 12 { "AM" } else { "PM" }),
            b'r' => {
                number(&mut out, i64::from((hour + 11) % 12 + 1), 2);
                out.push(b':');
                number(&mut out, i64::from(minute), 2);
                out.push(b' ');
                text(&mut out, if hour < 12 { "AM" } else { "PM" });
            }
            b'R' => {
                number(&mut out, i64::from(hour), 2);
                out.push(b':');
                number(&mut out, i64::from(minute), 2);
            }
            b's' | b'S' => number(&mut out, i64::from(second), 2),
            b't' => out.push(b'\t'),
            b'T' => {
                number(&mut out, i64::from(hour), 2);
                out.push(b':');
                number(&mut out, i64::from(minute), 2);
                out.push(b':');
                number(&mut out, i64::from(second), 2);
            }
            b'u' => number(&mut out, i64::from(weekday), 1),
            b'V' => number(&mut out, iso_week, 2),
            b'w' => number(&mut out, i64::from(weekday % 7), 1),
            b'W' => text(&mut out, WEEKDAYS_LONG[(weekday - 1) as usize]),
            b'y' => number(&mut out, (i64::from(date.year)).rem_euclid(100), 2),
            b'Y' => signed_year(&mut out, date.year),
            b'z' => offset(&mut out, zone.offset_at(seconds), false),
            b'%' => out.push(b'%'),
            b'U' | b'X' => {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "format is not supported for this calendar week/year form",
                ));
            }
            other => {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Incorrect syntax '%{}'", char::from(other)),
                ));
            }
        }
        index += 1;
    }
    Ok(out)
}

fn number(out: &mut Vec<u8>, value: i64, width: usize) {
    if value < 0 {
        out.push(b'-');
    }
    let text = value.unsigned_abs().to_string();
    for _ in text.len()..width {
        out.push(b'0');
    }
    out.extend_from_slice(text.as_bytes());
}

fn signed_year(out: &mut Vec<u8>, year: i32) {
    number(out, i64::from(year), 4);
}

fn text(out: &mut Vec<u8>, text: &str) {
    out.extend_from_slice(text.as_bytes());
}

fn offset(out: &mut Vec<u8>, offset: i32, colon: bool) {
    out.push(if offset < 0 { b'-' } else { b'+' });
    let offset = offset.unsigned_abs();
    number(out, i64::from(offset / 3600), 2);
    if colon {
        out.push(b':');
    }
    number(out, i64::from(offset / 60 % 60), 2);
}

fn iso_year_week(date: CivilDate) -> (i64, i64) {
    let days = date.to_days();
    let thursday = days + (4 - i64::from(iso_weekday(days)));
    let year = CivilDate::from_days(thursday).year as i64;
    let jan4 = days_from_civil(year, 1, 4);
    let week1 = jan4 - i64::from(iso_weekday(jan4) - 1);
    (year, (thursday - week1) / 7 + 1)
}

const WEEKDAYS_SHORT: [&str; 7] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
const WEEKDAYS_LONG: [&str; 7] = [
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
    "Sunday",
];
const MONTHS_SHORT: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];
const MONTHS_LONG: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_handles_fridays_weekends_iso_weeks_and_negative_years() {
        let utc = TimeZone::utc();
        // 2024-01-05 is Friday (iso_weekday = 5); must not underflow u8 in iso_year_week.
        let friday = CivilDate {
            year: 2024,
            month: 1,
            day: 5,
        };
        assert_eq!(
            String::from_utf8(format(b"%F %G-W%V-%u", friday, 0, 0, 0, &utc).unwrap()).unwrap(),
            "2024-01-05 2024-W01-5"
        );
        // 2023-01-01 is Sunday of ISO week 2022-W52.
        let sunday = CivilDate {
            year: 2023,
            month: 1,
            day: 1,
        };
        assert_eq!(
            String::from_utf8(format(b"%F %G-W%V-%u", sunday, 0, 0, 0, &utc).unwrap()).unwrap(),
            "2023-01-01 2022-W52-7"
        );
        // Negative years must render with a single leading minus sign.
        let neg = CivilDate {
            year: -1,
            month: 12,
            day: 31,
        };
        assert_eq!(
            String::from_utf8(format(b"%Y %F", neg, 0, 0, 0, &utc).unwrap()).unwrap(),
            "-0001 -0001-12-31"
        );
        assert_eq!(trim_fixed_nul(b"%Y-%m-%d\0\0", true), b"%Y-%m-%d");
        assert_eq!(trim_fixed_nul(b"%Y-%m-%d\0\0", false), b"%Y-%m-%d\0\0");
    }
}
