/*! Best-effort and format-driven date/time parsing with strict, NULL, and zero fallbacks. */

use coordinator_types::time::{
    CivilDate, SECONDS_PER_DAY, TimeZone, days_from_civil, is_leap, parse_best_effort,
};
use coordinator_types::{DataType, Error, ErrorCode, Result, Value};

use super::optional_zone;
use crate::builtin::{Body, Builtin, Call, body, standard_scalar};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{check_args, illegal_argument, is_string};

#[derive(Debug, Clone, Copy)]
enum Fallback {
    Error,
    Null,
    Zero,
}

#[derive(Debug)]
struct Parse {
    us: bool,
    fallback: Fallback,
}

impl Builtin for Parse {
    fn build(&self, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        check_args(&call.name, &args[..1], |_, ty| is_string(ty))?;
        let zone = optional_zone(call, args, 1)?;
        let us = self.us;
        let fallback = self.fallback;
        let output = DataType::DateTime(if args.len() > 1 {
            Some(zone.clone())
        } else {
            None
        });
        let output = if matches!(fallback, Fallback::Null) {
            output.make_nullable()
        } else {
            output
        };
        Ok((
            Box::new(move |values, ctx| {
                let parsed = parse_best_effort(
                    values[0].as_bytes().unwrap_or_default(),
                    &zone,
                    us,
                    (ctx.now_unix_nanos() / 1_000_000_000) as i64,
                );
                match (parsed, fallback) {
                    (Ok(seconds), _) => Ok(Value::UInt64(seconds as u64)),
                    (Err(_), Fallback::Null) => Ok(Value::Null),
                    (Err(_), Fallback::Zero) => Ok(Value::UInt64(0)),
                    (Err(error), Fallback::Error) => Err(error),
                }
            }),
            output,
        ))
    }
}

pub(super) fn register(reg: &mut FunctionRegistry) {
    for (name, us, fallback) in [
        ("parse_datetime_auto", false, Fallback::Error),
        ("parse_datetime_auto_or_null", false, Fallback::Null),
        ("parse_datetime_auto_or_zero", false, Fallback::Zero),
        ("parse_datetime_auto_us", true, Fallback::Error),
        ("parse_datetime_auto_us_or_null", true, Fallback::Null),
        ("parse_datetime_auto_us_or_zero", true, Fallback::Zero),
    ] {
        reg.add_scalar(
            name,
            Arity::Range(1, 2),
            crate::builtin::scalar(Parse { us, fallback }),
        );
    }

    reg.add_scalar(
        "parse_datetime",
        Arity::Range(2, 3),
        standard_scalar(parse_datetime_strict),
    );
    reg.add_scalar(
        "strptime",
        Arity::Range(2, 3),
        standard_scalar(parse_datetime_strict),
    );
    reg.add_scalar(
        "parse_datetime_or_null",
        Arity::Range(2, 3),
        standard_scalar(parse_datetime_or_null),
    );
}

fn parse_datetime_strict(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    build_format_parser(call, args, false)
}

fn parse_datetime_or_null(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    build_format_parser(call, args, true)
}

/** Trim trailing NUL padding from a `FixedString` payload. */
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

/**
 * Bind `parse_datetime(text, format[, timezone])`, `strptime(...)`, or
 * `parse_datetime_or_null(...)`.
 *
 * Pre-compiles `format` when constant so invalid specifiers fail at bind time even
 * for `parse_datetime_or_null`. Returns `DateTime64(6, out_tz)` (nullable for
 * `parse_datetime_or_null`).
 *
 * # Errors
 *
 * * `ILLEGAL_TYPE_OF_ARGUMENT` - when `text` or `format` is not a string, or
 *   `timezone` is not a constant string.
 * * `INVALID_ARGUMENT` - when `format` contains an unrecognized or incomplete `%`
 *   specifier.
 * * `UNKNOWN_TIMEZONE` - when `timezone` does not name a valid IANA time zone.
 */
fn build_format_parser(call: &Call, args: &[DataType], or_null: bool) -> Result<(Body, DataType)> {
    if !is_string(&args[0]) {
        return Err(illegal_argument(&call.name, 0, &args[0]));
    }
    if !is_string(&args[1]) {
        return Err(illegal_argument(&call.name, 1, &args[1]));
    }
    let text_fixed = matches!(args[0], DataType::FixedString(_));
    let format_fixed = matches!(args[1], DataType::FixedString(_));
    let has_zone = args.len() > 2;
    let zone = if has_zone {
        optional_zone(call, args, 2)?
    } else {
        TimeZone::utc()
    };
    let out_tz = if has_zone { Some(zone.clone()) } else { None };
    let compiled = match call.constant(1) {
        Some(Value::String(raw)) => Some(compile_format(trim_fixed_nul(raw, format_fixed))?),
        _ => None,
    };
    let base_output = DataType::DateTime64(6, out_tz);
    let output = if or_null {
        base_output.make_nullable()
    } else {
        base_output
    };
    Ok((
        body(move |values| {
            let input = trim_fixed_nul(values[0].as_bytes().unwrap_or_default(), text_fixed);
            let parsed = match &compiled {
                Some(tokens) => parse_with_tokens(input, tokens, &zone),
                None => {
                    let raw_format =
                        trim_fixed_nul(values[1].as_bytes().unwrap_or_default(), format_fixed);
                    let tokens = compile_format(raw_format)?;
                    parse_with_tokens(input, &tokens, &zone)
                }
            };
            match parsed {
                Ok(micros) => Ok(Value::Int64(micros)),
                Err(_) if or_null => Ok(Value::Null),
                Err(err) => Err(err),
            }
        }),
        output,
    ))
}

/** Compiled format directive for `parse_datetime` / `strptime`. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Token {
    Literal(u8),
    Whitespace,
    Year4,
    Year2,
    MonthNum,
    MonthShort,
    MonthFull,
    Day { space_padded: bool },
    DayOfYear,
    Hour24 { space_padded: bool },
    Hour12 { space_padded: bool },
    AmPm,
    Minute,
    Second,
    EpochSeconds,
    Fraction,
    TzOffset,
    TzName,
    WeekdayShort,
    WeekdayFull,
}

/**
 * Compile a `strptime` format byte string into a sequence of matching tokens.
 *
 * Consecutive ASCII whitespace collapses into a single [`Token::Whitespace`], and
 * shorthand directives (`%F`, `%T`, `%R`, `%D`) expand inline.
 *
 * # Errors
 *
 * `INVALID_ARGUMENT` when a `%` directive is incomplete or unrecognized.
 */
fn compile_format(format: &[u8]) -> Result<Vec<Token>> {
    let mut tokens = Vec::with_capacity(format.len());
    let mut index = 0;
    while index < format.len() {
        let byte = format[index];
        if byte.is_ascii_whitespace() {
            while index < format.len() && format[index].is_ascii_whitespace() {
                index += 1;
            }
            tokens.push(Token::Whitespace);
            continue;
        }
        if byte != b'%' {
            tokens.push(Token::Literal(byte));
            index += 1;
            continue;
        }
        index += 1;
        if index >= format.len() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "Incomplete format specifier '%' at end of format string",
            ));
        }
        if format[index] == b':' {
            if index + 1 < format.len() && format[index + 1] == b'z' {
                tokens.push(Token::TzOffset);
                index += 2;
                continue;
            }
            let detail = format
                .get(index + 1)
                .map(|&b| format!("%:{}", char::from(b)))
                .unwrap_or_else(|| "%:".to_owned());
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("Unsupported format specifier '{detail}'"),
            ));
        }
        match format[index] {
            b'Y' => tokens.push(Token::Year4),
            b'y' => tokens.push(Token::Year2),
            b'm' => tokens.push(Token::MonthNum),
            b'b' | b'h' => tokens.push(Token::MonthShort),
            b'B' => tokens.push(Token::MonthFull),
            b'd' => tokens.push(Token::Day {
                space_padded: false,
            }),
            b'e' => tokens.push(Token::Day { space_padded: true }),
            b'j' => tokens.push(Token::DayOfYear),
            b'H' => tokens.push(Token::Hour24 {
                space_padded: false,
            }),
            b'k' => tokens.push(Token::Hour24 { space_padded: true }),
            b'I' => tokens.push(Token::Hour12 {
                space_padded: false,
            }),
            b'l' => tokens.push(Token::Hour12 { space_padded: true }),
            b'p' => tokens.push(Token::AmPm),
            b'M' | b'i' => tokens.push(Token::Minute),
            b'S' => tokens.push(Token::Second),
            b's' => tokens.push(Token::EpochSeconds),
            b'f' => tokens.push(Token::Fraction),
            b'z' => tokens.push(Token::TzOffset),
            b'Z' => tokens.push(Token::TzName),
            b'F' => {
                tokens.push(Token::Year4);
                tokens.push(Token::Literal(b'-'));
                tokens.push(Token::MonthNum);
                tokens.push(Token::Literal(b'-'));
                tokens.push(Token::Day {
                    space_padded: false,
                });
            }
            b'T' => {
                tokens.push(Token::Hour24 {
                    space_padded: false,
                });
                tokens.push(Token::Literal(b':'));
                tokens.push(Token::Minute);
                tokens.push(Token::Literal(b':'));
                tokens.push(Token::Second);
            }
            b'R' => {
                tokens.push(Token::Hour24 {
                    space_padded: false,
                });
                tokens.push(Token::Literal(b':'));
                tokens.push(Token::Minute);
            }
            b'D' => {
                tokens.push(Token::MonthNum);
                tokens.push(Token::Literal(b'/'));
                tokens.push(Token::Day {
                    space_padded: false,
                });
                tokens.push(Token::Literal(b'/'));
                tokens.push(Token::Year2);
            }
            b'a' => tokens.push(Token::WeekdayShort),
            b'A' => tokens.push(Token::WeekdayFull),
            b'%' => tokens.push(Token::Literal(b'%')),
            other => {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Unsupported format specifier '%{}'", char::from(other)),
                ));
            }
        }
        index += 1;
    }
    Ok(tokens)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AmPm {
    Am,
    Pm,
}

#[derive(Default)]
struct ParsedFields {
    year: Option<i64>,
    month: Option<i64>,
    day: Option<i64>,
    day_of_year: Option<i64>,
    hour24: Option<i64>,
    hour12: Option<i64>,
    ampm: Option<AmPm>,
    minute: Option<i64>,
    second: Option<i64>,
    micros: i64,
    epoch_seconds: Option<i64>,
    epoch_negative: bool,
    tz_offset: Option<i32>,
    tz_zone: Option<TimeZone>,
}

const MONTHS_SHORT: [&[u8]; 12] = [
    b"Jan", b"Feb", b"Mar", b"Apr", b"May", b"Jun", b"Jul", b"Aug", b"Sep", b"Oct", b"Nov", b"Dec",
];

const MONTHS_LONG: [&[u8]; 12] = [
    b"January",
    b"February",
    b"March",
    b"April",
    b"May",
    b"June",
    b"July",
    b"August",
    b"September",
    b"October",
    b"November",
    b"December",
];

const WEEKDAYS_SHORT: [&[u8]; 7] = [b"Mon", b"Tue", b"Wed", b"Thu", b"Fri", b"Sat", b"Sun"];

const WEEKDAYS_LONG: [&[u8]; 7] = [
    b"Monday",
    b"Tuesday",
    b"Wednesday",
    b"Thursday",
    b"Friday",
    b"Saturday",
    b"Sunday",
];

/** Construct a `CANNOT_PARSE_DATETIME` error with a concise reason. */
fn parse_err(reason: impl Into<String>) -> Error {
    Error::new(ErrorCode::CannotParseDatetime, reason.into())
}

/** Read between 1 and `max_digits` ASCII decimal digits from `input[*pos..]`. */
fn read_uint(input: &[u8], pos: &mut usize, max_digits: usize) -> Option<i64> {
    let start = *pos;
    let mut value = 0i64;
    let limit = (start + max_digits).min(input.len());
    while *pos < limit && input[*pos].is_ascii_digit() {
        value = value * 10 + i64::from(input[*pos] - b'0');
        *pos += 1;
    }
    (*pos > start).then_some(value)
}

/** Read exactly `count` ASCII decimal digits from `input[*pos..]`. */
fn read_exact_uint(input: &[u8], pos: &mut usize, count: usize) -> Option<i64> {
    if input.len().saturating_sub(*pos) < count {
        return None;
    }
    let mut value = 0i64;
    for offset in 0..count {
        let byte = input[*pos + offset];
        if !byte.is_ascii_digit() {
            return None;
        }
        value = value * 10 + i64::from(byte - b'0');
    }
    *pos += count;
    Some(value)
}

/** Match one case-insensitive ASCII word from `candidates`, returning its 1-based index. */
fn read_word_list(input: &[u8], pos: &mut usize, candidates: &[&[u8]]) -> Option<i64> {
    let rest = &input[*pos..];
    for (idx, word) in candidates.iter().enumerate() {
        if rest.len() >= word.len() && rest[..word.len()].eq_ignore_ascii_case(word) {
            *pos += word.len();
            return Some(idx as i64 + 1);
        }
    }
    None
}

/**
 * Parse a `strptime` UTC offset: `Z`/`z`, `±HH:MM`, `±HHMM`, or `±HH`.
 *
 * Validates hours in `0..=23` and minutes in `0..=59`.
 */
fn read_tz_offset(input: &[u8], pos: &mut usize) -> Option<i32> {
    let first = *input.get(*pos)?;
    if matches!(first, b'Z' | b'z') {
        *pos += 1;
        return Some(0);
    }
    let sign = match first {
        b'+' => 1i32,
        b'-' => -1i32,
        _ => return None,
    };
    *pos += 1;
    let hours = read_exact_uint(input, pos, 2)?;
    let minutes = if input.get(*pos) == Some(&b':') {
        *pos += 1;
        read_exact_uint(input, pos, 2)?
    } else if input.get(*pos).is_some_and(u8::is_ascii_digit)
        && input.get(*pos + 1).is_some_and(u8::is_ascii_digit)
    {
        read_exact_uint(input, pos, 2)?
    } else {
        0
    };
    if hours > 23 || minutes > 59 {
        return None;
    }
    Some(sign * (hours as i32 * 3_600 + minutes as i32 * 60))
}

/** Parse a `%Z` timezone token (`UTC`, `GMT`, `Z`, or an IANA zone name). */
fn read_tz_name(input: &[u8], pos: &mut usize) -> Option<TimeZone> {
    let start = *pos;
    while *pos < input.len() {
        let byte = input[*pos];
        let allowed = byte.is_ascii_alphanumeric()
            || matches!(byte, b'/' | b'_' | b'+' | b'-')
            || (byte == b'.' && input.get(*pos + 1).is_some_and(u8::is_ascii_alphanumeric));
        if !allowed {
            break;
        }
        *pos += 1;
    }
    if *pos == start {
        return None;
    }
    let token = std::str::from_utf8(&input[start..*pos]).ok()?;
    if token.eq_ignore_ascii_case("Z")
        || token.eq_ignore_ascii_case("UTC")
        || token.eq_ignore_ascii_case("GMT")
    {
        return Some(TimeZone::utc());
    }
    TimeZone::get(token).ok()
}

/**
 * Parse `input` against pre-compiled `tokens`, converting wall-clock times without an
 * explicit offset using `zone`, and return UTC microseconds since 1970-01-01.
 *
 * # Errors
 *
 * `CANNOT_PARSE_DATETIME` when the input does not match the format, holds an invalid
 * calendar date or out-of-range time component, has conflicting 12-hour/24-hour or
 * day-of-year fields, leaves unconsumed non-whitespace text, or overflows `i64`.
 */
fn parse_with_tokens(input: &[u8], tokens: &[Token], zone: &TimeZone) -> Result<i64> {
    let mut pos = 0usize;
    let mut fields = ParsedFields::default();

    for &token in tokens {
        match token {
            Token::Literal(expected) => {
                if input.get(pos) != Some(&expected) {
                    return Err(parse_err(format!(
                        "Expected '{}' at byte offset {pos}",
                        char::from(expected)
                    )));
                }
                pos += 1;
            }
            Token::Whitespace => {
                let start = pos;
                while pos < input.len() && input[pos].is_ascii_whitespace() {
                    pos += 1;
                }
                if pos == start {
                    return Err(parse_err(format!(
                        "Expected whitespace at byte offset {pos}"
                    )));
                }
            }
            Token::Year4 => {
                let sign = match input.get(pos) {
                    Some(b'-') => {
                        pos += 1;
                        -1i64
                    }
                    Some(b'+') => {
                        pos += 1;
                        1i64
                    }
                    _ => 1i64,
                };
                let year = read_uint(input, &mut pos, 4)
                    .ok_or_else(|| parse_err(format!("Expected year at byte offset {pos}")))?;
                fields.year = Some(sign * year);
            }
            Token::Year2 => {
                let year2 = read_uint(input, &mut pos, 2).ok_or_else(|| {
                    parse_err(format!("Expected 2-digit year at byte offset {pos}"))
                })?;
                fields.year = Some(if year2 <= 69 {
                    2000 + year2
                } else {
                    1900 + year2
                });
            }
            Token::MonthNum => {
                let month = read_uint(input, &mut pos, 2)
                    .ok_or_else(|| parse_err(format!("Expected month at byte offset {pos}")))?;
                if !(1..=12).contains(&month) {
                    return Err(parse_err(format!("Month {month} is out of range 1..=12")));
                }
                fields.month = Some(month);
            }
            Token::MonthShort => {
                let month = read_word_list(input, &mut pos, &MONTHS_SHORT).ok_or_else(|| {
                    parse_err(format!("Expected short month name at byte offset {pos}"))
                })?;
                fields.month = Some(month);
            }
            Token::MonthFull => {
                let month = read_word_list(input, &mut pos, &MONTHS_LONG).ok_or_else(|| {
                    parse_err(format!("Expected full month name at byte offset {pos}"))
                })?;
                fields.month = Some(month);
            }
            Token::Day { space_padded } => {
                if space_padded && input.get(pos) == Some(&b' ') {
                    pos += 1;
                }
                let day = read_uint(input, &mut pos, 2)
                    .ok_or_else(|| parse_err(format!("Expected day at byte offset {pos}")))?;
                if !(1..=31).contains(&day) {
                    return Err(parse_err(format!("Day {day} is out of range 1..=31")));
                }
                fields.day = Some(day);
            }
            Token::DayOfYear => {
                let doy = read_uint(input, &mut pos, 3).ok_or_else(|| {
                    parse_err(format!("Expected day of year at byte offset {pos}"))
                })?;
                if !(1..=366).contains(&doy) {
                    return Err(parse_err(format!(
                        "Day of year {doy} is out of range 1..=366"
                    )));
                }
                fields.day_of_year = Some(doy);
            }
            Token::Hour24 { space_padded } => {
                if space_padded && input.get(pos) == Some(&b' ') {
                    pos += 1;
                }
                let hour = read_uint(input, &mut pos, 2)
                    .ok_or_else(|| parse_err(format!("Expected hour at byte offset {pos}")))?;
                if !(0..=23).contains(&hour) {
                    return Err(parse_err(format!("Hour {hour} is out of range 0..=23")));
                }
                fields.hour24 = Some(hour);
            }
            Token::Hour12 { space_padded } => {
                if space_padded && input.get(pos) == Some(&b' ') {
                    pos += 1;
                }
                let hour = read_uint(input, &mut pos, 2).ok_or_else(|| {
                    parse_err(format!("Expected 12-hour clock hour at byte offset {pos}"))
                })?;
                if !(1..=12).contains(&hour) {
                    return Err(parse_err(format!(
                        "12-hour clock hour {hour} is out of range 1..=12"
                    )));
                }
                fields.hour12 = Some(hour);
            }
            Token::AmPm => {
                let rest = &input[pos..];
                if rest.len() >= 2 && rest[..2].eq_ignore_ascii_case(b"AM") {
                    fields.ampm = Some(AmPm::Am);
                    pos += 2;
                } else if rest.len() >= 2 && rest[..2].eq_ignore_ascii_case(b"PM") {
                    fields.ampm = Some(AmPm::Pm);
                    pos += 2;
                } else {
                    return Err(parse_err(format!("Expected AM or PM at byte offset {pos}")));
                }
            }
            Token::Minute => {
                let minute = read_uint(input, &mut pos, 2)
                    .ok_or_else(|| parse_err(format!("Expected minute at byte offset {pos}")))?;
                if !(0..=59).contains(&minute) {
                    return Err(parse_err(format!("Minute {minute} is out of range 0..=59")));
                }
                fields.minute = Some(minute);
            }
            Token::Second => {
                let second = read_uint(input, &mut pos, 2)
                    .ok_or_else(|| parse_err(format!("Expected second at byte offset {pos}")))?;
                if !(0..=59).contains(&second) {
                    return Err(parse_err(format!("Second {second} is out of range 0..=59")));
                }
                fields.second = Some(second);
            }
            Token::EpochSeconds => {
                let start = pos;
                let negative = input.get(pos) == Some(&b'-');
                if matches!(input.get(pos), Some(b'+' | b'-')) {
                    pos += 1;
                }
                let digits_start = pos;
                while pos < input.len() && input[pos].is_ascii_digit() {
                    pos += 1;
                }
                if pos == digits_start {
                    return Err(parse_err(format!(
                        "Expected epoch seconds at byte offset {start}"
                    )));
                }
                let slice = std::str::from_utf8(&input[start..pos])
                    .map_err(|_| parse_err("Invalid UTF-8 in epoch seconds"))?;
                let secs = slice
                    .parse::<i64>()
                    .map_err(|_| parse_err("Epoch seconds value out of range"))?;
                fields.epoch_seconds = Some(secs);
                fields.epoch_negative = negative;
            }
            Token::Fraction => {
                let start = pos;
                let limit = (start + 9).min(input.len());
                let mut micros = 0i64;
                let mut count = 0usize;
                while pos < limit && input[pos].is_ascii_digit() {
                    if count < 6 {
                        micros = micros * 10 + i64::from(input[pos] - b'0');
                    }
                    count += 1;
                    pos += 1;
                }
                if count == 0 {
                    return Err(parse_err(format!(
                        "Expected fractional seconds at byte offset {start}"
                    )));
                }
                for _ in count..6 {
                    micros *= 10;
                }
                fields.micros = micros;
            }
            Token::TzOffset => {
                let offset = read_tz_offset(input, &mut pos).ok_or_else(|| {
                    parse_err(format!("Expected timezone offset at byte offset {pos}"))
                })?;
                fields.tz_offset = Some(offset);
            }
            Token::TzName => {
                let parsed_zone = read_tz_name(input, &mut pos).ok_or_else(|| {
                    parse_err(format!("Expected timezone name at byte offset {pos}"))
                })?;
                fields.tz_zone = Some(parsed_zone);
            }
            Token::WeekdayShort => {
                read_word_list(input, &mut pos, &WEEKDAYS_SHORT).ok_or_else(|| {
                    parse_err(format!("Expected short weekday name at byte offset {pos}"))
                })?;
            }
            Token::WeekdayFull => {
                read_word_list(input, &mut pos, &WEEKDAYS_LONG).ok_or_else(|| {
                    parse_err(format!("Expected full weekday name at byte offset {pos}"))
                })?;
            }
        }
    }

    while pos < input.len() && input[pos].is_ascii_whitespace() {
        pos += 1;
    }
    if pos < input.len() {
        return Err(parse_err(format!(
            "Unexpected trailing text at byte offset {pos}"
        )));
    }

    if let Some(epoch_secs) = fields.epoch_seconds {
        let micros = if fields.epoch_negative {
            -i128::from(fields.micros)
        } else {
            i128::from(fields.micros)
        };
        let total = i128::from(epoch_secs) * 1_000_000 + micros;
        return i64::try_from(total)
            .map_err(|_| parse_err("Parsed timestamp exceeds DateTime64(6) range"));
    }

    let hour = match (fields.hour24, fields.hour12, fields.ampm) {
        (Some(h24), Some(h12), ampm) => {
            let resolved = match ampm {
                Some(AmPm::Pm) => {
                    if h12 == 12 {
                        12
                    } else {
                        h12 + 12
                    }
                }
                Some(AmPm::Am) | None => {
                    if h12 == 12 {
                        0
                    } else {
                        h12
                    }
                }
            };
            if h24 != resolved {
                return Err(parse_err(
                    "Conflicting 24-hour and 12-hour clock fields in timestamp",
                ));
            }
            h24
        }
        (Some(h24), None, Some(ampm)) => {
            let is_am = h24 < 12;
            if (ampm == AmPm::Am) != is_am {
                return Err(parse_err(
                    "AM/PM indicator conflicts with 24-hour clock hour",
                ));
            }
            h24
        }
        (Some(h24), None, None) => h24,
        (None, Some(h12), Some(AmPm::Pm)) => {
            if h12 == 12 {
                12
            } else {
                h12 + 12
            }
        }
        (None, Some(h12), Some(AmPm::Am) | None) => {
            if h12 == 12 {
                0
            } else {
                h12
            }
        }
        (None, None, _) => 0,
    };
    let minute = fields.minute.unwrap_or(0);
    let second = fields.second.unwrap_or(0);

    let year = fields.year.unwrap_or(1970);
    let days = if let Some(doy) = fields.day_of_year {
        let max_doy = if is_leap(year) { 366 } else { 365 };
        if doy > max_doy {
            return Err(parse_err(format!(
                "Day of year {doy} is invalid for year {year}"
            )));
        }
        let jan1 = days_from_civil(year, 1, 1);
        let doy_days = jan1 + (doy - 1);
        if fields.month.is_some() || fields.day.is_some() {
            let month = fields.month.unwrap_or(1);
            let day = fields.day.unwrap_or(1);
            if !CivilDate::is_valid(year, month, day) {
                return Err(parse_err(format!(
                    "Invalid calendar date {year:04}-{month:02}-{day:02}"
                )));
            }
            if days_from_civil(year, month, day) != doy_days {
                return Err(parse_err(
                    "Day of year conflicts with month and day in timestamp",
                ));
            }
        }
        doy_days
    } else {
        let month = fields.month.unwrap_or(1);
        let day = fields.day.unwrap_or(1);
        if !CivilDate::is_valid(year, month, day) {
            return Err(parse_err(format!(
                "Invalid calendar date {year:04}-{month:02}-{day:02}"
            )));
        }
        days_from_civil(year, month, day)
    };

    let second_of_day = hour * 3_600 + minute * 60 + second;
    let local_secs = i128::from(days) * i128::from(SECONDS_PER_DAY) + i128::from(second_of_day);
    let local_secs_i64 = i64::try_from(local_secs)
        .map_err(|_| parse_err("Parsed timestamp exceeds DateTime64(6) range"))?;

    let utc_secs = if let Some(offset) = fields.tz_offset {
        i128::from(local_secs_i64) - i128::from(offset)
    } else if let Some(parsed_zone) = &fields.tz_zone {
        i128::from(parsed_zone.local_to_utc(local_secs_i64))
    } else {
        i128::from(zone.local_to_utc(local_secs_i64))
    };

    let total = utc_secs * 1_000_000 + i128::from(fields.micros);
    i64::try_from(total).map_err(|_| parse_err("Parsed timestamp exceeds DateTime64(6) range"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_negative_epoch_with_fraction_preserves_sign() {
        let tokens = compile_format(b"%s.%f").unwrap();
        let utc = TimeZone::utc();
        assert_eq!(
            parse_with_tokens(b"-1.25", &tokens, &utc).unwrap(),
            -1_250_000
        );
        assert_eq!(parse_with_tokens(b"-0.5", &tokens, &utc).unwrap(), -500_000);
        assert_eq!(
            parse_with_tokens(b"1.25", &tokens, &utc).unwrap(),
            1_250_000
        );
        assert_eq!(parse_with_tokens(b"+0.5", &tokens, &utc).unwrap(), 500_000);
    }
}
