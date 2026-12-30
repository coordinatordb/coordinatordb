/*!
 * The text form of the temporal types, as the engine writes and reads it.
 *
 * Every function works on the stored count, not on a [`crate::Value`]: days for `Date`
 * and `Date32`, seconds for `DateTime` and `Time`, ticks of 10^-P seconds for
 * `DateTime64(P)` and `Time64(P)`.
 *
 * Writing:
 *
 * | Type | Text |
 * |---|---|
 * | `Date`, `Date32` | `YYYY-MM-DD` |
 * | `DateTime` | `YYYY-MM-DD hh:mm:ss` in the type's time zone |
 * | `DateTime64(P)` | `YYYY-MM-DD hh:mm:ss.fff` with exactly P fraction digits (none for P = 0) |
 * | `Time` | `[-]hh:mm:ss`, hours at least two digits, clamped to ±999:59:59 |
 * | `Time64(P)` | `[-]hh:mm:ss.fff`, sign and magnitude: `-00:00:00.500` is minus half a second |
 *
 * Reading follows the reader the engine uses for each type when it converts a string:
 *
 * - `Date` and `Date32`: `YYYY<sep>M[M]<sep>D[D]` with any non-digit separators, or
 *   `YYYYMMDD`. A text of exactly the `YYYY-MM-DD hh:mm:ss[.fff…]` shape is also
 *   accepted and its time ignored. A month outside 1..=12 or a day outside 1..=31
 *   gives the type's "invalid date" value (1970-01-01 for `Date`, 1900-01-01 for
 *   `Date32`); a day past the end of its month rolls over (`2024-02-30` is
 *   `2024-03-01`). `Date` saturates to `[1970-01-01, 2149-06-06]`; every four-digit
 *   year fits `Date32`.
 * - `DateTime` and `DateTime64`: the *best effort* reader
 *   (`parse_datetime_auto`, the default `date_time_input_format`) takes ISO 8601 (`2024-01-05T10:20:30.123+05:30`, `Z`), RFC 2822
 *   (`Fri, 05 Jan 2024 10:20:30 GMT`), `DD/MM/YYYY` and `DD.MM.YY`, month names,
 *   `AM`/`PM`, compact `YYYYMMDD[hhmmss]`, and Unix timestamps of 9 or 10 digits
 *   (plus 13, 16, and 19 digits read as milli-, micro-, and nanoseconds). The date must
 *   be a real calendar day; hours, minutes, and seconds up to 99 roll over. A text
 *   without a year takes the current year, or the previous one when the date would
 *   otherwise be in the future (the syslog rule). Without an explicit offset, the
 *   wall-clock time is read in the type's zone (see [`super::ZoneRules::local_to_utc`]
 *   for gaps and overlaps). `DateTime` saturates to `[1970-01-01 00:00:00,
 *   2106-02-07 06:28:15]` UTC.
 * - `Time` and `Time64`: `[-](HHH:MM:SS|HH:MM:SS|H:MM:SS|MM:SS|M:SS|SS|S)`, then for
 *   `Time64` an optional `.fraction`. Minutes and seconds up to 99 roll over; the
 *   magnitude saturates at 999:59:59.
 *
 * Additional rules:
 *
 * - An explicit year `0000` means year 0, which `DateTime64` and `Date32` hold;
 *   `DateTime` saturates it to the epoch.
 * - The time that `Date` ignores must have the `hh:mm:ss` shape.
 * - A wall-clock time whose hours roll into the next day is resolved against that
 *   day's offset.
 *
 * Every function reads the whole text: leading or trailing text the grammar does not
 * take is an error.
 */

use std::time::{SystemTime, UNIX_EPOCH};

use super::calendar::{CivilDate, SECONDS_PER_DAY, days_from_civil, days_in_month, split_seconds};
use super::zone::TimeZone;
use crate::text::{parse_error, quote};
use crate::{Error, ErrorCode, Result};

/** The largest `Date`: day 65535, 2149-06-06. */
pub const DATE_MAX_DAY: i64 = 65_535;

/** The smallest `Date32`: 0000-01-01. */
pub const DATE32_MIN_DAY: i64 = -719_528;

/** The largest `Date32`: 9999-12-31. */
pub const DATE32_MAX_DAY: i64 = 2_932_896;

/**
 * 1900-01-01: the default `Date32` (the first day of its original
 * range rather than the epoch), and the day text with an invalid month or day reads as.
 */
pub const DATE32_DEFAULT_DAY: i64 = -25_567;

/** The largest `DateTime`: 2106-02-07 06:28:15 UTC. */
pub const DATE_TIME_MAX_SECONDS: i64 = u32::MAX as i64;

/** The largest magnitude of a `Time`: 999:59:59. */
pub const TIME_MAX_SECONDS: i64 = 3_599_999;

/** Ticks per second of each sub-second precision 0..=9, and on up to 10^18. */
const TICKS_PER_SECOND: [i64; 19] = {
    let mut table = [1i64; 19];
    let mut i = 1;
    while i < 19 {
        table[i] = table[i - 1] * 10;
        i += 1;
    }
    table
};

/**
 * Ticks per second at `precision` (10^precision).
 *
 * # Examples
 *
 * ```
 * use coordinator_types::time::ticks_per_second;
 *
 * assert_eq!(ticks_per_second(3), 1000);
 * ```
 */
pub const fn ticks_per_second(precision: u8) -> i64 {
    TICKS_PER_SECOND[precision as usize]
}

/**
 * Append the `Date`/`Date32` text of day number `days` (0 is 1970-01-01).
 *
 * The year has at least four digits; a year before 0, which no date type holds, is
 * written with a minus sign.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::time::write_date;
 *
 * let mut out = Vec::new();
 * write_date(19_727, &mut out);
 * assert_eq!(out, b"2024-01-05");
 * ```
 */
pub fn write_date(days: i64, out: &mut Vec<u8>) {
    let date = CivilDate::from_days(days);
    if date.year < 0 {
        out.push(b'-');
    }
    push_padded(out, date.year.unsigned_abs() as u64, 4);
    out.push(b'-');
    push_padded(out, date.month as u64, 2);
    out.push(b'-');
    push_padded(out, date.day as u64, 2);
}

/**
 * Append the `DateTime` text of `seconds` since the epoch, as wall-clock time in `zone`.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::time::{write_date_time, TimeZone};
 *
 * let mut out = Vec::new();
 * write_date_time(1_704_450_030, &TimeZone::get("Etc/GMT-3").unwrap(), &mut out);
 * assert_eq!(out, b"2024-01-05 13:20:30");
 * ```
 */
pub fn write_date_time(seconds: i64, zone: &TimeZone, out: &mut Vec<u8>) {
    let local = seconds.saturating_add(zone.offset_at(seconds) as i64);
    let (days, second_of_day) = split_seconds(local);
    write_date(days, out);
    out.push(b' ');
    write_clock(second_of_day as u64, out);
}

/**
 * Append the `DateTime64(precision)` text of `ticks` (10^-precision seconds since the
 * epoch), as wall-clock time in `zone` with exactly `precision` fraction digits.
 *
 * A time before the epoch keeps a positive fraction of its second: ticks `-15` at
 * precision 1 are `1969-12-31 23:59:58.5`.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::time::{write_date_time64, TimeZone};
 *
 * let text = |ticks, p| { let mut out = Vec::new(); write_date_time64(ticks, p, &TimeZone::utc(), &mut out); String::from_utf8(out).unwrap() };
 * assert_eq!(text(1_704_450_030_120, 3), "2024-01-05 10:20:30.120");
 * assert_eq!(text(-15, 1), "1969-12-31 23:59:58.5");
 * assert_eq!(text(5, 0), "1970-01-01 00:00:05");
 * ```
 */
pub fn write_date_time64(ticks: i64, precision: u8, zone: &TimeZone, out: &mut Vec<u8>) {
    let scale = ticks_per_second(precision);
    write_date_time(ticks.div_euclid(scale), zone, out);
    write_fraction(ticks.rem_euclid(scale) as u64, precision, out);
}

/**
 * Append the `Time` text of `seconds`: `[-]hh:mm:ss` with at least two hour digits,
 * the magnitude clamped to 999:59:59.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::time::write_time;
 *
 * let text = |s| { let mut out = Vec::new(); write_time(s, &mut out); String::from_utf8(out).unwrap() };
 * assert_eq!(text(37_230), "10:20:30");
 * assert_eq!(text(-5), "-00:00:05");
 * assert_eq!(text(360_000), "100:00:00");
 * assert_eq!(text(i64::MIN), "-999:59:59");
 * ```
 */
pub fn write_time(seconds: i64, out: &mut Vec<u8>) {
    if seconds < 0 {
        out.push(b'-');
    }
    write_clock(seconds.unsigned_abs().min(TIME_MAX_SECONDS as u64), out);
}

/**
 * Append the `Time64(precision)` text of `ticks`: the sign, then the magnitude as
 * `hh:mm:ss` and exactly `precision` fraction digits. The whole seconds clamp to
 * 999:59:59 and the fraction stays, as the engine prints a value that arithmetic took
 * past the range: 1000:00:00.5 prints as 999:59:59.5.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::time::write_time64;
 *
 * let text = |t, p| { let mut out = Vec::new(); write_time64(t, p, &mut out); String::from_utf8(out).unwrap() };
 * assert_eq!(text(-500, 3), "-00:00:00.500");
 * assert_eq!(text(372_305, 1), "10:20:30.5");
 * assert_eq!(text(36_000_005, 1), "999:59:59.5");
 * ```
 */
pub fn write_time64(ticks: i64, precision: u8, out: &mut Vec<u8>) {
    let scale = ticks_per_second(precision) as u64;
    let magnitude = ticks.unsigned_abs();
    if ticks < 0 {
        out.push(b'-');
    }
    write_clock((magnitude / scale).min(TIME_MAX_SECONDS as u64), out);
    write_fraction(magnitude % scale, precision, out);
}

/** Append `hh:mm:ss` for `seconds` (hours as many digits as needed, at least two). */
fn write_clock(seconds: u64, out: &mut Vec<u8>) {
    push_padded(out, seconds / 3600, 2);
    out.push(b':');
    push_padded(out, seconds / 60 % 60, 2);
    out.push(b':');
    push_padded(out, seconds % 60, 2);
}

/** Append `.` and `fraction` as exactly `precision` digits; nothing for precision 0. */
fn write_fraction(fraction: u64, precision: u8, out: &mut Vec<u8>) {
    if precision > 0 {
        out.push(b'.');
        push_padded(out, fraction, precision as usize);
    }
}

/** Append `value` in decimal, left-padded with zeros to at least `width` digits. */
fn push_padded(out: &mut Vec<u8>, value: u64, width: usize) {
    let mut digits = [0u8; 20];
    let mut n = 0;
    let mut v = value;
    loop {
        digits[n] = b'0' + (v % 10) as u8;
        n += 1;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    out.resize(out.len() + width.saturating_sub(n), b'0');
    out.extend(digits[..n].iter().rev());
}

/**
 * Parse the whole of `text` as a `Date`, returning its day number.
 *
 * # Errors
 *
 * * `CANNOT_PARSE_DATE` - `text` does not begin with a date in the syntax of the module
 *   documentation.
 * * `CANNOT_PARSE_TEXT` - more text follows the date (other than an ignored time).
 *
 * # Examples
 *
 * ```
 * use coordinator_types::time::parse_date;
 *
 * assert_eq!(parse_date(b"2024-01-05").unwrap(), 19_727);
 * assert_eq!(parse_date(b"2024/1/5").unwrap(), 19_727);
 * assert_eq!(parse_date(b"2024-01-05 10:20:30").unwrap(), 19_727);
 * assert_eq!(parse_date(b"1969-12-31").unwrap(), 0); // saturated
 * assert_eq!(parse_date(b"2024-13-01").unwrap(), 0); // invalid month
 * assert!(parse_date(b"2024-01-05 ").is_err());
 * ```
 */
pub fn parse_date(text: &[u8]) -> Result<i64> {
    let days = read_date(text, 0, "Date", true, ErrorCode::CannotParseText)?;
    Ok(days.clamp(0, DATE_MAX_DAY))
}

/**
 * Parse the whole of `text` as a `Date32`, returning its day number.
 *
 * # Errors
 *
 * As for [`parse_date`].
 *
 * # Examples
 *
 * ```
 * use coordinator_types::time::parse_date32;
 *
 * assert_eq!(parse_date32(b"1899-12-31").unwrap(), -25_568);
 * assert_eq!(parse_date32(b"0000-01-01").unwrap(), -719_528);
 * assert_eq!(parse_date32(b"2024-00-05").unwrap(), -25_567); // invalid month: 1900-01-01
 * ```
 */
pub fn parse_date32(text: &[u8]) -> Result<i64> {
    read_date(
        text,
        DATE32_DEFAULT_DAY,
        "Date32",
        true,
        ErrorCode::CannotParseText,
    )
}

/**
 * Parse the whole of `text` as a bare date of `Date` (or `Date32` when `wide` is set):
 * the grammar of [`parse_date`] without the ignored time. This is how a date is read
 * inside quotes in an array or a tuple, and how a `Variant` tries a date member.
 *
 * # Errors
 *
 * `CANNOT_PARSE_DATE` when `text` does not begin with a date; `trailing` when more text
 * follows it (a time included): `CANNOT_PARSE_TEXT` for a whole text, and
 * `CANNOT_PARSE_INPUT_ASSERTION_FAILED` inside quotes, where the closing quote must
 * follow the date.
 */
pub(crate) fn parse_bare_date(text: &[u8], wide: bool, trailing: ErrorCode) -> Result<i64> {
    if wide {
        read_date(text, DATE32_DEFAULT_DAY, "Date32", false, trailing)
    } else {
        Ok(read_date(text, 0, "Date", false, trailing)?.clamp(0, DATE_MAX_DAY))
    }
}

/**
 * The day number of a whole-text date, or `invalid` for an impossible month or day.
 * With `ignore_time` set, a time of day may follow the date (see [`is_ignored_time`]);
 * any other text after the date is the error `trailing`.
 */
fn read_date(
    text: &[u8],
    invalid: i64,
    type_name: &str,
    ignore_time: bool,
    trailing: ErrorCode,
) -> Result<i64> {
    let error = || parse_error(ErrorCode::CannotParseDate, text, type_name);
    let digit = |i: usize| {
        text.get(i)
            .copied()
            .filter(u8::is_ascii_digit)
            .map(|b| (b - b'0') as i64)
    };
    let year = digit(0)
        .zip(digit(1))
        .zip(digit(2))
        .zip(digit(3))
        .ok_or_else(error)?;
    let year = year.0.0.0 * 1000 + year.0.0.1 * 100 + year.0.1 * 10 + year.1;
    let (month, day, end);
    if let Some(m1) = digit(4) {
        // YYYYMMDD
        let (m2, d1, d2) = (
            digit(5).ok_or_else(error)?,
            digit(6).ok_or_else(error)?,
            digit(7).ok_or_else(error)?,
        );
        (month, day, end) = (m1 * 10 + m2, d1 * 10 + d2, 8);
    } else {
        // YYYY<sep>M[M]<sep>D[D], where a separator is any one non-digit byte.
        let mut pos = 5;
        let field = |pos: &mut usize| -> Option<i64> {
            let mut value = digit(*pos)?;
            *pos += 1;
            if let Some(d) = digit(*pos) {
                value = value * 10 + d;
                *pos += 1;
            }
            Some(value)
        };
        if text.len() < 5 {
            return Err(error());
        }
        month = field(&mut pos).ok_or_else(error)?;
        if pos >= text.len() || text[pos].is_ascii_digit() {
            return Err(error());
        }
        pos += 1;
        day = field(&mut pos).ok_or_else(error)?;
        end = pos;
    }
    if end != text.len() && !(ignore_time && is_ignored_time(text, end)) {
        return Err(parse_error(trailing, text, type_name));
    }
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return Ok(invalid);
    }
    Ok(days_from_civil(year, month, day))
}

/**
 * Whether the text after a date at `end` is the time part of a whole
 * `YYYY-MM-DD hh:mm:ss[.fff…]` text, which a date ignores.
 */
fn is_ignored_time(text: &[u8], end: usize) -> bool {
    let is_clock = |t: &[u8]| {
        t.len() == 8
            && t.iter().enumerate().all(|(i, &b)| {
                if i == 2 || i == 5 {
                    b == b':'
                } else {
                    b.is_ascii_digit()
                }
            })
    };
    matches!(text[end], b' ' | b'T')
        && end == 10
        && text.len() >= 19
        && is_clock(&text[11..19])
        && (text.len() == 19
            || (text[19] == b'.' && text.len() > 20 && text[20..].iter().all(u8::is_ascii_digit)))
}

/**
 * Parse the whole of `text` as a `DateTime` in `zone`, returning seconds since the
 * epoch, saturated to the `DateTime` range.
 *
 * # Errors
 *
 * - `CANNOT_PARSE_DATETIME` — `text` does not begin with a date and time the
 *   best-effort reader takes (see the module documentation), or its date is not a real
 *   calendar day.
 * - `CANNOT_PARSE_TEXT` — more text follows the date and time (`1704450030.5`, whose
 *   fraction `DateTime` does not read, or `2024-01-05 10:20:30;`),
 *   which reads the value and then finds the text not wholly read.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::time::{parse_date_time, TimeZone};
 *
 * let utc = TimeZone::utc();
 * assert_eq!(parse_date_time(b"2024-01-05 10:20:30", &utc).unwrap(), 1_704_450_030);
 * assert_eq!(parse_date_time(b"2024-01-05T13:20:30+03:00", &utc).unwrap(), 1_704_450_030);
 * assert_eq!(parse_date_time(b"Fri, 05 Jan 2024 10:20:30 GMT", &utc).unwrap(), 1_704_450_030);
 * assert_eq!(parse_date_time(b"1704450030", &utc).unwrap(), 1_704_450_030);
 * assert_eq!(parse_date_time(b"1960-01-01", &utc).unwrap(), 0); // saturated
 * assert!(parse_date_time(b"2024-02-30", &utc).is_err());
 * ```
 */
pub fn parse_date_time(text: &[u8], zone: &TimeZone) -> Result<i64> {
    read_date_time(text, zone, ErrorCode::CannotParseText)
}

/**
 * [`parse_date_time`] with the error `trailing` for more text after the date and time,
 * as for a date: a quoted value inside an array or a tuple fails there on its missing
 * closing quote (`CANNOT_PARSE_INPUT_ASSERTION_FAILED`).
 *
 * # Errors
 *
 * `CANNOT_PARSE_DATETIME` as for [`parse_date_time`]; `trailing` when more text follows.
 */
pub(crate) fn read_date_time(text: &[u8], zone: &TimeZone, trailing: ErrorCode) -> Result<i64> {
    Ok(read_best_effort(
        text,
        zone,
        false,
        false,
        wall_now(),
        "DateTime",
        Some(trailing),
    )?
    .seconds
    .clamp(0, DATE_TIME_MAX_SECONDS))
}

/**
 * The best-effort reading of `text`, read as `type_name`: of the whole text, or with
 * `trailing` `None` of the date and time it begins with.
 *
 * # Errors
 *
 * `CANNOT_PARSE_DATETIME` when `text` does not begin with a date and time; the code in
 * `trailing` when one ends before the text does. A date that is no calendar day fails
 * as the former even with text after it, which checks the date first.
 */
fn read_best_effort(
    text: &[u8],
    zone: &TimeZone,
    want_fraction: bool,
    us: bool,
    now: i64,
    type_name: &str,
    trailing: Option<ErrorCode>,
) -> Result<BestEffort> {
    let parsed = best_effort(text, zone, want_fraction, false, us, now)
        .ok_or_else(|| parse_error(ErrorCode::CannotParseDatetime, text, type_name))?;
    match trailing {
        Some(code) if parsed.end < text.len() => Err(parse_error(code, text, type_name)),
        _ => Ok(parsed),
    }
}

/** Parse `text` with the ordinary or US best-effort order at a statement timestamp. */
pub fn parse_best_effort(text: &[u8], zone: &TimeZone, us: bool, now: i64) -> Result<i64> {
    Ok(read_best_effort(
        text,
        zone,
        false,
        us,
        now,
        "DateTime",
        Some(ErrorCode::CannotParseText),
    )?
    .seconds
    .clamp(0, DATE_TIME_MAX_SECONDS))
}

fn wall_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs() as i64)
}

/**
 * Parse the whole of `text` as a `DateTime64(precision)` in `zone`, returning ticks of
 * 10^-precision seconds. Fraction digits beyond the precision are cut.
 *
 * # Errors
 *
 * - `CANNOT_PARSE_DATETIME`, `CANNOT_PARSE_TEXT` — as for [`parse_date_time`].
 * - `DECIMAL_OVERFLOW` — the instant does not fit the 64-bit tick count (after
 *   2262-04-11 at precision 9).
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{time::{parse_date_time64, TimeZone}, ErrorCode};
 *
 * let utc = TimeZone::utc();
 * assert_eq!(parse_date_time64(b"2024-01-05 10:20:30.123456", 3, &utc).unwrap(), 1_704_450_030_123);
 * assert_eq!(parse_date_time64(b"1704450030.5", 3, &utc).unwrap(), 1_704_450_030_500);
 * assert_eq!(parse_date_time64(b"1969-12-31 23:59:59.5", 1, &utc).unwrap(), -5);
 * assert_eq!(parse_date_time64(b"2300-01-01", 9, &utc).unwrap_err().error_code(), ErrorCode::DecimalOverflow);
 * ```
 */
pub fn parse_date_time64(text: &[u8], precision: u8, zone: &TimeZone) -> Result<i64> {
    read_date_time64(text, precision, zone, Some(ErrorCode::CannotParseText))
}

/**
 * [`parse_date_time64`] with the error `trailing` for more text after the date and
 * time, as [`read_date_time`] is for `DateTime`. With `trailing` `None` the text after
 * the date and time is ignored, as the engine's date arithmetic over a string ignores
 * it: `'2024-01-05 10:20:30;' + INTERVAL 1 DAY` moves 2024-01-05 10:20:30.
 *
 * # Errors
 *
 * As [`parse_date_time64`], with the code in `trailing` for the text after the value.
 */
pub(crate) fn read_date_time64(
    text: &[u8],
    precision: u8,
    zone: &TimeZone,
    trailing: Option<ErrorCode>,
) -> Result<i64> {
    let parsed = read_best_effort(text, zone, true, false, wall_now(), "DateTime64", trailing)?;
    let (fraction, digits) = parsed.fraction;
    let fraction = if digits > precision {
        fraction / ticks_per_second(digits - precision)
    } else {
        fraction * ticks_per_second(precision - digits)
    };
    parsed
        .seconds
        .checked_mul(ticks_per_second(precision))
        .and_then(|t| t.checked_add(fraction))
        .ok_or_else(|| {
            Error::new(
                ErrorCode::DecimalOverflow,
                format!(
                    "{} is out of the range of DateTime64({precision})",
                    quote(text)
                ),
            )
        })
}

/**
 * Parse the whole of `text` as a `Time`, returning signed seconds with the magnitude
 * saturated at 999:59:59.
 *
 * # Errors
 *
 * * `CANNOT_PARSE_DATETIME` - `text` does not begin with a time in the syntax of the
 *   module documentation.
 * * `CANNOT_PARSE_TEXT` - more text follows the time (a fraction included).
 *
 * # Examples
 *
 * ```
 * use coordinator_types::time::parse_time;
 *
 * assert_eq!(parse_time(b"10:20:30").unwrap(), 37_230);
 * assert_eq!(parse_time(b"-10:20").unwrap(), -620); // MM:SS
 * assert_eq!(parse_time(b"25:61:61").unwrap(), 93_721);
 * assert_eq!(parse_time(b"999:99:99").unwrap(), 3_599_999);
 * assert!(parse_time(b"10:20:30.5").is_err());
 * ```
 */
pub fn parse_time(text: &[u8]) -> Result<i64> {
    read_time(text, ErrorCode::CannotParseText)
}

/**
 * [`parse_time`] with the error `trailing` for more text after the time:
 * `CANNOT_PARSE_TEXT` for a whole text, `CANNOT_PARSE_INPUT_ASSERTION_FAILED` inside
 * quotes, where the closing quote must follow the time.
 *
 * # Errors
 *
 * `CANNOT_PARSE_DATETIME` when `text` does not begin with a time; `trailing` when more
 * text follows it.
 */
pub(crate) fn read_time(text: &[u8], trailing: ErrorCode) -> Result<i64> {
    let (negative, seconds, end) = read_clock(text)
        .ok_or_else(|| parse_error(ErrorCode::CannotParseDatetime, text, "Time"))?;
    if end != text.len() {
        return Err(parse_error(trailing, text, "Time"));
    }
    Ok(if negative { -seconds } else { seconds })
}

/**
 * Parse the whole of `text` as a `Time64(precision)`, returning signed ticks. The
 * fraction after the clock is optional and digits beyond the precision are cut; the
 * whole seconds saturate at 999:59:59 before the fraction is added.
 *
 * # Errors
 *
 * As for [`parse_time`]; a fraction is part of the time.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::time::parse_time64;
 *
 * assert_eq!(parse_time64(b"10:20:30.5", 3).unwrap(), 37_230_500);
 * assert_eq!(parse_time64(b"-00:00:00.5", 3).unwrap(), -500);
 * assert_eq!(parse_time64(b"5.123456", 3).unwrap(), 5_123);
 * assert_eq!(parse_time64(b"10:20:30.", 3).unwrap(), 37_230_000);
 * ```
 */
pub fn parse_time64(text: &[u8], precision: u8) -> Result<i64> {
    read_time64(text, precision, ErrorCode::CannotParseText)
}

/**
 * [`parse_time64`] with the error `trailing` for more text after the time, as for
 * [`read_time`].
 *
 * # Errors
 *
 * `CANNOT_PARSE_DATETIME` when `text` does not begin with a time; `trailing` when more
 * text follows it.
 */
pub(crate) fn read_time64(text: &[u8], precision: u8, trailing: ErrorCode) -> Result<i64> {
    let (negative, seconds, mut pos) = read_clock(text)
        .ok_or_else(|| parse_error(ErrorCode::CannotParseDatetime, text, "Time64"))?;
    let mut fraction = 0i64;
    if text.get(pos) == Some(&b'.') {
        pos += 1;
        let start = pos;
        while pos < text.len() && text[pos].is_ascii_digit() {
            pos += 1;
        }
        for i in 0..precision as usize {
            let d = text
                .get(start + i)
                .filter(|_| start + i < pos)
                .map_or(0, |b| (b - b'0') as i64);
            fraction = fraction * 10 + d;
        }
    }
    if pos != text.len() {
        return Err(parse_error(trailing, text, "Time64"));
    }
    let magnitude = seconds * ticks_per_second(precision) + fraction;
    Ok(if negative { -magnitude } else { magnitude })
}

/**
 * Read `[-]` and the longest clock form that matches at the start of `text`, in
 * The engine's order: `HHH:MM:SS`, `HH:MM:SS`, `H:MM:SS`, `MM:SS`, `M:SS`, `SS`, `S`.
 *
 * # Returns
 *
 * The sign, the seconds saturated at [`TIME_MAX_SECONDS`], and the position after the
 * clock; `None` when no form matches.
 */
fn read_clock(text: &[u8]) -> Option<(bool, i64, usize)> {
    let negative = text.first() == Some(&b'-');
    let start = negative as usize;
    let s = &text[start..];
    // Each form is a pattern of field widths separated by ':'.
    const FORMS: [&[usize]; 7] = [
        &[3, 2, 2],
        &[2, 2, 2],
        &[1, 2, 2],
        &[2, 2],
        &[1, 2],
        &[2],
        &[1],
    ];
    for form in FORMS {
        let mut pos = 0;
        let mut fields = [0i64; 3];
        let matched = form.iter().enumerate().all(|(i, &width)| {
            if i > 0 {
                if s.get(pos) != Some(&b':') {
                    return false;
                }
                pos += 1;
            }
            let digits = s
                .get(pos..pos + width)
                .filter(|d| d.iter().all(u8::is_ascii_digit));
            let Some(digits) = digits else { return false };
            fields[i] = digits.iter().fold(0, |v, &d| v * 10 + (d - b'0') as i64);
            pos += width;
            true
        });
        if matched {
            // Right-align the fields: a two-field form is minutes and seconds.
            let n = form.len();
            let (h, m, sec) = match n {
                3 => (fields[0], fields[1], fields[2]),
                2 => (0, fields[0], fields[1]),
                _ => (0, 0, fields[0]),
            };
            return Some((
                negative,
                (h * 3600 + m * 60 + sec).min(TIME_MAX_SECONDS),
                start + pos,
            ));
        }
    }
    None
}

/** A date and time read by [`best_effort`]. */
struct BestEffort {
    /** Whole seconds since the epoch (floor, so the fraction is never negative). */
    seconds: i64,
    /** The fraction digits read, as their value and their count (at most 18). */
    fraction: (i64, u8),
    /** Whether the text has a fraction of a second, even one without digits (`10:00:00.`). */
    fractional: bool,
    /**
     * The length of the text read. the engine's reader stops at a byte no form takes
     * after a complete value (`;` after a time, `x` after a Unix timestamp), and its
     * caller then finds the text not wholly read; a shorter `end` is that case.
     */
    end: usize,
}

/**
 * The type the engine's schema inference gives a JSON string that holds a date and
 * time (`tryInferDateTimeOrDateTime64`), read in UTC by the strict best-effort reader:
 * a `DateTime` for a whole second from 1970 through 2106-02-07 06:28:15, else a
 * `DateTime64(9)` when the instant fits its ticks; `None` for a text that is no date
 * and time this way, or one out of both ranges.
 *
 * The strict reader is [`parse_date_time`]'s with a date required in full (year,
 * month, and day; `12:00` and `Jan 1` are not), only `-`, `/`, and `:` between the
 * parts of a numeric date, and none of the undelimited forms (`20240105`, a Unix
 * timestamp).
 *
 * # Examples
 *
 * ```ignore
 * assert_eq!(infer_date_time(b"2024-01-05 10:20:30"), Some(DataType::DateTime(None)));
 * assert_eq!(infer_date_time(b"2024-01-05 10:20:30.5"), Some(DataType::DateTime64(9, None)));
 * assert_eq!(infer_date_time(b"2024.01.05"), None);
 * ```
 */
pub fn infer_date_time(text: &[u8]) -> Option<crate::DataType> {
    let parsed = best_effort(text, &TimeZone::utc(), true, true, false, wall_now())
        .filter(|p| p.end == text.len())?;
    if !parsed.fractional && (0..=DATE_TIME_MAX_SECONDS).contains(&parsed.seconds) {
        return Some(crate::DataType::DateTime(None));
    }
    let (fraction, digits) = parsed.fraction;
    let fraction_ns = if digits > 9 {
        fraction / ticks_per_second(digits - 9)
    } else {
        fraction * ticks_per_second(9 - digits)
    };
    parsed
        .seconds
        .checked_mul(ticks_per_second(9))
        .and_then(|t| t.checked_add(fraction_ns))?;
    Some(crate::DataType::DateTime64(9, None))
}

/** A byte cursor over the text being read. */
struct Cursor<'a> {
    text: &'a [u8],
    pos: usize,
}

impl Cursor<'_> {
    fn peek(&self) -> Option<u8> {
        self.text.get(self.pos).copied()
    }

    fn eof(&self) -> bool {
        self.pos >= self.text.len()
    }

    /** Consume `c` when it is next. */
    fn check(&mut self, c: u8) -> bool {
        let next = self.peek() == Some(c);
        self.pos += next as usize;
        next
    }

    /** Consume up to `out.len()` digits into `out` as values 0..=9; returns how many. */
    fn digits(&mut self, out: &mut [u8]) -> usize {
        let mut n = 0;
        while n < out.len()
            && let Some(b) = self.peek().filter(u8::is_ascii_digit)
        {
            out[n] = b - b'0';
            n += 1;
            self.pos += 1;
        }
        n
    }

    /** Consume up to `out.len()` ASCII letters into `out`; returns how many. */
    fn letters(&mut self, out: &mut [u8]) -> usize {
        let mut n = 0;
        while n < out.len()
            && let Some(b) = self.peek().filter(u8::is_ascii_alphabetic)
        {
            out[n] = b;
            n += 1;
            self.pos += 1;
        }
        n
    }
}

/** The number spelled by the digit values `digits`. */
fn number(digits: &[u8]) -> i64 {
    digits.iter().fold(0, |v, &d| v * 10 + d as i64)
}

/** The month (1..=12) whose English name starts with the three letters of `word`, any case. */
fn month_of(word: &[u8]) -> Option<u8> {
    const MONTHS: [&[u8; 3]; 12] = [
        b"jan", b"feb", b"mar", b"apr", b"may", b"jun", b"jul", b"aug", b"sep", b"oct", b"nov",
        b"dec",
    ];
    let prefix = word.get(..3)?;
    MONTHS
        .iter()
        .position(|m| prefix.eq_ignore_ascii_case(&m[..]))
        .map(|i| i as u8 + 1)
}

/** Whether `word` is the full English name of a month or a weekday, any case. */
fn is_full_name(word: &[u8]) -> bool {
    const NAMES: [&str; 18] = [
        "january",
        "february",
        "march",
        "april",
        "june",
        "july",
        "august",
        "september",
        "october",
        "november",
        "december",
        "monday",
        "tuesday",
        "wednesday",
        "thursday",
        "friday",
        "saturday",
        "sunday",
    ];
    NAMES
        .iter()
        .any(|name| word.eq_ignore_ascii_case(name.as_bytes()))
}

/**
 * The engine's `parse_datetime_auto` over the whole of `text`, with `zone` the zone
 * of wall-clock times without an explicit offset. With `want_fraction`, fraction
 * digits are collected (`DateTime64`); without, they are skipped (`DateTime`), and a
 * fraction after a 9- or 10-digit timestamp is left unread, which fails the parse.
 *
 * # Returns
 *
 * `None` when the text does not begin with a date and time this reader takes; else the
 * date and time with the length of the text it read ([`BestEffort::end`]), which
 * callers compare with the whole.
 */
fn best_effort(
    text: &[u8],
    zone: &TimeZone,
    want_fraction: bool,
    strict: bool,
    us: bool,
    now: i64,
) -> Option<BestEffort> {
    let mut c = Cursor { text, pos: 0 };
    let mut fraction = (0i64, 0u8);
    // An explicit year is `Some`, including `Some(0)`: `0000` means year 0 rather
    // than an omitted year.
    let mut year: Option<i64> = None;
    let (mut month, mut day, mut hour, mut minute, mut second) = (0i64, 0i64, 0i64, 0i64, 0i64);
    let mut has_time = false;
    let mut has_fraction = false;
    let mut has_offset = false;
    let mut offset_negative = false;
    let (mut offset_hour, mut offset_minute) = (0i64, 0i64);
    let (mut is_am, mut is_pm) = (false, false);
    let mut has_comma_between_date_and_time = false;
    let mut digits = [0u8; 19];

    // A Unix timestamp: the first ten digits are seconds, `extra` digits after them a
    // fraction. The reading ends with it.
    let timestamp = |digits: &[u8], whole: usize, extra: usize, fraction: (i64, u8), end: usize| {
        let fraction = if want_fraction && extra > 0 {
            (number(&digits[whole..whole + extra]), extra as u8)
        } else {
            fraction
        };
        Some(BestEffort {
            seconds: number(&digits[..whole]),
            fraction,
            fractional: extra > 0,
            end,
        })
    };

    while !c.eof() {
        if ((year.is_some() && !has_time) || (year.is_none() && has_time)) && c.check(b',') {
            has_comma_between_date_and_time = true;
            if c.eof() {
                break;
            }
        }

        let mut n = 0;
        if year.is_none() || !has_time {
            n = c.digits(&mut digits);
            let bare = year.is_none() && !has_time;
            match n {
                // The strict reader takes no undelimited form.
                9 | 10 | 13 | 16 | 19 | 14 | 8 | 6 if strict => return None,
                13 | 16 | 19 if bare => {
                    return timestamp(&digits, 10, n - 10, fraction, c.pos);
                }
                9 | 10 if bare => {
                    if want_fraction && c.check(b'.') {
                        let mut more = [0u8; 18];
                        let count = c.digits(&mut more);
                        while c.peek().is_some_and(|b| b.is_ascii_digit()) {
                            c.pos += 1;
                        }
                        fraction = (number(&more[..count]), count as u8);
                    }
                    return timestamp(&digits, n, 0, fraction, c.pos);
                }
                14 if bare => {
                    // YYYYMMDDhhmmss
                    year = Some(number(&digits[..4]));
                    month = number(&digits[4..6]);
                    day = number(&digits[6..8]);
                    hour = number(&digits[8..10]);
                    minute = number(&digits[10..12]);
                    second = number(&digits[12..14]);
                    has_time = true;
                }
                8 if year.is_none() => {
                    // YYYYMMDD
                    year = Some(number(&digits[..4]));
                    month = number(&digits[4..6]);
                    day = number(&digits[6..8]);
                }
                6 => {
                    // YYYYMM or hhmmss
                    if year.is_none() && month == 0 {
                        year = Some(number(&digits[..4]));
                        month = number(&digits[4..6]);
                    } else if !has_time {
                        hour = number(&digits[..2]);
                        minute = number(&digits[2..4]);
                        second = number(&digits[4..6]);
                        has_time = true;
                    } else {
                        return None;
                    }
                }
                4 if year.is_none() => {
                    // YYYY, YYYY*MM, YYYY*MM*DD, YYYY*M, YYYY*M*DD, YYYY*M*D
                    year = Some(number(&digits[..4]));
                    if let Some(delimiter) = c.peek() {
                        if delimiter < 0x20 || matches!(delimiter, b',' | b';' | b'\'' | b'"') {
                            break;
                        }
                        if month != 0 {
                            continue;
                        }
                        if strict && !matches!(delimiter, b'-' | b'/' | b':') {
                            return None;
                        }
                        c.pos += 1;
                        match c.digits(&mut digits) {
                            k @ (1 | 2) => month = number(&digits[..k]),
                            _ if delimiter == b' ' => continue,
                            _ => return None,
                        }
                        // The day follows the same delimiter only.
                        if day == 0 && c.check(delimiter) {
                            match c.digits(&mut digits) {
                                k @ (1 | 2) => day = number(&digits[..k]),
                                _ if delimiter == b' ' => continue,
                                _ => return None,
                            }
                        }
                    }
                }
                1 | 2 => {
                    // hh:mm:ss, hh:mm, hh after a day, DD/MM/YYYY, DD.MM.YY, DD-MM-YYYY, DD
                    let value = number(&digits[..n]);
                    if c.check(b':') {
                        if has_time {
                            return None;
                        }
                        hour = value;
                        has_time = true;
                        match c.digits(&mut digits) {
                            k @ (1 | 2) => minute = number(&digits[..k]),
                            _ => return None,
                        }
                        if c.check(b':') {
                            match c.digits(&mut digits) {
                                k @ (1 | 2) => second = number(&digits[..k]),
                                _ => return None,
                            }
                        }
                    } else if c.check(b',') {
                        if month != 0 && day == 0 {
                            day = value;
                        }
                    } else if c.check(b'/') || (!strict && c.check(b'.')) || c.check(b'-') {
                        if day != 0 || month != 0 {
                            return None;
                        }
                        let mut month_in_letters = false;
                        match c.digits(&mut digits) {
                            k @ (1 | 2) => {
                                let second_num = number(&digits[..k]);
                                if us {
                                    month = value;
                                    day = second_num;
                                } else {
                                    day = value;
                                    month = second_num;
                                }
                            }
                            0 => {
                                month_in_letters = true;
                                let mut word = [0u8; 9];
                                let len = c.letters(&mut word);
                                if len < 3 {
                                    return None;
                                }
                                // A leading number followed by a named month (e.g. `05-Jan-2024`)
                                // is always the day, even under US numeric month-first ordering.
                                day = value;
                                month = month_of(&word[..len])? as i64;
                                if c.peek().is_some_and(|b| b.is_ascii_alphabetic())
                                    || (len > 3 && !is_full_name(&word[..len]))
                                {
                                    return None;
                                }
                            }
                            _ => return None,
                        }
                        if !us && month > 12 {
                            std::mem::swap(&mut month, &mut day);
                        }
                        if c.check(b'/') || (!strict && c.check(b'.')) || c.check(b'-') {
                            month_in_letters = false;
                            if year.is_some() {
                                return None;
                            }
                            year = Some(match c.digits(&mut digits) {
                                4 => number(&digits[..4]),
                                2 => {
                                    let yy = number(&digits[..2]);
                                    if yy >= 70 { 1900 + yy } else { 2000 + yy }
                                }
                                _ => return None,
                            });
                        }
                        // The engine's digit count is that of the month here, so the
                        // token after a month name is read in this same round.
                        if month_in_letters {
                            n = 0;
                        }
                    } else if day != 0 {
                        hour = value;
                    } else {
                        day = value;
                    }
                }
                0 => {}
                _ => return None,
            }
        }

        if n == 0 {
            let Some(b) = c.peek() else { break };
            if b == b' ' || (b == b'T' && year.is_some() && !has_time) {
                c.pos += 1;
            } else if b == b'Z' {
                c.pos += 1;
                has_offset = true;
            } else if b == b'.' {
                if !has_time || has_fraction {
                    return None;
                }
                has_fraction = true;
                c.pos += 1;
                let count = c.digits(&mut digits[..18]);
                while c.peek().is_some_and(|b| b.is_ascii_digit()) {
                    c.pos += 1;
                }
                if want_fraction {
                    fraction = (number(&digits[..count]), count as u8);
                }
            } else if b == b'+' || b == b'-' {
                c.pos += 1;
                let k = c.digits(&mut digits);
                if k == 6 && !has_time && year.is_some() && month != 0 && day != 0 {
                    // +hhmmss after a date is a time, not an offset.
                    hour = number(&digits[..2]);
                    minute = number(&digits[2..4]);
                    second = number(&digits[4..6]);
                    has_time = true;
                } else {
                    has_offset = true;
                    offset_negative = b == b'-';
                    match k {
                        4 => {
                            (offset_hour, offset_minute) =
                                (number(&digits[..2]), number(&digits[2..4]))
                        }
                        3 => {
                            (offset_hour, offset_minute) =
                                (number(&digits[..1]), number(&digits[1..3]))
                        }
                        1 | 2 => offset_hour = number(&digits[..k]),
                        _ => return None,
                    }
                    if k < 3 && c.check(b':') {
                        match c.digits(&mut digits) {
                            m @ (1 | 2) => offset_minute = number(&digits[..m]),
                            _ => return None,
                        }
                    }
                }
            } else {
                let mut word = [0u8; 10];
                let len = c.letters(&mut word[..3]);
                match len {
                    0 => break,
                    1 => return None,
                    2 => {
                        if !word[1].eq_ignore_ascii_case(&b'm') {
                            return None;
                        }
                        match word[0].to_ascii_lowercase() {
                            b'a' => is_am = true,
                            b'p' => is_pm = true,
                            _ => return None,
                        }
                    }
                    _ => {
                        let prefix = &word[..3];
                        let mut is_weekday = false;
                        if let Some(m) = month_of(prefix) {
                            month = m as i64;
                        } else if prefix.eq_ignore_ascii_case(b"utc")
                            || prefix.eq_ignore_ascii_case(b"gmt")
                        {
                            has_offset = true;
                        } else if prefix.eq_ignore_ascii_case(b"msk") {
                            has_offset = true;
                            offset_hour = 3;
                        } else if prefix.eq_ignore_ascii_case(b"msd") {
                            has_offset = true;
                            offset_hour = 4;
                        } else if [b"mon", b"tue", b"wed", b"thu", b"fri", b"sat", b"sun"]
                            .iter()
                            .any(|d| prefix.eq_ignore_ascii_case(&d[..]))
                        {
                            is_weekday = true;
                        } else {
                            return None;
                        }
                        // The rest of the word: "March" after "Mar", "Monday" after "Mon".
                        let rest = c.letters(&mut word[3..]);
                        if c.peek().is_some_and(|b| b.is_ascii_alphabetic())
                            || (rest > 0 && !is_full_name(&word[..3 + rest]))
                        {
                            return None;
                        }
                        // RFC 2822: "Fri, 05 Jan 2024".
                        if is_weekday {
                            c.check(b',');
                        }
                    }
                }
            }
        }
    }

    if has_comma_between_date_and_time && (!has_time || year.is_none() || month == 0 || day == 0) {
        return None;
    }
    if year.is_none() && month == 0 && day == 0 && !has_time {
        return None;
    }
    // Strict schema inference requires an explicit nonzero year, month, and day.
    if strict && (year.unwrap_or(0) == 0 || month == 0 || day == 0) {
        return None;
    }
    day = day.max(1);
    month = month.max(1);
    let year = match year {
        Some(year) => year,
        None => year_of_undated(month, day, zone, now),
    };
    if month > 12 || day > days_in_month(year, month as u8) as i64 {
        return None;
    }
    if is_am && hour == 12 {
        hour = 0;
    }
    if is_pm && hour < 12 {
        hour += 12;
    }
    let local =
        days_from_civil(year, month, day) * SECONDS_PER_DAY + hour * 3600 + minute * 60 + second;
    let seconds = if has_offset {
        let offset = offset_hour * 3600 + offset_minute * 60;
        if offset_negative {
            local + offset
        } else {
            local - offset
        }
    } else {
        zone.local_to_utc(local)
    };
    Some(BestEffort {
        seconds,
        fraction,
        fractional: has_fraction,
        end: c.pos,
    })
}

/**
 * The year of a date written without one: the current year in `zone`, or the previous
 * year when `month`-`day` of the current year is still in the future (so that a
 * syslog line "Dec 31 23:59:59" read on January 1 is last year's).
 */
fn year_of_undated(month: i64, day: i64, zone: &TimeZone, now: i64) -> i64 {
    let today = (now + zone.offset_at(now) as i64).div_euclid(SECONDS_PER_DAY);
    let current = CivilDate::from_days(today).year as i64;
    if days_from_civil(current, month, day) <= today {
        current
    } else {
        current - 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn date_text(days: i64) -> String {
        let mut out = Vec::new();
        write_date(days, &mut out);
        String::from_utf8(out).unwrap()
    }

    fn date_time64_text(ticks: i64, precision: u8, zone: &str) -> String {
        let mut out = Vec::new();
        write_date_time64(ticks, precision, &TimeZone::get(zone).unwrap(), &mut out);
        String::from_utf8(out).unwrap()
    }

    fn utc(text: &str) -> Option<i64> {
        parse_date_time(text.as_bytes(), &TimeZone::utc()).ok()
    }

    #[test]
    fn dates_write_with_four_digit_years() {
        assert_eq!(date_text(0), "1970-01-01");
        assert_eq!(date_text(DATE_MAX_DAY), "2149-06-06");
        assert_eq!(date_text(DATE32_MIN_DAY), "0000-01-01");
        assert_eq!(date_text(DATE32_MAX_DAY), "9999-12-31");
        assert_eq!(date_text(DATE32_DEFAULT_DAY), "1900-01-01");
        assert_eq!(date_text(DATE32_MIN_DAY - 1), "-0001-12-31");
    }

    #[test]
    fn date_times_write_in_their_zone() {
        assert_eq!(
            date_time64_text(1_704_450_030_123, 3, "UTC"),
            "2024-01-05 10:20:30.123"
        );
        assert_eq!(date_time64_text(-1, 3, "UTC"), "1969-12-31 23:59:59.999");
        assert_eq!(
            date_time64_text(-62_167_219_200, 0, "UTC"),
            "0000-01-01 00:00:00"
        );
        assert_eq!(
            date_time64_text(1_704_450_030, 0, "Etc/GMT+5"),
            "2024-01-05 05:20:30"
        );
        assert_eq!(
            date_time64_text(DATE_TIME_MAX_SECONDS, 0, "UTC"),
            "2106-02-07 06:28:15"
        );
    }

    #[test]
    fn dates_read_like_reference() {
        let date = |s: &str| parse_date(s.as_bytes()).map_err(|e| e.error_code());
        assert_eq!(date("2024-01-05"), Ok(19_727));
        assert_eq!(date("2024.01.05"), Ok(19_727));
        assert_eq!(date("20240105"), Ok(19_727));
        assert_eq!(date("2024-1-5"), Ok(19_727));
        assert_eq!(date("2024-01-05T10:20:30"), Ok(19_727));
        assert_eq!(date("2024-01-05 10:20:30.5"), Ok(19_727));
        assert_eq!(date("2024-02-30"), Ok(19_783)); // 2024-03-01
        assert_eq!(date("2149-06-07"), Ok(DATE_MAX_DAY));
        assert_eq!(date("0000-01-01"), Ok(0));
        assert_eq!(date("2024-01-0"), Ok(0)); // day 0 is invalid
        assert_eq!(date("2024-1-05"), Ok(19_727));
        // No date at the start, and a date followed by more text, as the engine reports them.
        for bad in ["", "2024", "24-01-05", " 2024-01-05", "2024-001-05"] {
            assert_eq!(date(bad), Err(ErrorCode::CannotParseDate), "{bad:?}");
        }
        for bad in [
            "2024-01-05 ",
            "2024-01-05x",
            "2024-01-05 10:20",
            "2024-01-05 10:20:30Z",
            "2024-01-5x",
        ] {
            assert_eq!(date(bad), Err(ErrorCode::CannotParseText), "{bad:?}");
        }
        assert_eq!(parse_date32(b"9999-12-31").unwrap(), DATE32_MAX_DAY);
        assert_eq!(parse_date32(b"2024-01-00").unwrap(), DATE32_DEFAULT_DAY);
    }

    #[test]
    fn date_times_read_best_effort() {
        let at = 1_704_450_030; // 2024-01-05 10:20:30 UTC
        for text in [
            "2024-01-05 10:20:30",
            "2024-01-05T10:20:30",
            " 2024-01-05  10:20:30 ",
            "2024-01-05 10:20:30Z",
            "2024-01-05 10:20:30.999",
            "2024-01-05T13:20:30+03:00",
            "2024-01-05T15:50:30.123+0530",
            "2024-01-05 05:20:30 -05",
            "2024-01-05 13:20:30 MSK",
            "20240105102030",
            "1704450030",
            "1704450030123",
            "Fri, 05 Jan 2024 10:20:30 GMT",
            "5 Jan 2024 10:20:30 AM",
            "05.01.2024 10:20:30",
            "2024-01-05 10:20:30 UTC",
            "January 5 2024 10:20:30",
        ] {
            assert_eq!(utc(text), Some(at), "{text:?}");
        }
        assert_eq!(utc("5 Jan 2024 10:20:30 PM"), Some(at + 12 * 3600));
        assert_eq!(utc("2024-01-05"), Some(1_704_412_800));
        assert_eq!(utc("12/31/2024"), utc("2024-12-31"));
        assert_eq!(utc("05.01.24"), utc("2024-01-05"));
        assert_eq!(utc("2024-01-05 25:61:61"), Some(1_704_506_521)); // rolls to 2024-01-06 02:02:01
        assert_eq!(utc("2024-00-05 00:00:00"), utc("2024-01-05"));
        assert_eq!(utc("170445003"), Some(170_445_003));
        assert_eq!(utc("1960-01-01 00:00:00"), Some(0));
        assert_eq!(utc("2107-01-01 00:00:00"), Some(DATE_TIME_MAX_SECONDS));
        assert_eq!(utc("0000-01-01 00:00:00"), Some(0));
        // Every expected code is for the same CAST: a value followed by
        // more text is CANNOT_PARSE_TEXT, any other failure CANNOT_PARSE_DATETIME.
        let code = |text: &str| {
            parse_date_time(text.as_bytes(), &TimeZone::utc()).map_err(|e| e.error_code())
        };
        for bad in [
            "",
            "12345",
            "-1",
            "99999999999",
            "2024-02-30 00:00:00",
            "2024-13-01 00:00:00",
            "2024/01/05 10.20.30",
            "2024-01-0510:20:30",
            "Married 5 2024",
            "x",
            "2024-02-30;",
        ] {
            assert_eq!(code(bad), Err(ErrorCode::CannotParseDatetime), "{bad:?}");
        }
        for bad in [
            "1704450030.5",
            "2024 10:20",
            "0123456789abcdef",
            "2024;",
            "12:00;",
            "2024-01-05 10:20:30#",
        ] {
            assert_eq!(code(bad), Err(ErrorCode::CannotParseText), "{bad:?}");
        }
    }

    #[test]
    fn undated_times_take_the_current_year() {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let year = CivilDate::from_days(now.div_euclid(SECONDS_PER_DAY)).year as i64;
        let jan1 = days_from_civil(year, 1, 1) * SECONDS_PER_DAY;
        assert_eq!(utc("10:20:30"), Some(jan1 + 37_230));
    }

    #[test]
    fn wall_clock_times_follow_the_zone() {
        let Ok(new_york) = TimeZone::get("America/New_York") else {
            return;
        };
        let read = |s: &str| parse_date_time(s.as_bytes(), &new_york).unwrap();
        // The gap: 02:30 does not exist on 2024-03-10 and reads as 01:30 EST.
        assert_eq!(read("2024-03-10 02:30:00"), 1_710_052_200);
        // The overlap: 01:30 happens twice on 2024-11-03; the first one is taken.
        assert_eq!(read("2024-11-03 01:30:00"), 1_730_611_800);
        let mut out = Vec::new();
        write_date_time(1_710_052_200, &new_york, &mut out);
        assert_eq!(out, b"2024-03-10 01:30:00");
    }

    #[test]
    fn date_time64_reads_fractions_and_range() {
        let utc = TimeZone::utc();
        let read =
            |s: &str, p| parse_date_time64(s.as_bytes(), p, &utc).map_err(|e| e.error_code());
        assert_eq!(read("2024-01-05 10:20:30.5", 3), Ok(1_704_450_030_500));
        assert_eq!(read("1704450030123456", 6), Ok(1_704_450_030_123_456));
        assert_eq!(read("1704450030123456789", 3), Ok(1_704_450_030_123));
        assert_eq!(read("1960-01-01 00:00:00.3", 1), Ok(-315_619_200 * 10 + 3));
        assert_eq!(read("0000-01-01 00:00:00", 0), Ok(-62_167_219_200));
        assert_eq!(read("9999-12-31 23:59:59", 0), Ok(253_402_300_799));
        assert_eq!(
            read("1234", 0),
            Ok(days_from_civil(1234, 1, 1) * SECONDS_PER_DAY)
        );
        assert_eq!(read("2262-04-12", 9), Err(ErrorCode::DecimalOverflow));
        assert_eq!(read(".5", 3), Err(ErrorCode::CannotParseDatetime));
        // Fractions longer than 19 digits are truncated to the requested precision.
        assert_eq!(
            read("2024-01-05 10:20:30.123456789012345678901234", 3),
            Ok(1_704_450_030_123)
        );
        assert_eq!(
            read("1704450030.123456789012345678901234", 3),
            Ok(1_704_450_030_123)
        );
        // Seconds alone fit i64 at scale 9, but adding .900000000 overflows i64.
        assert_eq!(infer_date_time(b"2262-04-11 23:47:16.900000000"), None);
        assert_eq!(
            infer_date_time(b"2262-04-11 23:47:16.854775807"),
            Some(crate::DataType::DateTime64(9, None))
        );
    }

    #[test]
    fn times_read_and_write() {
        let time = |s: &str| parse_time(s.as_bytes()).map_err(|e| e.error_code());
        assert_eq!(time("100:00:00"), Ok(360_000));
        assert_eq!(time("1:02:03"), Ok(3723));
        assert_eq!(time("001:02:03"), Ok(3723));
        assert_eq!(time("5"), Ok(5));
        assert_eq!(time("-5"), Ok(-5));
        // No time at the start, and a time followed by more text, as the engine reports them.
        for bad in ["", "-", " 10:20:30", "-x"] {
            assert_eq!(time(bad), Err(ErrorCode::CannotParseDatetime), "{bad:?}");
        }
        for bad in ["1000:00:00", "123", "1:2:3", "10:20:30 "] {
            assert_eq!(time(bad), Err(ErrorCode::CannotParseText), "{bad:?}");
        }
        let time64 = |s: &str| parse_time64(s.as_bytes(), 3).map_err(|e| e.error_code());
        assert_eq!(time64("999:99:99.5"), Ok(3_599_999_500));
        assert_eq!(time64("-10:20:30.5"), Ok(-37_230_500));
        assert_eq!(time64(".5"), Err(ErrorCode::CannotParseDatetime));
        assert_eq!(time64("1:2:3"), Err(ErrorCode::CannotParseText));
        let mut out = Vec::new();
        write_time64(3_599_999_500, 3, &mut out);
        assert_eq!(out, b"999:59:59.500");
    }

    #[test]
    fn us_best_effort_preserves_day_before_named_month() {
        let utc = TimeZone::utc();
        assert_eq!(
            parse_best_effort(b"05-Jan-2024", &utc, true, 0).unwrap(),
            parse_date_time(b"2024-01-05 00:00:00", &utc).unwrap()
        );
        assert_eq!(
            parse_best_effort(b"25/Dec/2024 10:20:30", &utc, true, 0).unwrap(),
            parse_date_time(b"2024-12-25 10:20:30", &utc).unwrap()
        );
        assert_eq!(
            parse_best_effort(b"05/12/2024", &utc, true, 0).unwrap(),
            parse_date_time(b"2024-05-12 00:00:00", &utc).unwrap()
        );
        assert_eq!(
            parse_best_effort(b"31-Feb-2024", &utc, true, 0)
                .unwrap_err()
                .error_code(),
            ErrorCode::CannotParseDatetime
        );
    }

    #[test]
    fn parse_errors_quote_a_bounded_prefix() {
        let long = vec![b'x'; 100];
        let message = parse_date(&long).unwrap_err().message().to_string();
        assert_eq!(
            message,
            format!("Cannot parse '{}...' as Date", "x".repeat(64))
        );
    }
}
