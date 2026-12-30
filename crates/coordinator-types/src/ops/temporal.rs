/*!
 * Dates and times moved by numbers and intervals, and the operators between two of
 * them: `add_days`, `addSeconds`, `add_months`, ... (and `subtract*`)
 * as `+` and `-` call them, `DateTime64 - DateTime`, `Time64 - Time`, and
 * `Date + Time`.
 *
 * The rules are the engine's:
 *
 * - a number moves a `Date` or `Date32` by days and the other types by seconds; it is
 *   read as an `Int64`, a float truncated toward zero (NaN as 0), and a number outside
 *   `Int64` fails with `DECIMAL_OVERFLOW`;
 * - a move by days, weeks, months, quarters, or years keeps the wall-clock time of the
 *   value's zone; a month or year move ends on the last day of a shorter month
 *   (`2020-01-31 + 1 month` is `2020-02-29`);
 * - the narrow types wrap: a `Date` result is taken modulo 2^16 days, a `DateTime`
 *   modulo 2^32 seconds, a `Date32` and a `Time` modulo 2^32; a `DateTime` month or
 *   year move that ends before 1970 gives 1970-01-01 00:00:00, and a `Date` month or year
 *   move is first held to 1900-01-01..2299-12-31;
 * - a move by seconds or a sub-second unit of a sub-second value fails with
 *   `DECIMAL_OVERFLOW` when the ticks overflow `Int64`; a move by minutes or hours wraps;
 * - a string is read as a `DateTime64(3)` in the session zone from the date and time it
 *   begins with, the text after them ignored (`'2024-01-05 10:20:30;'`), and fails
 *   with `CANNOT_PARSE_DATETIME` when it begins with none.
 */

use crate::time::{
    CivilDate, SECONDS_PER_DAY, TimeZone, days_in_month, read_date_time64, ticks_per_second,
};
use crate::{ArithmeticOp, DataType, Error, ErrorCode, IntervalKind, Result, Value};

/** A date or time computation of `+` or `-`, planned from the operand types. */
#[derive(Debug)]
pub(crate) enum TemporalKernel {
    /** A date, time, or string moved by a number or an interval. */
    Move {
        value: Moved,
        unit: IntervalKind,
        delta: Delta,
        /** True for `-`: the delta is negated (wrapping) first. */
        subtract: bool,
        /** True when the date is the left operand. */
        value_left: bool,
    },
    /**
     * `DateTime64 - DateTime64`, `Time64 - Time`, and the like: the ticks of both at the
     * result's precision, subtracted as a `Decimal(18, P)`.
     */
    Difference { scale_left: i64, scale_right: i64 },
    /** `Date + Time`: the date's midnight in UTC plus the time. */
    DatePlusTime {
        date_left: bool,
        ticks_per_day: i64,
        narrow: bool,
    },
}

/** The type a moved value has, with what its move needs. */
#[derive(Debug)]
pub(crate) enum Moved {
    Date,
    Date32,
    DateTime(TimeZone),
    DateTime64(u8, TimeZone),
    Time,
    Time64(u8),
    /** A string read as a `DateTime64(3)` in the session zone. */
    String,
}

/** How a delta value reads as an `Int64`. */
#[derive(Debug, Clone, Copy)]
pub(crate) enum Delta {
    /** An interval's count or an integer of 64 bits or fewer. */
    Integer,
    /** A float, truncated toward zero. */
    Float,
}

impl TemporalKernel {
    /**
     * The move of `value` (a date, time, or string type) by `delta` (an interval or a
     * native number type), for `+` or `-`. `value_left` tells which operand is the value.
     * The caller has checked the pair with the operator's type rule.
     */
    pub(crate) fn moving(
        op: ArithmeticOp,
        value: &DataType,
        delta: &DataType,
        value_left: bool,
    ) -> TemporalKernel {
        let moved = match value {
            DataType::Date => Moved::Date,
            DataType::Date32 => Moved::Date32,
            DataType::DateTime(tz) => Moved::DateTime(TimeZone::or_session(tz.as_ref()).clone()),
            DataType::DateTime64(p, tz) => {
                Moved::DateTime64(*p, TimeZone::or_session(tz.as_ref()).clone())
            }
            DataType::Time => Moved::Time,
            DataType::Time64(p) => Moved::Time64(*p),
            _ => Moved::String,
        };
        let (unit, delta) = match delta {
            DataType::Interval(kind) => (*kind, Delta::Integer),
            number => {
                let unit = if matches!(moved, Moved::Date | Moved::Date32) {
                    IntervalKind::Day
                } else {
                    IntervalKind::Second
                };
                (
                    unit,
                    if number.is_float() {
                        Delta::Float
                    } else {
                        Delta::Integer
                    },
                )
            }
        };
        TemporalKernel::Move {
            value: moved,
            unit,
            delta,
            subtract: op == ArithmeticOp::Minus,
            value_left,
        }
    }

    /**
     * `a - b` of two sub-second values (or one and a whole-second value), whose result
     * is a `Decimal(18, P)` of the larger precision.
     */
    pub(crate) fn difference(a: &DataType, b: &DataType) -> TemporalKernel {
        let precision = |t: &DataType| match t {
            DataType::DateTime64(p, _) | DataType::Time64(p) => *p,
            _ => 0,
        };
        let p = precision(a).max(precision(b));
        TemporalKernel::Difference {
            scale_left: ticks_per_second(p - precision(a)),
            scale_right: ticks_per_second(p - precision(b)),
        }
    }

    /** `date + time` (either order), whose result is a `DateTime`, or a `DateTime64` of the time's precision. */
    pub(crate) fn date_plus_time(
        date_left: bool,
        date: &DataType,
        time: &DataType,
    ) -> TemporalKernel {
        let precision = match time {
            DataType::Time64(p) => *p,
            _ => 0,
        };
        TemporalKernel::DatePlusTime {
            date_left,
            ticks_per_day: SECONDS_PER_DAY * ticks_per_second(precision),
            narrow: *date == DataType::Date && *time == DataType::Time,
        }
    }

    /**
     * The result over the operand values `a` and `b`.
     *
     * # Errors
     *
     * `DECIMAL_OVERFLOW` for a delta outside `Int64` or ticks that overflow it, and
     * `CANNOT_PARSE_TEXT` for a string that is no `DateTime64`.
     */
    pub(crate) fn apply(&self, a: &Value, b: &Value) -> Result<Value> {
        match self {
            TemporalKernel::Move {
                value,
                unit,
                delta,
                subtract,
                value_left,
            } => {
                let (v, d) = if *value_left { (a, b) } else { (b, a) };
                let mut delta = read_delta(*delta, d)?;
                if *subtract {
                    delta = delta.wrapping_neg();
                }
                move_value(value, *unit, v, delta)
            }
            TemporalKernel::Difference {
                scale_left,
                scale_right,
            } => {
                let x = ticks(a).checked_mul(*scale_left);
                let y = ticks(b).checked_mul(*scale_right);
                match (x, y) {
                    (Some(x), Some(y)) => x
                        .checked_sub(y)
                        .map(Value::Int64)
                        .ok_or_else(decimal_overflow),
                    _ => Err(decimal_overflow()),
                }
            }
            TemporalKernel::DatePlusTime {
                date_left,
                ticks_per_day,
                narrow,
            } => {
                let (date, time) = if *date_left { (a, b) } else { (b, a) };
                let ticks = ticks(date)
                    .wrapping_mul(*ticks_per_day)
                    .wrapping_add(ticks(time));
                Ok(if *narrow {
                    Value::UInt64(ticks as u32 as u64)
                } else {
                    Value::Int64(ticks)
                })
            }
        }
    }
}

/** The ticks a date or time value holds: its days, seconds, or sub-second ticks. */
fn ticks(v: &Value) -> i64 {
    match v {
        Value::UInt64(x) => *x as i64,
        Value::Int64(x) => *x,
        _ => 0,
    }
}

/**
 * A delta value as an `Int64`:
 * floats truncate toward zero and NaN reads as 0.
 */
fn read_delta(delta: Delta, v: &Value) -> Result<i64> {
    let overflow = || Error::new(ErrorCode::DecimalOverflow, "Numeric overflow");
    match (delta, v) {
        (_, Value::Int64(x)) => Ok(*x),
        (_, Value::UInt64(x)) => i64::try_from(*x).map_err(|_| overflow()),
        (Delta::Float, Value::Float64(x)) => {
            // 2^63 is the first float above Int64's range; -2^63 is its minimum.
            if *x >= 9_223_372_036_854_775_808.0 || *x < -9_223_372_036_854_775_808.0 {
                return Err(overflow());
            }
            Ok(if x.is_nan() { 0 } else { *x as i64 })
        }
        _ => Ok(0),
    }
}

fn decimal_overflow() -> Error {
    Error::new(ErrorCode::DecimalOverflow, "Decimal math overflow")
}

/** `x * multiplier + delta`, failing with `DECIMAL_OVERFLOW` when a step overflows `Int64`. */
fn multiply_add(x: i64, multiplier: i64, delta: i64) -> Result<i64> {
    x.checked_mul(multiplier)
        .and_then(|m| m.checked_add(delta))
        .ok_or_else(decimal_overflow)
}

/** Seconds in one unit of a whole-second interval kind up to an hour. */
fn unit_seconds(unit: IntervalKind) -> i64 {
    match unit {
        IntervalKind::Minute => 60,
        IntervalKind::Hour => 3600,
        _ => 1,
    }
}

/** The calendar part of a move: days (weeks as seven), or months (quarters and years as months). */
enum Calendar {
    Days(i64),
    Months(i64),
    Years(i64),
}

impl Calendar {
    fn of(unit: IntervalKind, delta: i64) -> Option<Calendar> {
        Some(match unit {
            IntervalKind::Day => Calendar::Days(delta),
            IntervalKind::Week => Calendar::Days(delta.wrapping_mul(7)),
            IntervalKind::Month => Calendar::Months(delta),
            IntervalKind::Quarter => Calendar::Months(delta.wrapping_mul(3)),
            IntervalKind::Year => Calendar::Years(delta),
            _ => return None,
        })
    }

    /** The day number `days` moved: days add, months and years move the civil date and saturate its day. */
    fn move_days(&self, days: i64) -> i64 {
        match *self {
            Calendar::Days(n) => days.wrapping_add(n),
            Calendar::Months(n) => add_months(days, n),
            Calendar::Years(n) => add_years(days, n),
        }
    }

    /**
     * The day number `days` moved, a month or year move held to the engine's date
     * table (1900-01-01 to 2299-12-31), as the moves of a `Date` or a `DateTime` are.
     */
    fn move_days_in_table(&self, days: i64) -> i64 {
        let moved = self.move_days(days);
        if self.is_days() {
            moved
        } else {
            moved.clamp(TABLE_FIRST_DAY, TABLE_LAST_DAY)
        }
    }

    /**
     * The UTC instant `t` moved, keeping its wall-clock time in `zone`; with `in_table`,
     * the day is moved by [`Calendar::move_days_in_table`].
     */
    fn move_instant(&self, zone: &TimeZone, t: i64, in_table: bool) -> i64 {
        if zone.is_utc()
            && let Calendar::Days(n) = *self
        {
            return t.wrapping_add(n.wrapping_mul(SECONDS_PER_DAY));
        }
        let local = t.wrapping_add(i64::from(zone.offset_at(t)));
        let (day, second) = (
            local.div_euclid(SECONDS_PER_DAY),
            local.rem_euclid(SECONDS_PER_DAY),
        );
        let day = if in_table {
            self.move_days_in_table(day)
        } else {
            self.move_days(day)
        };
        let moved = day.wrapping_mul(SECONDS_PER_DAY).wrapping_add(second);
        if zone.is_utc() {
            moved
        } else {
            zone.local_to_utc(moved)
        }
    }

    fn is_days(&self) -> bool {
        matches!(self, Calendar::Days(_))
    }
}

/**
 * Months far enough to leave every representable date: a larger delta is held to it,
 * as the engine clamps it, so the civil arithmetic below cannot overflow.
 */
const MAX_MONTH_DELTA: i64 = 12 * 1_000_000;

/** Day number `days` moved by `months` civil months, the day saturated to the month's last. */
fn add_months(days: i64, months: i64) -> i64 {
    let date = CivilDate::from_days(days);
    let index = i64::from(date.year) * 12 + i64::from(date.month) - 1
        + months.clamp(-MAX_MONTH_DELTA, MAX_MONTH_DELTA);
    let (year, month) = (index.div_euclid(12), (index.rem_euclid(12) + 1) as u8);
    let day = date.day.min(days_in_month(year, month));
    CivilDate {
        year: year as i32,
        month,
        day,
    }
    .to_days()
}

/** Day number `days` moved by `years` civil years; February 29 becomes February 28 in a common year. */
fn add_years(days: i64, years: i64) -> i64 {
    let date = CivilDate::from_days(days);
    let year = i64::from(date.year) + years.clamp(-MAX_MONTH_DELTA / 12, MAX_MONTH_DELTA / 12);
    let day = date.day.min(days_in_month(year, date.month));
    CivilDate {
        year: year as i32,
        month: date.month,
        day,
    }
    .to_days()
}

/** The day numbers of 1900-01-01 and 2299-12-31, the range the engine's date table covers. */
const TABLE_FIRST_DAY: i64 = -25_567;
const TABLE_LAST_DAY: i64 = 120_529;

/** `v`, a value of `moved`, moved by `delta` units of `unit`. */
fn move_value(moved: &Moved, unit: IntervalKind, v: &Value, delta: i64) -> Result<Value> {
    let subsecond = unit.subsecond_precision();
    let calendar = Calendar::of(unit, delta);
    match moved {
        Moved::Date => {
            let d = ticks(v);
            Ok(match calendar {
                // Days and weeks wrap in the day count; a month or year move is held
                // to the date table, saturates to the epoch below it, and wraps above
                // 2149-06-06 (`DayNum` of a saturating subtraction, cast to UInt16).
                Some(c) if c.is_days() => Value::UInt64(c.move_days(d) as u16 as u64),
                Some(c) => Value::UInt64(c.move_days_in_table(d).max(0) as u16 as u64),
                // Seconds, minutes, and hours give a DateTime from the date's midnight in UTC.
                None => {
                    let seconds = (d as u64).wrapping_mul(SECONDS_PER_DAY as u64);
                    Value::UInt64(
                        seconds.wrapping_add((delta as u64).wrapping_mul(unit_seconds(unit) as u64))
                            as u32 as u64,
                    )
                }
            })
        }
        Moved::Date32 => {
            let d = ticks(v);
            Ok(match calendar {
                Some(c) => Value::Int64(c.move_days(d) as i32 as i64),
                // A DateTime64(3) from the date's midnight in UTC.
                None => {
                    let seconds = (d as u64).wrapping_mul(SECONDS_PER_DAY as u64);
                    let moved = seconds
                        .wrapping_add((delta as u64).wrapping_mul(unit_seconds(unit) as u64));
                    Value::Int64(moved.wrapping_mul(1000) as i64)
                }
            })
        }
        Moved::DateTime(zone) => {
            let t = ticks(v);
            if subsecond > 0 {
                return multiply_add(t, ticks_per_second(subsecond), delta).map(Value::Int64);
            }
            Ok(Value::UInt64(match calendar {
                Some(c) if c.is_days() => c.move_instant(zone, t, true) as u32 as u64,
                // A month or year move that ends before the epoch saturates to it.
                Some(c) => c.move_instant(zone, t, true).max(0) as u32 as u64,
                None => (t as u64)
                    .wrapping_add((delta as u64).wrapping_mul(unit_seconds(unit) as u64))
                    as u32 as u64,
            }))
        }
        Moved::DateTime64(p, zone) => move_ticks(*p, zone, unit, ticks(v), delta).map(Value::Int64),
        Moved::Time => {
            let t = ticks(v) as u64;
            Ok(Value::Int64(
                t.wrapping_add((delta as u64).wrapping_mul(unit_seconds(unit) as u64)) as i32
                    as i64,
            ))
        }
        Moved::Time64(p) => {
            move_ticks(*p, &TimeZone::utc(), unit, ticks(v), delta).map(Value::Int64)
        }
        Moved::String => {
            let t = read_date_time64(v.as_bytes().unwrap_or_default(), 3, &TimeZone::utc(), None)?;
            move_ticks(3, &TimeZone::utc(), unit, t, delta).map(Value::Int64)
        }
    }
}

/**
 * Ticks `t` of precision `p` moved by `delta` units: a finer unit raises the precision
 * to its own, seconds and finer units fail on overflow, minutes and hours wrap, and the
 * calendar units move the whole seconds and keep the fraction.
 */
fn move_ticks(p: u8, zone: &TimeZone, unit: IntervalKind, t: i64, delta: i64) -> Result<i64> {
    let multiplier = ticks_per_second(p);
    let subsecond = unit.subsecond_precision();
    if subsecond > 0 {
        return if p <= subsecond {
            multiply_add(t, ticks_per_second(subsecond - p), delta)
        } else {
            multiply_add(delta, ticks_per_second(p - subsecond), t)
        };
    }
    if let Some(c) = Calendar::of(unit, delta) {
        // Floor-divide so pre-epoch sub-second timestamps keep their true calendar second
        // and non-negative fractional offset (matching `write_date_time64`).
        let (whole, rem) = (t.div_euclid(multiplier), t.rem_euclid(multiplier));
        let moved = c.move_instant(zone, whole, false);
        return Ok((moved as u64)
            .wrapping_mul(multiplier as u64)
            .wrapping_add(rem as u64) as i64);
    }
    match unit {
        IntervalKind::Second => multiply_add(delta, multiplier, t),
        _ => {
            let step = (delta as u64)
                .wrapping_mul(unit_seconds(unit) as u64)
                .wrapping_mul(multiplier as u64);
            Ok((t as u64).wrapping_add(step) as i64)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::time::days_from_civil;

    #[test]
    fn months_saturate_the_day() {
        let day = |y, m, d| days_from_civil(y, m, d);
        assert_eq!(add_months(day(2020, 1, 31), 1), day(2020, 2, 29));
        assert_eq!(add_months(day(2020, 3, 31), -13), day(2019, 2, 28));
        assert_eq!(add_months(day(2020, 12, 15), 1), day(2021, 1, 15));
        assert_eq!(add_years(day(2020, 2, 29), 1), day(2021, 2, 28));
        assert_eq!(add_years(day(2020, 2, 29), 4), day(2024, 2, 29));
    }

    #[test]
    fn deltas_read_as_reference_converts_them() {
        assert_eq!(read_delta(Delta::Float, &Value::Float64(-1.7)).unwrap(), -1);
        assert_eq!(
            read_delta(Delta::Float, &Value::Float64(f64::NAN)).unwrap(),
            0
        );
        let overflow = read_delta(Delta::Float, &Value::Float64(9.3e18)).unwrap_err();
        assert_eq!(overflow.error_code(), ErrorCode::DecimalOverflow);
        assert!(read_delta(Delta::Integer, &Value::UInt64(u64::MAX)).is_err());
    }

    /** results: the text after the date and time is ignored. */
    #[test]
    fn a_string_moves_from_the_date_and_time_it_begins_with() {
        let plus_day = TemporalKernel::moving(
            ArithmeticOp::Plus,
            &DataType::String,
            &DataType::Interval(IntervalKind::Day),
            true,
        );
        let moved = |text: &str| {
            plus_day
                .apply(&Value::string(text), &Value::Int64(1))
                .map_err(|e| e.error_code())
        };
        assert_eq!(moved("1704450030x"), Ok(Value::Int64(1_704_536_430_000)));
        assert_eq!(moved("1704450030.5x"), Ok(Value::Int64(1_704_536_430_500)));
        assert_eq!(
            moved("2024-01-01 00:00:00;"),
            Ok(Value::Int64(1_704_153_600_000))
        );
        assert_eq!(moved("2024;"), Ok(Value::Int64(1_704_153_600_000)));
        for bad in ["", "abc", "2024-01-01x", "2024-02-30;"] {
            assert_eq!(moved(bad), Err(ErrorCode::CannotParseDatetime), "{bad:?}");
        }
    }

    #[test]
    fn pre_epoch_datetime64_calendar_moves_keep_true_second_and_fraction() {
        use crate::time::{parse_date_time64, write_date_time64};

        let utc = TimeZone::utc();
        let dt_type = DataType::DateTime64(3, Some(utc.clone()));
        let move_by = |text: &str, unit: IntervalKind, delta: i64| -> String {
            let ticks = parse_date_time64(text.as_bytes(), 3, &utc).unwrap();
            let kernel = TemporalKernel::moving(
                ArithmeticOp::Plus,
                &dt_type,
                &DataType::Interval(unit),
                true,
            );
            let Value::Int64(out_ticks) = kernel
                .apply(&Value::Int64(ticks), &Value::Int64(delta))
                .unwrap()
            else {
                unreachable!()
            };
            let mut out = Vec::new();
            write_date_time64(out_ticks, 3, &utc, &mut out);
            String::from_utf8(out).unwrap()
        };

        assert_eq!(
            move_by("1969-02-28 23:59:59.500", IntervalKind::Month, 1),
            "1969-03-28 23:59:59.500"
        );
        assert_eq!(
            move_by("1969-01-30 23:59:59.500", IntervalKind::Month, 1),
            "1969-02-28 23:59:59.500"
        );
        assert_eq!(
            move_by("1969-04-30 23:59:59.500", IntervalKind::Month, 1),
            "1969-05-30 23:59:59.500"
        );
        assert_eq!(
            move_by("1967-02-28 23:59:59.500", IntervalKind::Year, 1),
            "1968-02-28 23:59:59.500"
        );
        assert_eq!(
            move_by("1969-12-31 23:59:59.500", IntervalKind::Month, 1),
            "1970-01-31 23:59:59.500"
        );
    }
}
