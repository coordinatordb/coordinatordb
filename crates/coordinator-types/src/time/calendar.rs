/*!
 * The proleptic Gregorian calendar over day numbers counted from 1970-01-01.
 *
 * Every temporal type stores a count: `Date` and `Date32` count days, `DateTime` and
 * `DateTime64` count seconds or ticks from the Unix epoch. This module turns a day
 * number into a civil date and back with Howard Hinnant's branch-free algorithms,
 * which are exact over the whole `i64` range the callers use (years 0..=9999 for
 * `Date32`/`DateTime64`, far less for the narrower types).
 */

/** Seconds in a day. */
pub const SECONDS_PER_DAY: i64 = 86_400;

/**
 * A civil date: year, month 1..=12, day 1..=31.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::time::CivilDate;
 *
 * let d = CivilDate::from_days(19_723);
 * assert_eq!((d.year, d.month, d.day), (2024, 1, 1));
 * assert_eq!(d.to_days(), 19_723);
 * ```
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct CivilDate {
    /** The year, astronomical numbering (year 0 exists). */
    pub year: i32,
    /** The month, 1..=12. */
    pub month: u8,
    /** The day of the month, 1..=31. */
    pub day: u8,
}

impl CivilDate {
    /**
     * The civil date of day number `days` (0 is 1970-01-01).
     *
     * # Returns
     *
     * The date; days before the epoch give earlier dates, so `-1` is 1969-12-31.
     */
    pub const fn from_days(days: i64) -> CivilDate {
        let z = days as i128 + 719_468;
        let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
        let doe = z - era * 146_097; // [0, 146096]
        let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
        let mp = (5 * doy + 2) / 153; // [0, 11], March first
        let day = (doy - (153 * mp + 2) / 5 + 1) as u8;
        let month = if mp < 10 { mp + 3 } else { mp - 9 } as u8;
        let year_wide = yoe + era * 400 + if month <= 2 { 1 } else { 0 };
        let year = if year_wide < i32::MIN as i128 {
            i32::MIN
        } else if year_wide > i32::MAX as i128 {
            i32::MAX
        } else {
            year_wide as i32
        };
        CivilDate { year, month, day }
    }

    /**
     * The day number of this date. The day may run past the end of its month and the
     * result rolls over (`2009-02-31` is `2009-03-03`), which date arithmetic relies on.
     */
    pub const fn to_days(self) -> i64 {
        days_from_civil(self.year as i64, self.month as i64, self.day as i64)
    }

    /** True when `year-month-day` names a real calendar day. */
    pub const fn is_valid(year: i64, month: i64, day: i64) -> bool {
        month >= 1 && month <= 12 && day >= 1 && day <= days_in_month(year, month as u8) as i64
    }
}

/** Days from 1970-01-01 to `year-month-day`; see [`CivilDate::to_days`]. */
pub const fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400; // [0, 399]
    let mp = if month > 2 { month - 3 } else { month + 9 }; // March = 0
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/** Whether `year` is a leap year. */
pub const fn is_leap(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

/** The number of days in `month` (1..=12) of `year`; 0 for an invalid month. */
pub const fn days_in_month(year: i64, month: u8) -> u8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap(year) => 29,
        2 => 28,
        _ => 0,
    }
}

/** The day of the week of day number `days`: 1 = Monday .. 7 = Sunday (ISO 8601). */
pub const fn iso_weekday(days: i64) -> u8 {
    // 1970-01-01 was a Thursday (4).
    ((days.rem_euclid(7) + 3) % 7 + 1) as u8
}

/**
 * Split seconds since the epoch into the day number and the second of that day
 * (0..86400), flooring so times before the epoch land on the earlier day.
 */
pub const fn split_seconds(seconds: i64) -> (i64, u32) {
    (
        seconds.div_euclid(SECONDS_PER_DAY),
        seconds.rem_euclid(SECONDS_PER_DAY) as u32,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_over_the_supported_range() {
        let first = days_from_civil(1900, 1, 1);
        let last = days_from_civil(2299, 12, 31);
        let mut expected = CivilDate {
            year: 1900,
            month: 1,
            day: 1,
        };
        for days in first..=last {
            let d = CivilDate::from_days(days);
            assert_eq!(d, expected, "day {days}");
            assert_eq!(d.to_days(), days);
            expected = if d.day < days_in_month(d.year as i64, d.month) {
                CivilDate {
                    day: d.day + 1,
                    ..d
                }
            } else if d.month < 12 {
                CivilDate {
                    month: d.month + 1,
                    day: 1,
                    ..d
                }
            } else {
                CivilDate {
                    year: d.year + 1,
                    month: 1,
                    day: 1,
                }
            };
        }
    }

    #[test]
    fn known_days() {
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(1900, 1, 1), -25_567);
        assert_eq!(days_from_civil(2149, 6, 6), 65_535);
        assert_eq!(days_from_civil(2009, 2, 31), days_from_civil(2009, 3, 3));
        assert_eq!(iso_weekday(0), 4);
        assert_eq!(iso_weekday(days_from_civil(2024, 1, 1)), 1);
        assert_eq!(split_seconds(-1), (-1, 86_399));
        assert!(!CivilDate::is_valid(2023, 2, 29));
        assert!(CivilDate::is_valid(2024, 2, 29));
    }
}
