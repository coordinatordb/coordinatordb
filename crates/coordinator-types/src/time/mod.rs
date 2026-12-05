/*!
 * Calendar arithmetic and time zones for the temporal types (`Date`, `Date32`,
 * `DateTime`, `DateTime64`, `Time`, `Time64`).
 *
 * - `calendar` — day numbers to civil dates and back ([`CivilDate`]).
 * - `tzif` — the TZif file and POSIX rule readers behind [`ZoneRules`].
 * - `zone` — the named [`TimeZone`] handle and its process-wide registry.
 * - `text` — the text form of every temporal type: writing and parsing.
 */

mod calendar;
mod text;
mod tzif;
mod zone;

pub use calendar::{
    CivilDate, SECONDS_PER_DAY, days_from_civil, days_in_month, is_leap, iso_weekday, split_seconds,
};
pub use text::{
    DATE_MAX_DAY, DATE_TIME_MAX_SECONDS, DATE32_DEFAULT_DAY, DATE32_MAX_DAY, DATE32_MIN_DAY,
    TIME_MAX_SECONDS, infer_date_time, parse_best_effort, parse_date, parse_date_time,
    parse_date_time64, parse_date32, parse_time, parse_time64, ticks_per_second, write_date,
    write_date_time, write_date_time64, write_time, write_time64,
};
pub(crate) use text::{parse_bare_date, read_date_time, read_date_time64, read_time, read_time64};
pub use tzif::{TzifError, ZoneRules, parse_tzif};
pub use zone::TimeZone;
