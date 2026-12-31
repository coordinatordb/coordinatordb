/*! Embedded documentation for date and time functions. */

use super::FunctionDocumentation;

pub static DOC_ADDDAYS_4A4511E8: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Adds a specified number of days to a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"add_days(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to add specified number of days to. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of days to add. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` plus `num` days. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Add days to different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    add_days(date, 5) AS add_days_with_date,
    add_days(date_time, 5) AS add_days_with_date_time,
    add_days(date_time_string, 5) AS add_days_with_date_time_string
```

```response title=Response
┌─add_days_with_date─┬─add_days_with_date_time─┬─add_days_with_date_time_string─┐
│         2024-01-06 │     2024-01-06 00:00:00 │        2024-01-06 00:00:00.000 │
└────────────────────┴─────────────────────────┴────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateAdd('1998-06-16'::Date, INTERVAL 10 day)
```

```response title=Response
┌─plus(CAST('1⋯valDay(10))─┐
│               1998-06-26 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ADDMONTHS_1A8B1D19: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Adds a specified number of months to a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"add_months(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to add specified number of months to. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of months to add. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` plus `num` months [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Add months to different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    add_months(date, 6) AS add_months_with_date,
    add_months(date_time, 6) AS add_months_with_date_time,
    add_months(date_time_string, 6) AS add_months_with_date_time_string
```

```response title=Response
┌─add_months_with_date─┬─add_months_with_date_time─┬─add_months_with_date_time_string─┐
│           2024-07-01 │       2024-07-01 00:00:00 │          2024-07-01 00:00:00.000 │
└──────────────────────┴───────────────────────────┴──────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateAdd('1998-06-16'::Date, INTERVAL 10 month)
```

```response title=Response
┌─plus(CAST('1⋯lMonth(10))─┐
│               1999-04-16 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ADDQUARTERS_AF996380: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Adds a specified number of quarters to a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"add_quarters(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to add specified number of quarters to. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of quarters to add. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` plus `num` quarters [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Add quarters to different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    add_quarters(date, 1) AS add_quarters_with_date,
    add_quarters(date_time, 1) AS add_quarters_with_date_time,
    add_quarters(date_time_string, 1) AS add_quarters_with_date_time_string
```

```response title=Response
┌─add_quarters_with_date─┬─add_quarters_with_date_time─┬─add_quarters_with_date_time_string─┐
│             2024-04-01 │         2024-04-01 00:00:00 │            2024-04-01 00:00:00.000 │
└────────────────────────┴─────────────────────────────┴────────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateAdd('1998-06-16'::Date, INTERVAL 10 quarter)
```

```response title=Response
┌─plus(CAST('1⋯uarter(10))─┐
│               2000-12-16 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ADDWEEKS_0C3361F6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Adds a specified number of weeks to a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"add_weeks(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to add specified number of weeks to. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of weeks to add. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` plus `num` weeks [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Add weeks to different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    add_weeks(date, 5) AS add_weeks_with_date,
    add_weeks(date_time, 5) AS add_weeks_with_date_time,
    add_weeks(date_time_string, 5) AS add_weeks_with_date_time_string
```

```response title=Response
┌─add_weeks_with_date─┬─add_weeks_with_date_time─┬─add_weeks_with_date_time_string─┐
│          2024-02-05 │      2024-02-05 00:00:00 │         2024-02-05 00:00:00.000 │
└─────────────────────┴──────────────────────────┴─────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateAdd('1998-06-16'::Date, INTERVAL 10 week)
```

```response title=Response
┌─plus(CAST('1⋯alWeek(10))─┐
│               1998-08-25 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ADDYEARS_55A9767A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Adds a specified number of years to a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"add_years(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to add specified number of years to. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of years to add. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` plus `num` years [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Add years to different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    add_years(date, 1) AS add_years_with_date,
    add_years(date_time, 1) AS add_years_with_date_time,
    add_years(date_time_string, 1) AS add_years_with_date_time_string
```

```response title=Response
┌─add_years_with_date─┬─add_years_with_date_time─┬─add_years_with_date_time_string─┐
│          2025-01-01 │      2025-01-01 00:00:00 │         2025-01-01 00:00:00.000 │
└─────────────────────┴──────────────────────────┴─────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateAdd('1998-06-16'::Date, INTERVAL 10 year)
```

```response title=Response
┌─plus(CAST('1⋯alYear(10))─┐
│               2008-06-16 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_AGE_7D637D27: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the unit component of the difference between `startdate` and `enddate`.
The difference is calculated using a precision of 1 nanosecond.

For example, the difference between 2021-12-29 and 2022-01-01 is 3 days for the day unit,
0 months for the month unit, and 0 years for the year unit.

For an alternative to age, see function [`date_diff`](#date_diff).
"#,
    syntax: r#"age('unit', startdate, enddate[, timezone])"#,
    arguments: r#"- `unit` — The type of interval for result.

| Unit        | Possible values                          |
|-------------|------------------------------------------|
| nanosecond  | `nanosecond`, `nanoseconds`, `ns`        |
| microsecond | `microsecond`, `microseconds`, `us`, `u` |
| millisecond | `millisecond`, `milliseconds`, `ms`      |
| second      | `second`, `seconds`, `ss`, `s`           |
| minute      | `minute`, `minutes`, `mi`, `n`           |
| hour        | `hour`, `hours`, `hh`, `h`               |
| day         | `day`, `days`, `dd`, `d`                 |
| week        | `week`, `weeks`, `wk`, `ww`              |
| month       | `month`, `months`, `mm`, `m`             |
| quarter     | `quarter`, `quarters`, `qq`, `q`         |
| year        | `year`, `years`, `yyyy`, `yy`            |
 - `startdate` — The first time value to subtract (the subtrahend). [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `enddate` — The second time value to subtract from (the minuend). [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `timezone` — Optional. Timezone name. If specified, it is applied to both startdate and enddate. If not specified, timezones of startdate and enddate are used. If they are not the same, the result is unspecified. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the difference between enddate and startdate expressed in unit. [`Int32`](/reference/data-types/int-uint)"#,
    examples: r#"**Calculate age in hours**

```sql title=Query
SELECT age('hour', to_datetime('2018-01-01 22:30:00'), to_datetime('2018-01-02 23:00:00'))
```

```response title=Response
┌─age('hour', to_datetime('2018-01-01 22:30:00'), to_datetime('2018-01-02 23:00:00'))─┐
│                                                                                24 │
└───────────────────────────────────────────────────────────────────────────────────┘
```

**Calculate age in different units**

```sql title=Query
SELECT
    to_date('2022-01-01') AS e,
    to_date('2021-12-29') AS s,
    age('day', s, e) AS day_age,
    age('month', s, e) AS month_age,
    age('year', s, e) AS year_age
```

```response title=Response
┌──────────e─┬──────────s─┬─day_age─┬─month_age─┬─year_age─┐
│ 2022-01-01 │ 2021-12-29 │       3 │         0 │        0 │
└────────────┴────────────┴─────────┴───────────┴──────────┘
```
"#,
    introduced_in: r#"23.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DATEDIFF_388150D2: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the count of the specified `unit` boundaries crossed between the `startdate` and the `enddate`.
The difference is calculated using relative units. For example, the difference between 2021-12-29 and 2022-01-01 is 3 days for unit day
(see [`toRelativeDayNum`](#toRelativeDayNum)), 1 month for unit month (see [`toRelativeMonthNum`](#toRelativeMonthNum)) and 1 year for unit year
(see [`toRelativeYearNum`](#toRelativeYearNum)).

If the unit `week` was specified, then `date_diff` assumes that weeks start on Monday.
Note that this behavior is different from that of function `toWeek()` in which weeks start by default on Sunday.

For an alternative to `date_diff`, see function [`age`](#age).
"#,
    syntax: r#"date_diff(unit, startdate, enddate[, timezone])"#,
    arguments: r#"- `unit` — The type of interval for result.

| Unit        | Possible values                           |
|-------------|-------------------------------------------|
| nanosecond  | `nanosecond`, `nanoseconds`, `ns`         |
| microsecond | `microsecond`, `microseconds`, `us`, `u`  |
| millisecond | `millisecond`, `milliseconds`, `ms`       |
| second      | `second`, `seconds`, `ss`, `s`            |
| minute      | `minute`, `minutes`, `mi`, `n`            |
| hour        | `hour`, `hours`, `hh`, `h`                |
| day         | `day`, `days`, `dd`, `d`                  |
| week        | `week`, `weeks`, `wk`, `ww`               |
| month       | `month`, `months`, `mm`, `m`              |
| quarter     | `quarter`, `quarters`, `qq`, `q`          |
| year        | `year`, `years`, `yyyy`, `yy`             |
 - `startdate` — The first time value to subtract (the subtrahend). [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `enddate` — The second time value to subtract from (the minuend). [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `timezone` — Optional. Timezone name. If specified, it is applied to both `startdate` and `enddate`. If not specified, timezones of `startdate` and `enddate` are used. If they are not the same, the result is unspecified. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the difference between `enddate` and `startdate` expressed in `unit`. [`Int64`](/reference/data-types/int-uint)"#,
    examples: r#"**Calculate date difference in hours**

```sql title=Query
SELECT date_diff('hour', to_datetime('2018-01-01 22:00:00'), to_datetime('2018-01-02 23:00:00')) AS res
```

```response title=Response
┌─res─┐
│  25 │
└─────┘
```

**Calculate date difference in different units**

```sql title=Query
SELECT
    to_date('2022-01-01') AS e,
    to_date('2021-12-29') AS s,
    date_diff('day', s, e) AS day_diff,
    date_diff('month', s, e) AS month_diff,
    date_diff('year', s, e) AS year_diff
```

```response title=Response
┌──────────e─┬──────────s─┬─day_diff─┬─month_diff─┬─year_diff─┐
│ 2022-01-01 │ 2021-12-29 │        3 │          1 │         1 │
└────────────┴────────────┴──────────┴────────────┴───────────┘
```
"#,
    introduced_in: r#"23.4.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DAY_5B1D59B5: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_FORMATDATETIME_0A5BC54D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Formats a date or date with time according to the given format string. `format` is a constant expression, so you cannot have multiple formats for a single result column.

`format_datetime` uses MySQL datetime format style, refer to the [mysql docs](https://dev.mysql.com/doc/refman/8.0/en/date-and-time-functions.html#function_date-format).

The opposite operation of this function is [`parseDateTime`](/reference/functions/regular-functions/type-conversion-functions#parseDateTime).

Using replacement fields, you can define a pattern for the resulting string.
The example column in the table below shows formatting result for `2018-01-02 22:33:44`.

**Replacement fields:**

| Placeholder | Description | Example |
|-------------|-------------|---------|
| %a | abbreviated weekday name (Mon-Sun) | Mon |
| %b | abbreviated month name (Jan-Dec) | Jan |
| %c | month as an integer number (01-12) | 01 |
| %C | year divided by 100 and truncated to integer (00-99) | 20 |
| %d | day of the month, zero-padded (01-31) | 02 |
| %D | Short MM/DD/YY date, equivalent to %m/%d/%y | 01/02/18 |
| %e | day of the month, space-padded (1-31) | 2 |
| %f | fractional second | 123456 |
| %F | short YYYY-MM-DD date, equivalent to %Y-%m-%d | 2018-01-02 |
| %g | two-digit year format, aligned to ISO 8601 | 18 |
| %G | four-digit year format for ISO week number | 2018 |
| %h | hour in 12h format (01-12) | 09 |
| %H | hour in 24h format (00-23) | 22 |
| %i | minute (00-59) | 33 |
| %I | hour in 12h format (01-12) | 10 |
| %j | day of the year (001-366) | 002 |
| %k | hour in 24h format (00-23) | 14 |
| %l | hour in 12h format (01-12) | 09 |
| %m | month as an integer number (01-12) | 01 |
| %M | full month name (January-December) | January |
| %n | new-line character | |
| %p | AM or PM designation | PM |
| %Q | Quarter (1-4) | 1 |
| %r | 12-hour HH:MM AM/PM time, equivalent to %h:%i %p | 10:30 PM |
| %R | 24-hour HH:MM time, equivalent to %H:%i | 22:33 |
| %s | second (00-59) | 44 |
| %S | second (00-59) | 44 |
| %t | horizontal-tab character | |
| %T | ISO 8601 time format (HH:MM:SS), equivalent to %H:%i:%S | 22:33:44 |
| %u | ISO 8601 weekday as number with Monday as 1 (1-7) | 2 |
| %V | ISO 8601 week number (01-53) | 01 |
| %w | weekday as a integer number with Sunday as 0 (0-6) | 2 |
| %W | full weekday name (Monday-Sunday) | Monday |
| %y | Year, last two digits (00-99) | 18 |
| %Y | Year | 2018 |
| %z | Time offset from UTC as +HHMM or -HHMM | -0500 |
| %% | a % sign | % |

"#,
    syntax: r#"format_datetime(datetime, format[, timezone])"#,
    arguments: r#"- `datetime` — A date or date time to format. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `format` — Format string with replacement fields. [`String`](/reference/data-types/string)
- `timezone` — Optional. Timezone name for the formatted time. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns time and date values according to the determined format. [`String`](/reference/data-types/string)"#,
    examples: r#"**Format date with year placeholder**

```sql title=Query
SELECT format_datetime(to_date('2010-01-04'), '%g')
```

```response title=Response
┌─format_datetime(to_date('2010-01-04'), '%g')─┐
│ 10                                         │
└────────────────────────────────────────────┘
```

**Format DateTime64 with fractional seconds**

```sql title=Query
SELECT format_datetime(to_datetime64('2010-01-04 12:34:56.123456', 7), '%f')
```

```response title=Response
┌─format_datetime(to_datetime64('2010-01-04 12:34:56.123456', 7), '%f')─┐
│ 1234560                                                             │
└─────────────────────────────────────────────────────────────────────┘
```

**Format with timezone**

```sql title=Query
SELECT
    now() AS ts,
    time_zone,
    format_datetime(ts, '%T', time_zone) AS str_tz_time
FROM system.time_zones
WHERE time_zone LIKE 'Europe%'
LIMIT 10
```

```response title=Response
┌──────────────────ts─┬─time_zone─────────┬─str_tz_time─┐
│ 2023-09-08 19:13:40 │ Europe/Amsterdam  │ 21:13:40    │
│ 2023-09-08 19:13:40 │ Europe/Andorra    │ 21:13:40    │
│ 2023-09-08 19:13:40 │ Europe/Astrakhan  │ 23:13:40    │
│ 2023-09-08 19:13:40 │ Europe/Athens     │ 22:13:40    │
│ 2023-09-08 19:13:40 │ Europe/Belfast    │ 20:13:40    │
│ 2023-09-08 19:13:40 │ Europe/Belgrade   │ 21:13:40    │
│ 2023-09-08 19:13:40 │ Europe/Berlin     │ 21:13:40    │
│ 2023-09-08 19:13:40 │ Europe/Bratislava │ 21:13:40    │
│ 2023-09-08 19:13:40 │ Europe/Brussels   │ 21:13:40    │
│ 2023-09-08 19:13:40 │ Europe/Bucharest  │ 22:13:40    │
└─────────────────────┴───────────────────┴─────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_FROMUNIXTIMESTAMP_AC2534D4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
This function converts a Unix timestamp to a calendar date and a time of a day.

It can be called in two ways:

- When given a single argument of type [`Integer`](/reference/data-types/int-uint), it returns a value of type [`DateTime`](/reference/data-types/datetime), i.e. behaves like [`to_datetime`](/reference/functions/regular-functions/type-conversion-functions#to_datetime).
- When given two or three arguments where the first argument is a value of type [`Integer`](/reference/data-types/int-uint), [`Date`](/reference/data-types/date), [`Date32`](/reference/data-types/date32), [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64), the second argument is a constant format string and the third argument is an optional constant time zone string, the function returns a value of type [`String`](/reference/data-types/string), i.e. it behaves like [`format_datetime`](#format_datetime).
  In this case, [MySQL's datetime format style](https://dev.mysql.com/doc/refman/8.0/en/date-and-time-functions.html#function_date-format) is used.
"#,
    syntax: r#"from_unix_timestamp(timestamp)
from_unix_timestamp(timestamp[, format[, timezone]])"#,
    arguments: r#"- `timestamp` — Unix timestamp or date/date with time value. [`(U)Int*`](/reference/data-types/int-uint) or [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `format` — Optional. Constant format string for output formatting. [`String`](/reference/data-types/string)
- `timezone` — Optional. Constant time zone string. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns `DateTime` of the timestamp when called with one argument, or a String  when called with two or three arguments. [`DateTime`](/reference/data-types/datetime) or [`String`](/reference/data-types/string)"#,
    examples: r#"**Convert Unix timestamp to DateTime**

```sql title=Query
SELECT from_unix_timestamp(423543535)
```

```response title=Response
┌─from_unix_timestamp(423543535)─┐
│          1983-06-04 10:58:55 │
└──────────────────────────────┘
```

**Convert Unix timestamp with format**

```sql title=Query
SELECT from_unix_timestamp(1234334543, '%Y-%m-%d %R:%S') AS DateTime
```

```response title=Response
┌─DateTime────────────┐
│ 2009-02-11 14:42:23 │
└─────────────────────┘
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_NOW_97BC592B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the current date and time at the moment of query analysis. The function is a constant expression.
"#,
    syntax: r#"now([timezone])"#,
    arguments: r#"- `timezone` — Optional. Timezone name for the returned value. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the current date and time. [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Query without timezone**

```sql title=Query
SELECT now()
```

```response title=Response
┌───────────────now()─┐
│ 2020-10-17 07:42:09 │
└─────────────────────┘
```

**Query with specified timezone**

```sql title=Query
SELECT now('Asia/Istanbul')
```

```response title=Response
┌─now('Asia/Istanbul')─┐
│  2020-10-17 10:42:23 │
└──────────────────────┘
```

**SQL standard syntax without parentheses**

```sql title=Query
SELECT NOW, CURRENT_TIMESTAMP
```

```response title=Response
┌─────────────────NOW─┬───CURRENT_TIMESTAMP─┐
│ 2020-10-17 07:42:19 │ 2020-10-17 07:42:19 │
└─────────────────────┴─────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_NOW64_C4F0FBB2: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the current date and time with sub-second precision at the moment of query analysis. The function is a constant expression.
"#,
    syntax: r#"now64([scale[, timezone]])"#,
    arguments: r#"- `scale` — Optional. Tick size (precision): 10^-precision seconds. Valid range: [0 : 9]. Typically, are used - 3 (default) (milliseconds), 6 (microseconds), 9 (nanoseconds). [`UInt8`](/reference/data-types/int-uint)
- `timezone` — Optional. Timezone name for the returned value. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns current date and time with sub-second precision. [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Query with default and custom precision**

```sql title=Query
SELECT now64(), now64(9, 'Asia/Istanbul')
```

```response title=Response
┌─────────────────now64()─┬─────now64(9, 'Asia/Istanbul')─┐
│ 2022-08-21 19:34:26.196 │ 2022-08-21 22:34:26.196542766 │
└─────────────────────────┴───────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_SUBTRACTDAYS_82AC8C8B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Subtracts a specified number of days from a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"subtract_days(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to subtract specified number of days from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of days to subtract. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` minus `num` days [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Subtract days from different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    subtract_days(date, 31) AS subtract_days_with_date,
    subtract_days(date_time, 31) AS subtract_days_with_date_time,
    subtract_days(date_time_string, 31) AS subtract_days_with_date_time_string
```

```response title=Response
┌─subtract_days_with_date─┬─subtract_days_with_date_time─┬─subtract_days_with_date_time_string─┐
│              2023-12-01 │          2023-12-01 00:00:00 │             2023-12-01 00:00:00.000 │
└─────────────────────────┴──────────────────────────────┴─────────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateSub('1998-06-16'::Date, INTERVAL 10 day)
```

```response title=Response
┌─minus(CAST('⋯valDay(10))─┐
│               1998-06-06 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SUBTRACTMONTHS_5326B9A6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Subtracts a specified number of months from a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"subtract_months(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to subtract specified number of months from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of months to subtract. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` minus `num` months [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Subtract months from different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    subtract_months(date, 1) AS subtract_months_with_date,
    subtract_months(date_time, 1) AS subtract_months_with_date_time,
    subtract_months(date_time_string, 1) AS subtract_months_with_date_time_string
```

```response title=Response
┌─subtract_months_with_date─┬─subtract_months_with_date_time─┬─subtract_months_with_date_time_string─┐
│                2023-12-01 │            2023-12-01 00:00:00 │               2023-12-01 00:00:00.000 │
└───────────────────────────┴────────────────────────────────┴───────────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateSub('1998-06-16'::Date, INTERVAL 10 month)
```

```response title=Response
┌─minus(CAST('⋯lMonth(10))─┐
│               1997-08-16 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SUBTRACTQUARTERS_E241F52D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Subtracts a specified number of quarters from a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"subtract_quarters(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to subtract specified number of quarters from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of quarters to subtract. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` minus `num` quarters [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Subtract quarters from different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    subtract_quarters(date, 1) AS subtract_quarters_with_date,
    subtract_quarters(date_time, 1) AS subtract_quarters_with_date_time,
    subtract_quarters(date_time_string, 1) AS subtract_quarters_with_date_time_string
```

```response title=Response
┌─subtract_quarters_with_date─┬─subtract_quarters_with_date_time─┬─subtract_quarters_with_date_time_string─┐
│                  2023-10-01 │              2023-10-01 00:00:00 │                 2023-10-01 00:00:00.000 │
└─────────────────────────────┴──────────────────────────────────┴─────────────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateSub('1998-06-16'::Date, INTERVAL 10 quarter)
```

```response title=Response
┌─minus(CAST('1998-06-16', 'Date'), to_interval_quarter(10))─┐
│                                               1995-12-16 │
└──────────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SUBTRACTWEEKS_40E2F347: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Subtracts a specified number of weeks from a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"subtract_weeks(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to subtract specified number of weeks from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of weeks to subtract. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` minus `num` weeks [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Subtract weeks from different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    subtract_weeks(date, 1) AS subtract_weeks_with_date,
    subtract_weeks(date_time, 1) AS subtract_weeks_with_date_time,
    subtract_weeks(date_time_string, 1) AS subtract_weeks_with_date_time_string
```

```response title=Response
┌─subtract_weeks_with_date─┬─subtract_weeks_with_date_time─┬─subtract_weeks_with_date_time_string─┐
│               2023-12-25 │           2023-12-25 00:00:00 │              2023-12-25 00:00:00.000 │
└──────────────────────────┴───────────────────────────────┴──────────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateSub('1998-06-16'::Date, INTERVAL 10 week)
```

```response title=Response
┌─minus(CAST('⋯alWeek(10))─┐
│               1998-04-07 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SUBTRACTYEARS_61544015: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Subtracts a specified number of years from a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"subtract_years(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to subtract specified number of years from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of years to subtract. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` minus `num` years [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Subtract years from different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    subtract_years(date, 1) AS subtract_years_with_date,
    subtract_years(date_time, 1) AS subtract_years_with_date_time,
    subtract_years(date_time_string, 1) AS subtract_years_with_date_time_string
```

```response title=Response
┌─subtract_years_with_date─┬─subtract_years_with_date_time─┬─subtract_years_with_date_time_string─┐
│               2023-01-01 │           2023-01-01 00:00:00 │              2023-01-01 00:00:00.000 │
└──────────────────────────┴───────────────────────────────┴──────────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateSub('1998-06-16'::Date, INTERVAL 10 year)
```

```response title=Response
┌─minus(CAST('⋯alYear(10))─┐
│               1988-06-16 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TIMEDIFF_E7D8ABCB: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the difference between two dates or dates with time values in seconds.
The difference is calculated as `enddate` - `startdate`.

This function is equivalent to `date_diff('second', startdate, enddate)`.

For calculating time differences in other units (hours, days, months, etc.), use the [`date_diff`](#date_diff) function instead.
"#,
    syntax: r#"time_diff_seconds(startdate, enddate)"#,
    arguments: r#"- `startdate` — The first time value to subtract (the subtrahend). [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `enddate` — The second time value to subtract from (the minuend). [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the difference between `enddate` and `startdate` expressed in seconds. [`Int64`](/reference/data-types/int-uint)"#,
    examples: r#"**Calculate time difference in seconds**

```sql title=Query
SELECT time_diff_seconds(to_datetime('2018-01-01 22:00:00'), to_datetime('2018-01-02 23:00:00')) AS res
```

```response title=Response
┌───res─┐
│ 90000 │
└───────┘
```

**Calculate time difference and convert to hours**

```sql title=Query
SELECT time_diff_seconds(to_datetime('2018-01-01 22:00:00'), to_datetime('2018-01-02 23:00:00')) / 3600 AS hours
```

```response title=Response
┌─hours─┐
│    25 │
└───────┘
```

**Equivalent to date_diff with seconds**

```sql title=Query
SELECT
    time_diff_seconds(to_datetime('2021-12-29'), to_datetime('2022-01-01')) AS time_diff_result,
    date_diff('second', to_datetime('2021-12-29'), to_datetime('2022-01-01')) AS date_diff_result
```

```response title=Response
┌─time_diff_result─┬─date_diff_result─┐
│           259200 │           259200 │
└──────────────────┴──────────────────┘
```
"#,
    introduced_in: r#"23.4.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TIMEZONE_B2C6CC48: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the time zone name of the current session or converts a time zone
offset or name to a canonical time zone name.
"#,
    syntax: r#"timezone()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Returns the canonical time zone name as a [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT timezone()
```

```response title=Response
┌─timezone()───────┐
│ Europe/Amsterdam │
└──────────────────┘
```
"#,
    introduced_in: r#"21.4.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_TIMEZONEOFFSET_5DD9F3A7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the timezone offset in seconds from [UTC](https://en.wikipedia.org/wiki/Coordinated_Universal_Time).
The function takes daylight saving time and historical timezone changes at the specified date and time into account.
"#,
    syntax: r#"timezone_offset(datetime)"#,
    arguments: r#"- `datetime` — `DateTime` value to get the timezone offset for. [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the offset from UTC in seconds [`Int32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_datetime('2021-04-21 10:20:30', 'America/New_York') AS Time,
toTypeName(Time) AS Type,
timezone_offset(Time) AS Offset_in_seconds,
(Offset_in_seconds / 3600) AS Offset_in_hours;
```

```response title=Response
┌────────────────Time─┬─Type─────────────────────────┬─Offset_in_seconds─┬─Offset_in_hours─┐
│ 2021-04-21 10:20:30 │ DateTime('America/New_York') │            -14400 │              -4 │
└─────────────────────┴──────────────────────────────┴───────────────────┴─────────────────┘
```
"#,
    introduced_in: r#"21.6.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODAY_C5E7DFAF: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the current date at moment of query analysis. Same as `to_date(now())`."#,
    syntax: r#"today()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Returns the current date [`Date`](/reference/data-types/date)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT today() AS today, curdate() AS curdate, current_date() AS current_date FORMAT Pretty
```

```response title=Response
┏━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━━━━┓
┃      today ┃    curdate ┃ current_date ┃
┡━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━━━━┩
│ 2025-03-03 │ 2025-03-03 │   2025-03-03 │
└────────────┴────────────┴──────────────┘
```

**SQL standard syntax without parentheses**

```sql title=Query
SELECT TODAY, CURDATE,CURRENT_DATE
```

```response title=Response
┏━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━━━━┓
┃      TODAY ┃    CURDATE ┃ CURRENT_DATE ┃
┡━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━━━━┩
│ 2025-03-04 │ 2025-03-04 │   2025-03-04 │
└────────────┴────────────┴──────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_TODAYOFMONTH_B0ABAB69: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the day of the month (1-31) of a `Date` or `DateTime`.
"#,
    syntax: r#"day_of_month(datetime)"#,
    arguments: r#"- `datetime` — Date or date with time to get the day of month from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the day of the month of the given date/time [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT day_of_month(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─day_of_month(to_datetime('2023-04-21 10:20:30'))─┐
│                                              21 │
└─────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODAYOFWEEK_80F3CFA0: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the number of the day within the week of a `Date` or `DateTime` value.

The two-argument form of `day_of_week()` enables you to specify whether the week starts on Monday or Sunday,
and whether the return value should be in the range from 0 to 6 or 1 to 7.

| Mode | First day of week | Range                                          |
|------|-------------------|------------------------------------------------|
| 0    | Monday            | 1-7: Monday = 1, Tuesday = 2, ..., Sunday = 7  |
| 1    | Monday            | 0-6: Monday = 0, Tuesday = 1, ..., Sunday = 6  |
| 2    | Sunday            | 0-6: Sunday = 0, Monday = 1, ..., Saturday = 6 |
| 3    | Sunday            | 1-7: Sunday = 1, Monday = 2, ..., Saturday = 7 |
"#,
    syntax: r#"day_of_week(datetime[, mode[, timezone]])"#,
    arguments: r#"- `datetime` — Date or date with time to get the day of week from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `mode` — Optional. Integer specifying the week mode (0-3). Defaults to 0 if omitted. [`UInt8`](/reference/data-types/int-uint)
- `timezone` — Optional. Timezone to use for the conversion. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the day of the week for the given `Date` or `DateTime` [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
-- The following date is April 21, 2023, which was a Friday:
SELECT
    day_of_week(to_datetime('2023-04-21')),
    day_of_week(to_datetime('2023-04-21'), 1)
```

```response title=Response
┌─day_of_week(to_datetime('2023-04-21'))─┬─day_of_week(to_datetime('2023-04-21'), 1)─┐
│                                     5 │                                        4 │
└───────────────────────────────────────┴──────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODAYOFYEAR_A39E60F5: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the number of the day within the year (1-366) of a `Date` or `DateTime` value.
"#,
    syntax: r#"day_of_year(datetime)"#,
    arguments: r#"- `datetime` — Date or date with time to get the day of year from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the day of the year of the given Date or DateTime [`UInt16`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT day_of_year(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─day_of_year(to_datetime('2023-04-21 10:20:30'))─┐
│                                            111 │
└────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"18.4.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOHOUR_E3BA4D7D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the hour component (0-23) of a `DateTime` or `DateTime64` value.
"#,
    syntax: r#"hour(datetime)"#,
    arguments: r#"- `datetime` — Date with time to get the hour from. [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the hour (0-23) of `datetime`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT hour(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─hour(to_datetime('2023-04-21 10:20:30'))─┐
│                                        10 │
└───────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOMINUTE_72FED68F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the minute component (0-59) of a `Date` or `DateTime` value.
"#,
    syntax: r#"minute(datetime)"#,
    arguments: r#"- `datetime` — Date with time to get the minute from. [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the minute of the hour (0 - 59) of `datetime`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT minute(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─minute(to_datetime('2023-04-21 10:20:30'))─┐
│                                          20 │
└─────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOMODIFIEDJULIANDAYORNULL_32B63DE2: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Similar to [`toModifiedJulianDay()`](#toModifiedJulianDay), but instead of raising exceptions it returns `NULL`.
"#,
    syntax: r#"toModifiedJulianDayOrNull(date)"#,
    arguments: r#"- `date` — Date in text form. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)"#,
    parameters: r#""#,
    returned_value: r#"Returns the modified Julian day number for valid `date`, otherwise `null`. [`Nullable(Int32)`](/reference/data-types/nullable)"#,
    examples: r#"**Convert date to Modified Julian Day with null handling**

```sql title=Query
SELECT toModifiedJulianDayOrNull('2020-01-01');
SELECT toModifiedJulianDayOrNull('0000-00-00'); -- invalid date, returns NULL
```

```response title=Response
┌─toModifiedJu⋯020-01-01')─┐
│                    58849 │
└──────────────────────────┘
┌─toModifiedJu⋯000-00-00')─┐
│                     ᴺᵁᴸᴸ │
└──────────────────────────┘
```
"#,
    introduced_in: r#"21.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOMONTH_458AC809: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the month component (1-12) of a `Date` or `DateTime` value.
"#,
    syntax: r#"month(datetime)"#,
    arguments: r#"- `datetime` — Date or date with time to get the month from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the month of the given date/time [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT month(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─month(to_datetime('2023-04-21 10:20:30'))─┐
│                                          4 │
└────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOQUARTER_3AE17A25: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the quarter of the year (1-4) for a given `Date` or `DateTime` value.
"#,
    syntax: r#"quarter(datetime)"#,
    arguments: r#"- `datetime` — Date or date with time to get the quarter of the year from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the quarter of the year for the given date/time [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT quarter(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─quarter(to_datetime('2023-04-21 10:20:30'))─┐
│                                            2 │
└──────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOSECOND_E3B13C7E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the second component (0-59) of a `DateTime` or `DateTime64` value.
"#,
    syntax: r#"second(datetime)"#,
    arguments: r#"- `datetime` — Date with time to get the second from. [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the second in the minute (0 - 59) of `datetime`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT second(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─second(to_datetime('2023-04-21 10:20:30'))─┐
│                                          30 │
└─────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOSTARTOFDAY_AAA03C09: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Rounds down a date with time to the start of the day.
"#,
    syntax: r#"start_of_day(datetime)"#,
    arguments: r#"- `datetime` — A date or date with time to round. [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#""#,
    returned_value: r#"Returns the date with time rounded down to the start of the day. [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Round down to the start of the day**

```sql title=Query
SELECT start_of_day(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─start_of_day(to_datetime('2023-04-21 10:20:30'))─┐
│                             2023-04-21 00:00:00 │
└─────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOSTARTOFINTERVAL_BD1A9C48: FunctionDocumentation = FunctionDocumentation {
    description: r#"
This function generalizes other `toStartOf*()` functions with `start_of_interval(date_or_date_with_time, INTERVAL x unit [, time_zone])` syntax.

For example,
- `start_of_interval(t, INTERVAL 1 YEAR)` returns the same as `start_of_year(t)`,
- `start_of_interval(t, INTERVAL 1 MONTH)` returns the same as `start_of_month(t)`,
- `start_of_interval(t, INTERVAL 1 DAY)` returns the same as `start_of_day(t)`,
- `start_of_interval(t, INTERVAL 15 MINUTE)` returns the same as `toStartOfFifteenMinutes(t)`.

The calculation is performed relative to specific points in time:

| Interval    | Start                  |
|-------------|------------------------|
| YEAR        | year 0                 |
| QUARTER     | 1900 Q1                |
| MONTH       | 1900 January           |
| WEEK        | 1970, 1st week (01-05) |
| DAY         | 1970-01-01             |
| HOUR        | (*)                    |
| MINUTE      | 1970-01-01 00:00:00    |
| SECOND      | 1970-01-01 00:00:00    |
| MILLISECOND | 1970-01-01 00:00:00    |
| MICROSECOND | 1970-01-01 00:00:00    |
| NANOSECOND  | 1970-01-01 00:00:00    |
(*) hour intervals are special: the calculation is always performed relative to 00:00:00 (midnight) of the current day. As a result, only
hour values between 1 and 23 are useful.

If unit `WEEK` was specified, `start_of_interval` assumes that weeks start on Monday. Note that this behavior is different from that of function `start_of_week` in which weeks start by default on Sunday.

The second overload emulates TimescaleDB's `time_bucket()` function, respectively PostgreSQL's `date_bin()` function.
"#,
    syntax: r#"start_of_interval(value, INTERVAL x unit[, time_zone])
start_of_interval(value, INTERVAL x unit[, origin[, time_zone]])"#,
    arguments: r#"- `value` — Date or date with time value to round down. [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `x` — Interval length number. - `unit` — Interval unit: YEAR, QUARTER, MONTH, WEEK, DAY, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND, NANOSECOND. - `time_zone` — Optional. Time zone name as a string. - `origin` — Optional. Origin point for calculation (second overload only)."#,
    parameters: r#""#,
    returned_value: r#"Returns the start of the interval containing the input value. [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Basic interval rounding**

```sql title=Query
SELECT start_of_interval(to_datetime('2023-01-15 14:30:00'), INTERVAL 1 MONTH)
```

```response title=Response
┌─toStartOfInt⋯alMonth(1))─┐
│               2023-01-01 │
└──────────────────────────┘
```

**Using origin point**

```sql title=Query
SELECT start_of_interval(to_datetime('2023-01-01 14:45:00'), INTERVAL 1 MINUTE, to_datetime('2023-01-01 14:35:30'))
```

```response title=Response
┌─toStartOfInt⋯14:35:30'))─┐
│      2023-01-01 14:44:30 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOSTARTOFMONTH_070B048F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Rounds down a date or date with time to the first day of the month.
"#,
    syntax: r#"start_of_month(value)"#,
    arguments: r#"- `value` — The date or date with time to round down to the first day of the month. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the first day of the month for the given date or date with time. [`Date`](/reference/data-types/date)"#,
    examples: r#"**Round down to the first day of the month**

```sql title=Query
SELECT start_of_month(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─start_of_month(to_datetime('2023-04-21 10:20:30'))─┐
│                                        2023-04-01 │
└───────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOSTARTOFQUARTER_1B385BCB: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Rounds down a date or date with time to the first day of the quarter. The first day of the quarter is either 1 January, 1 April, 1 July, or 1 October.
"#,
    syntax: r#"start_of_quarter(value)"#,
    arguments: r#"- `value` — The date or date with time to round down to the first day of the quarter. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the first day of the quarter for the given date or date with time. [`Date`](/reference/data-types/date)"#,
    examples: r#"**Round down to the first day of the quarter**

```sql title=Query
SELECT start_of_quarter(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─start_of_quarter(to_datetime('2023-04-21 10:20:30'))─┐
│                                          2023-04-01 │
└─────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOSTARTOFWEEK_9C9048F2: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Rounds a date or date with time down to the nearest Sunday or Monday.
"#,
    syntax: r#"start_of_week(datetime[, mode[, timezone]])"#,
    arguments: r#"- `datetime` — A date or date with time to convert. [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`Date32`](/reference/data-types/date32) or [`DateTime64`](/reference/data-types/datetime64)
- `mode` — Determines the first day of the week as described in the `toWeek()` function. Default `0`. [`UInt8`](/reference/data-types/int-uint)
- `timezone` — The timezone to use for the conversion. If not specified, the server's timezone is used. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the date of the nearest Sunday or Monday on, or prior to, the given date, depending on the mode. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32)"#,
    examples: r#"**Round down to the nearest Sunday or Monday**

```sql title=Query
SELECT
        start_of_week(to_datetime('2023-04-21 10:20:30')), /* a Friday */
        start_of_week(to_datetime('2023-04-21 10:20:30'), 1), /* a Friday */
        start_of_week(to_date('2023-04-24')), /* a Monday */
        start_of_week(to_date('2023-04-24'), 1) /* a Monday */
    FORMAT one_field_per_line
```

```response title=Response
Row 1:
    ──────
    start_of_week(to_datetime('2023-04-21 10:20:30')):      2023-04-17
    start_of_week(to_datetime('2023-04-21 10:20:30'), 1):   2023-04-17
    start_of_week(to_date('2023-04-24')):                   2023-04-24
    start_of_week(to_date('2023-04-24'), 1):                2023-04-24
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOSTARTOFYEAR_74210292: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Rounds down a date or date with time to the first day of the year. Returns the date as a `Date` object.
"#,
    syntax: r#"start_of_year(value)"#,
    arguments: r#"- `value` — The date or date with time to round down. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the first day of the year for the given date/time [`Date`](/reference/data-types/date)"#,
    examples: r#"**Round down to the first day of the year**

```sql title=Query
SELECT start_of_year(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─start_of_year(to_datetime('2023-04-21 10:20:30'))─┐
│                                       2023-01-01 │
└──────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOTIMEZONE_AB87037C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a `DateTime` or `DateTime64` to the specified time zone.
The internal value (number of unix seconds) of the data doesn't change.
Only the value's time zone attribute and the value's string representation changes.
"#,
    syntax: r#"to_timezone(datetime, timezone)"#,
    arguments: r#"- `date` — The value to convert. [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `timezone` — The target time zone name. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the same timestamp as the input, but with the specified time zone [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_datetime('2019-01-01 00:00:00', 'UTC') AS time_utc,
toTypeName(time_utc) AS type_utc,
to_int32(time_utc) AS int32utc,
to_timezone(time_utc, 'Asia/Yekaterinburg') AS time_yekat,
toTypeName(time_yekat) AS type_yekat,
to_int32(time_yekat) AS int32yekat,
to_timezone(time_utc, 'US/Samoa') AS time_samoa,
toTypeName(time_samoa) AS type_samoa,
to_int32(time_samoa) AS int32samoa
FORMAT one_field_per_line;
```

```response title=Response
Row 1:
──────
time_utc:   2019-01-01 00:00:00
type_utc:   DateTime('UTC')
int32utc:   1546300800
time_yekat: 2019-01-01 05:00:00
type_yekat: DateTime('Asia/Yekaterinburg')
int32yekat: 1546300800
time_samoa: 2018-12-31 13:00:00
type_samoa: DateTime('US/Samoa')
int32samoa: 1546300800
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUNIXTIMESTAMP_408AFF68: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a `String`, `Date`, or `DateTime` to a Unix timestamp (seconds since `1970-01-01 00:00:00 UTC`) as `UInt32`.
"#,
    syntax: r#"to_unix_timestamp(date[, timezone])"#,
    arguments: r#"- `date` — Value to convert. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `timezone` — Optional. Timezone to use for conversion. If not specified, the server's timezone is used. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the Unix timestamp. [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
'2017-11-05 08:07:47' AS dt_str,
to_unix_timestamp(dt_str) AS from_str,
to_unix_timestamp(dt_str, 'Asia/Tokyo') AS from_str_tokyo,
to_unix_timestamp(to_datetime(dt_str)) AS from_datetime,
to_unix_timestamp(to_datetime64(dt_str, 0)) AS from_datetime64,
to_unix_timestamp(to_date(dt_str)) AS from_date,
to_unix_timestamp(to_date32(dt_str)) AS from_date32
FORMAT one_field_per_line;
```

```response title=Response
Row 1:
──────
dt_str:          2017-11-05 08:07:47
from_str:        1509869267
from_str_tokyo:  1509836867
from_datetime:   1509869267
from_datetime64: 1509869267
from_date:       1509840000
from_date32:     1509840000
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOYEAR_25CFB675: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the year component (AD) of a `Date` or `DateTime` value.
"#,
    syntax: r#"year(datetime)"#,
    arguments: r#"- `datetime` — Date or date with time to get the year from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the year of the given Date or DateTime [`UInt16`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT year(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─year(to_datetime('2023-04-21 10:20:30'))─┐
│                                     2023  │
└───────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOYYYYMM_82A4157E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a date or date with time to a `UInt32` number containing the year and month number (YYYY * 100 + MM).
Accepts a second optional timezone argument. If provided, the timezone must be a string constant.

This function is the opposite of function `YYYYMMDDToDate()`.
"#,
    syntax: r#"to_yyyymm(datetime[, timezone])"#,
    arguments: r#"- `datetime` — A date or date with time to convert. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `timezone` — Optional. Timezone for the conversion. If provided, the timezone must be a string constant. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a UInt32 number containing the year and month number (YYYY * 100 + MM). [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Convert current date to YYYYMM format**

```sql title=Query
SELECT to_yyyymm(now(), 'US/Eastern')
```

```response title=Response
┌─to_yyyymm(now(), 'US/Eastern')─┐
│                        202303 │
└───────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOYYYYMMDD_F028B436: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a date or date with time to a `UInt32` number containing the year and month number (YYYY * 10000 + MM * 100 + DD). Accepts a second optional timezone argument. If provided, the timezone must be a string constant.
"#,
    syntax: r#"to_yyyymmdd(datetime[, timezone])"#,
    arguments: r#"- `datetime` — A date or date with time to convert. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `timezone` — Optional. Timezone for the conversion. If provided, the timezone must be a string constant. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a `UInt32` number containing the year, month and day (YYYY * 10000 + MM * 100 + DD). [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Convert current date to YYYYMMDD format**

```sql title=Query
SELECT to_yyyymmdd(now(), 'US/Eastern')
```

```response title=Response
┌─to_yyyymmdd(now(), 'US/Eastern')─┐
│                        20230302 │
└─────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOYYYYMMDDHHMMSS_DC10F9D0: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a date or date with time to a `UInt64` number containing the year and month number (YYYY * 10000000000 + MM * 100000000 + DD * 1000000 + hh * 10000 + mm * 100 + ss).
Accepts a second optional timezone argument. If provided, the timezone must be a string constant.
"#,
    syntax: r#"to_yyyymmdd_hhmmss(datetime[, timezone])"#,
    arguments: r#"- `datetime` — Date or date with time to convert. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `timezone` — Optional. Timezone for the conversion. If provided, the timezone must be a string constant. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a `UInt64` number containing the year, month, day, hour, minute and second (YYYY * 10000000000 + MM * 100000000 + DD * 1000000 + hh * 10000 + mm * 100 + ss). [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Convert current date and time to YYYYMMDDhhmmss format**

```sql title=Query
SELECT to_yyyymmdd_hhmmss(now(), 'US/Eastern')
```

```response title=Response
┌─to_yyyymmdd_hhmmss(now(), 'US/Eastern')─┐
│                        20230302112209 │
└───────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_YESTERDAY_EAC9E8DD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Accepts zero arguments and returns yesterday's date at one of the moments of query analysis.
"#,
    syntax: r#"yesterday()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Returns yesterday's date. [`Date`](/reference/data-types/date)"#,
    examples: r#"**Get yesterday's date**

```sql title=Query
SELECT yesterday();
SELECT today() - 1;
```

```response title=Response
┌─yesterday()─┐
│  2025-06-09 │
└─────────────┘
┌─minus(today(), 1)─┐
│        2025-06-09 │
└───────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_TIME_BUCKET: FunctionDocumentation = FunctionDocumentation {
    description: r#"Aligns a date, timestamp, or integer value down to the start of its fixed or calendar-aligned time bucket, with optional origin offset and time zone."#,
    syntax: r#"time_bucket(interval, ts [, origin] [, timezone])"#,
    arguments: r#"- `interval` — Bucket width as an `INTERVAL` expression or interval string (e.g. `INTERVAL 5 MINUTE` or `'5 minutes'`).
- `ts` — Input `Date`, `Date32`, `DateTime`, `DateTime64`, or integer value.
- `origin` — Optional alignment anchor timestamp/integer (may lie before or after `ts`).
- `timezone` — Optional constant IANA time zone name."#,
    parameters: r#""#,
    returned_value: r#"Bucket start timestamp/date/integer preserving the precision of `ts`."#,
    examples: r#"SELECT time_bucket(INTERVAL 15 MINUTE, to_datetime('2024-06-01 10:22:00'));"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TUMBLE_START: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the inclusive start timestamp of the non-overlapping tumbling window of width `interval` containing `ts`."#,
    syntax: r#"tumble_start(ts, interval [, timezone])"#,
    arguments: r#"- `ts` — Input `Date`, `Date32`, `DateTime`, or `DateTime64`.
- `interval` — Positive `INTERVAL` defining the tumbling window width.
- `timezone` — Optional constant IANA time zone name."#,
    parameters: r#""#,
    returned_value: r#"Inclusive window start timestamp/date."#,
    examples: r#"SELECT tumble_start(to_datetime('2024-06-01 10:22:00'), INTERVAL 10 MINUTE);"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TUMBLE_END: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the exclusive end timestamp (`tumble_start + interval`) of the non-overlapping tumbling window of width `interval` containing `ts`."#,
    syntax: r#"tumble_end(ts, interval [, timezone])"#,
    arguments: r#"- `ts` — Input `Date`, `Date32`, `DateTime`, or `DateTime64`.
- `interval` — Positive `INTERVAL` defining the tumbling window width.
- `timezone` — Optional constant IANA time zone name."#,
    parameters: r#""#,
    returned_value: r#"Exclusive window end timestamp/date."#,
    examples: r#"SELECT tumble_end(to_datetime('2024-06-01 10:22:00'), INTERVAL 10 MINUTE);"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_HOP_START: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the inclusive start timestamp of the earliest hopping (sliding) window of width `window_interval` advancing by `hop_interval` that contains `ts`."#,
    syntax: r#"hop_start(ts, hop_interval, window_interval [, timezone])"#,
    arguments: r#"- `ts` — Input `Date`, `Date32`, `DateTime`, or `DateTime64`.
- `hop_interval` — Positive `INTERVAL` defining the hop (slide) step.
- `window_interval` — Positive `INTERVAL` defining the window size (must be >= `hop_interval`).
- `timezone` — Optional constant IANA time zone name."#,
    parameters: r#""#,
    returned_value: r#"Inclusive start timestamp/date of the earliest matching hopping window."#,
    examples: r#"SELECT hop_start(to_datetime('2024-06-01 10:12:00'), INTERVAL 5 MINUTE, INTERVAL 10 MINUTE);"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_HOP_END: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the exclusive end timestamp of the earliest hopping (sliding) window of width `window_interval` advancing by `hop_interval` that contains `ts`."#,
    syntax: r#"hop_end(ts, hop_interval, window_interval [, timezone])"#,
    arguments: r#"- `ts` — Input `Date`, `Date32`, `DateTime`, or `DateTime64`.
- `hop_interval` — Positive `INTERVAL` defining the hop (slide) step.
- `window_interval` — Positive `INTERVAL` defining the window size (must be >= `hop_interval`).
- `timezone` — Optional constant IANA time zone name."#,
    parameters: r#""#,
    returned_value: r#"Exclusive end timestamp/date of the earliest matching hopping window."#,
    examples: r#"SELECT hop_end(to_datetime('2024-06-01 10:12:00'), INTERVAL 5 MINUTE, INTERVAL 10 MINUTE);"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DATE_TRUNC: FunctionDocumentation = FunctionDocumentation {
    description: r#"Truncates a date or timestamp down to the specified calendar or time unit (`microsecond`, `millisecond`, `second`, `minute`, `hour`, `day`, `week`, `month`, `quarter`, `year`), optionally in a specific time zone."#,
    syntax: r#"date_trunc(unit, value[, timezone])"#,
    arguments: r#"- `unit` — Truncation unit string.
- `value` — Input `Date`, `Date32`, `DateTime`, or `DateTime64` value.
- `timezone` — Optional IANA time zone name."#,
    parameters: r#""#,
    returned_value: r#"Truncated temporal value matching the input type family."#,
    examples: r#"```sql
SELECT date_trunc('month', to_datetime('2026-04-19 14:35:22'));
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DATE_PART: FunctionDocumentation = FunctionDocumentation {
    description: r#"Extracts a numeric date or time field (`year`, `quarter`, `month`, `week`, `day`, `dow`, `isodow`, `doy`, `hour`, `minute`, `second`, `millisecond`, `microsecond`, `nanosecond`, `epoch`, etc.) from a temporal value. Also backs the SQL `EXTRACT(field FROM expr)` syntax."#,
    syntax: r#"date_part(field, value[, timezone])"#,
    arguments: r#"- `field` — Field name to extract.
- `value` — Input `Date`, `Date32`, `DateTime`, `DateTime64`, `Time`, or `Time64` value.
- `timezone` — Optional IANA time zone name."#,
    parameters: r#""#,
    returned_value: r#"Extracted numeric component as `Int64` (or `Float64` for `epoch`)."#,
    examples: r#"```sql
SELECT date_part('year', to_date('2026-04-19')), EXTRACT(MONTH FROM to_date('2026-04-19'));
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_PARSE_DATETIME: FunctionDocumentation = FunctionDocumentation {
    description: r#"Parses a string into a `DateTime64(6)` timestamp using an explicit strftime-style format string (`%Y`, `%m`, `%d`, `%H`, `%M`, `%S`, `%f`, `%z`, `%Z`, `%s`, etc.) and an optional time zone."#,
    syntax: r#"parse_datetime(text, format[, timezone])"#,
    arguments: r#"- `text` — Input date/time string.
- `format` — Format template using `%` specifiers.
- `timezone` — Optional IANA time zone name."#,
    parameters: r#""#,
    returned_value: r#"Parsed timestamp as `DateTime64(6)` (or `DateTime64(6, timezone)`)."#,
    examples: r#"```sql
SELECT parse_datetime('19/04/2026 14:30:05', '%d/%m/%Y %H:%M:%S');
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_PARSE_DATETIME_OR_NULL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Parses a string into a `Nullable(DateTime64(6))` timestamp using an explicit strftime-style format string, returning `NULL` when an input value does not match the format or represents an invalid date/time."#,
    syntax: r#"parse_datetime_or_null(text, format[, timezone])"#,
    arguments: r#"- `text` — Input date/time string.
- `format` — Format template using `%` specifiers.
- `timezone` — Optional IANA time zone name."#,
    parameters: r#""#,
    returned_value: r#"Parsed timestamp as `Nullable(DateTime64(6))` or `NULL` on parse failure."#,
    examples: r#"```sql
SELECT parse_datetime_or_null('not-a-date', '%Y-%m-%d');
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};
