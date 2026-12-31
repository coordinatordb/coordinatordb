/*! Embedded documentation for date, time, timestamp, and interval conversion functions. */

use super::FunctionDocumentation;

pub static DOC_DATE_633A6C7A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts the argument to the Date data type. This is a MySQL compatibility alias for `to_date`. It behaves the same as `to_date`.
"#,
    syntax: r#"date(expr)"#,
    arguments: r#"- `expr` — The value to convert. [`String`](/reference/data-types/string) or [`UInt32`](/reference/data-types/int-uint) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Date value. [`Date`](/reference/data-types/date)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT date('2023-01-01')
```

```response title=Response
2023-01-01
```
"#,
    introduced_in: r#"21.2.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_PARSEDATETIMEBESTEFFORT_C99C8617: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a date and time in the String representation to DateTime data type.
The function parses [ISO 8601](https://www.iso.org/iso-8601-date-and-time-format.html), [RFC 1123 - 5.2.14 RFC-822](https://datatracker.ietf.org/doc/html/rfc822) Date and Time Specification, numeric and textual date and time formats.

Supported non-standard formats:
- A string containing 9..10 digit unix timestamp.
- A string with a date and a time component: `YYYYMMDDhhmmss`, `DD/MM/YYYY hh:mm:ss`, `DD-MM-YY hh:mm`, `YYYY-MM-DD hh:mm:ss`, etc.
- A string with a date, but no time component: `YYYY`, `YYYYMM`, `YYYY*MM`, `DD/MM/YYYY`, `DD-MM-YY` etc.
- A string with a day and time: `DD`, `DD hh`, `DD hh:mm`. In this case `MM` is substituted by `01`.
- A string that includes the date and time along with time zone offset information: `YYYY-MM-DD hh:mm:ss ±h:mm`, etc.
- A syslog timestamp: `Mmm dd hh:mm:ss`. For example, `Jun  9 14:20:32`.

For all of the formats with separator the function parses months names expressed by their full name or by the first three letters of a month name.
If the year is not specified, it is considered to be equal to the current year.
"#,
    syntax: r#"parse_datetime_auto(time_string[, time_zone])"#,
    arguments: r#"- `time_string` — String containing a date and time to convert. [`String`](/reference/data-types/string)
- `time_zone` — Optional. Time zone according to which `time_string` is parsed. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns `time_string` as a `DateTime`. [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT parse_datetime_auto('23/10/2025 12:12:57') AS parse_datetime_auto
```

```response title=Response
┌─parse_datetime_auto─┐
│     2025-10-23 12:12:57 │
└─────────────────────────┘
```

**With timezone**

```sql title=Query
SELECT parse_datetime_auto('Sat, 18 Aug 2025 07:22:16 GMT', 'Asia/Istanbul') AS parse_datetime_auto
```

```response title=Response
┌─parse_datetime_auto─┐
│     2025-08-18 10:22:16 │
└─────────────────────────┘
```

**Unix timestamp**

```sql title=Query
SELECT parse_datetime_auto('1735689600') AS parse_datetime_auto
```

```response title=Response
┌─parse_datetime_auto─┐
│     2025-01-01 00:00:00 │
└─────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_PARSEDATETIMEBESTEFFORTORNULL_D7BA9232: FunctionDocumentation =
    FunctionDocumentation {
        description: r#"
The same as [`parse_datetime_auto`](#parse_datetime_auto) except that it returns `NULL` when it encounters a date format that cannot be processed.
The function parses [ISO 8601](https://en.wikipedia.org/wiki/ISO_8601), [RFC 1123 - 5.2.14 RFC-822 Date and Time Specification](https://tools.ietf.org/html/rfc1123#page-55), numeric and textual date and time formats.

Supported non-standard formats:
- A string containing 9..10 digit unix timestamp.
- A string with a date and a time component: `YYYYMMDDhhmmss`, `DD/MM/YYYY hh:mm:ss`, `DD-MM-YY hh:mm`, `YYYY-MM-DD hh:mm:ss`, etc.
- A string with a date, but no time component: `YYYY`, `YYYYMM`, `YYYY*MM`, `DD/MM/YYYY`, `DD-MM-YY` etc.
- A string with a day and time: `DD`, `DD hh`, `DD hh:mm`. In this case `MM` is substituted by `01`.
- A string that includes the date and time along with time zone offset information: `YYYY-MM-DD hh:mm:ss ±h:mm`, etc.
- A syslog timestamp: `Mmm dd hh:mm:ss`. For example, `Jun  9 14:20:32`.

For all of the formats with separator the function parses months names expressed by their full name or by the first three letters of a month name.
If the year is not specified, it is considered to be equal to the current year.
"#,
        syntax: r#"parse_datetime_auto_or_null(time_string[, time_zone])"#,
        arguments: r#"- `time_string` — String containing a date and time to convert. [`String`](/reference/data-types/string)
- `time_zone` — Optional. Time zone according to which `time_string` is parsed. [`String`](/reference/data-types/string)"#,
        parameters: r#""#,
        returned_value: r#"Returns `time_string` as a DateTime, or `NULL` if the input cannot be parsed. [`DateTime`](/reference/data-types/datetime) or [`NULL`](/reference/syntax#null)"#,
        examples: r#"**Usage example**

```sql title=Query
SELECT parse_datetime_auto_or_null('23/10/2025 12:12:57') AS valid,
       parse_datetime_auto_or_null('invalid') AS invalid
```

```response title=Response
┌─valid───────────────┬─invalid─┐
│ 2025-10-23 12:12:57 │    ᴺᵁᴸᴸ │
└─────────────────────┴─────────┘
```
"#,
        introduced_in: r#"1.1.0"#,
        categories: r#"Type Conversion"#,
        deterministic: Some(true),
        higher_order: Some(false),
    };

pub static DOC_PARSEDATETIMEBESTEFFORTORZERO_0D355B50: FunctionDocumentation =
    FunctionDocumentation {
        description: r#"
Same as [`parse_datetime_auto`](#parse_datetime_auto) except that it returns a zero date or a zero date time when it encounters a date format that cannot be processed.
The function parses [ISO 8601](https://en.wikipedia.org/wiki/ISO_8601), [RFC 1123 - 5.2.14 RFC-822 Date and Time Specification](https://tools.ietf.org/html/rfc1123#page-55), numeric and textual date and time formats.

Supported non-standard formats:
- A string containing 9..10 digit unix timestamp.
- A string with a date and a time component: `YYYYMMDDhhmmss`, `DD/MM/YYYY hh:mm:ss`, `DD-MM-YY hh:mm`, `YYYY-MM-DD hh:mm:ss`, etc.
- A string with a date, but no time component: `YYYY`, `YYYYMM`, `YYYY*MM`, `DD/MM/YYYY`, `DD-MM-YY` etc.
- A string with a day and time: `DD`, `DD hh`, `DD hh:mm`. In this case `MM` is substituted by `01`.
- A string that includes the date and time along with time zone offset information: `YYYY-MM-DD hh:mm:ss ±h:mm`, etc.
- A syslog timestamp: `Mmm dd hh:mm:ss`. For example, `Jun  9 14:20:32`.

For all of the formats with separator the function parses months names expressed by their full name or by the first three letters of a month name.
If the year is not specified, it is considered to be equal to the current year.
"#,
        syntax: r#"parse_datetime_auto_or_zero(time_string[, time_zone])"#,
        arguments: r#"- `time_string` — String containing a date and time to convert. [`String`](/reference/data-types/string)
- `time_zone` — Optional. Time zone according to which `time_string` is parsed. [`String`](/reference/data-types/string)"#,
        parameters: r#""#,
        returned_value: r#"Returns `time_string` as a `DateTime`, or zero date/datetime (`1970-01-01` or `1970-01-01 00:00:00`) if the input cannot be parsed. [`DateTime`](/reference/data-types/datetime)"#,
        examples: r#"**Usage example**

```sql title=Query
SELECT parse_datetime_auto_or_zero('23/10/2025 12:12:57') AS valid,
       parse_datetime_auto_or_zero('invalid') AS invalid
```

```response title=Response
┌─valid───────────────┬─invalid─────────────┐
│ 2025-10-23 12:12:57 │ 1970-01-01 00:00:00 │
└─────────────────────┴─────────────────────┘
```
"#,
        introduced_in: r#"1.1.0"#,
        categories: r#"Type Conversion"#,
        deterministic: Some(true),
        higher_order: Some(false),
    };

pub static DOC_PARSEDATETIMEBESTEFFORTUS_A417E537: FunctionDocumentation = FunctionDocumentation {
    description: r#"
This function behaves like [`parse_datetime_auto`](#parse_datetime_auto) for ISO date formats, e.g. `YYYY-MM-DD hh:mm:ss`, and other date formats where the month and date components can be unambiguously extracted, e.g. `YYYYMMDDhhmmss`, `YYYY-MM`, `DD hh`, or `YYYY-MM-DD hh:mm:ss ±h:mm`.
If the month and the date components cannot be unambiguously extracted, e.g. `MM/DD/YYYY`, `MM-DD-YYYY`, or `MM-DD-YY`, it prefers the US date format instead of `DD/MM/YYYY`, `DD-MM-YYYY`, or `DD-MM-YY`.
As an exception to the previous statement, if the month is bigger than 12 and smaller or equal than 31, this function falls back to the behavior of [`parse_datetime_auto`](#parse_datetime_auto), e.g. `15/08/2020` is parsed as `2020-08-15`.
"#,
    syntax: r#"parse_datetime_auto_us(time_string[, time_zone])"#,
    arguments: r#"- `time_string` — String containing a date and time to convert. [`String`](/reference/data-types/string)
- `time_zone` — Optional. Time zone according to which `time_string` is parsed. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns `time_string` as a `DateTime` using US date format preference for ambiguous cases. [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT parse_datetime_auto_us('02/10/2025') AS us_format,
       parse_datetime_auto_us('15/08/2025') AS fallback_to_standard
```

```response title=Response
┌─us_format───────────┬─fallback_to_standard─┐
│ 2025-02-10 00:00:00 │  2025-08-15 00:00:00 │
└─────────────────────┴──────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_PARSEDATETIMEBESTEFFORTUSORNULL_33A3F96C: FunctionDocumentation =
    FunctionDocumentation {
        description: r#"
Same as [`parse_datetime_auto_us`](#parse_datetime_auto_us) function except that it returns `NULL` when it encounters a date format that cannot be processed.

This function behaves like [`parse_datetime_auto`](#parse_datetime_auto) for ISO date formats, but prefers the US date format for ambiguous cases, with `NULL` return on parsing errors.
"#,
        syntax: r#"parse_datetime_auto_us_or_null(time_string[, time_zone])"#,
        arguments: r#"- `time_string` — String containing a date and time to convert. [`String`](/reference/data-types/string)
- `time_zone` — Optional. Time zone according to which `time_string` is parsed. [`String`](/reference/data-types/string)"#,
        parameters: r#""#,
        returned_value: r#"Returns `time_string` as a DateTime using US format preference, or `NULL` if the input cannot be parsed. [`DateTime`](/reference/data-types/datetime) or [`NULL`](/reference/syntax#null)"#,
        examples: r#"**Usage example**

```sql title=Query
SELECT parse_datetime_auto_us_or_null('02/10/2025') AS valid_us,
       parse_datetime_auto_us_or_null('invalid') AS invalid
```

```response title=Response
┌─valid_us────────────┬─invalid─┐
│ 2025-02-10 00:00:00 │    ᴺᵁᴸᴸ │
└─────────────────────┴─────────┘
```
"#,
        introduced_in: r#"1.1.0"#,
        categories: r#"Type Conversion"#,
        deterministic: Some(true),
        higher_order: Some(false),
    };

pub static DOC_PARSEDATETIMEBESTEFFORTUSORZERO_9513486A: FunctionDocumentation =
    FunctionDocumentation {
        description: r#"
Same as [`parse_datetime_auto_us`](#parse_datetime_auto_us) function except that it returns zero date (`1970-01-01`) or zero date with time (`1970-01-01 00:00:00`) when it encounters a date format that cannot be processed.

This function behaves like [`parse_datetime_auto`](#parse_datetime_auto) for ISO date formats, but prefers the US date format for ambiguous cases, with zero return on parsing errors.
"#,
        syntax: r#"parse_datetime_auto_us_or_zero(time_string[, time_zone])"#,
        arguments: r#"- `time_string` — String containing a date and time to convert. [`String`](/reference/data-types/string)
- `time_zone` — Optional. Time zone according to which `time_string` is parsed. [`String`](/reference/data-types/string)"#,
        parameters: r#""#,
        returned_value: r#"Returns `time_string` as a `DateTime` using US format preference, or zero date/datetime (`1970-01-01` or `1970-01-01 00:00:00`) if the input cannot be parsed. [`DateTime`](/reference/data-types/datetime)"#,
        examples: r#"**Usage example**

```sql title=Query
SELECT parse_datetime_auto_us_or_zero('02/10/2025') AS valid_us,
       parse_datetime_auto_us_or_zero('invalid') AS invalid
```

```response title=Response
┌─valid_us────────────┬─invalid─────────────┐
│ 2025-02-10 00:00:00 │ 1970-01-01 00:00:00 │
└─────────────────────┴─────────────────────┘
```
"#,
        introduced_in: r#"1.1.0"#,
        categories: r#"Type Conversion"#,
        deterministic: Some(true),
        higher_order: Some(false),
    };

pub static DOC_PERCENT_RANK_AD85DCAB: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_TODATE_90908BA7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to type [`Date`](/reference/data-types/date).
Supports conversion from String, FixedString, DateTime, or numeric types.
"#,
    syntax: r#"to_date(x)"#,
    arguments: r#"- `x` — Input value to convert. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) or [`DateTime`](/reference/data-types/datetime) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted input value. [`Date`](/reference/data-types/date)"#,
    examples: r#"**String to Date conversion**

```sql title=Query
SELECT to_date('2025-04-15')
```

```response title=Response
2025-04-15
```

**DateTime to Date conversion**

```sql title=Query
SELECT to_date(to_datetime('2025-04-15 10:30:00'))
```

```response title=Response
2025-04-15
```

**Integer to Date conversion**

```sql title=Query
SELECT to_date(20297)
```

```response title=Response
2025-07-28
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATE32_530CD984: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts the argument to the [Date32](/reference/data-types/date32) data type.
If the value is outside the `[0000-01-01, 9999-12-31]` range, `to_date32` returns the border values supported by [Date32](/reference/data-types/date32).
If the argument is of type [`Date`](/reference/data-types/date), it's bounds are taken into account.
"#,
    syntax: r#"to_date32(expr)"#,
    arguments: r#"- `expr` — The value to convert. [`String`](/reference/data-types/string) or [`UInt32`](/reference/data-types/int-uint) or [`Date`](/reference/data-types/date)"#,
    parameters: r#""#,
    returned_value: r#"Returns a calendar date. [`Date32`](/reference/data-types/date32)"#,
    examples: r#"**Within range**

```sql title=Query
SELECT to_date32('2025-01-01') AS value, toTypeName(value)
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
value:           2025-01-01
toTypeName(value): Date32
```

**Before 1900**

```sql title=Query
SELECT to_date32('1899-01-01') AS value, toTypeName(value)
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
value:           1899-01-01
toTypeName(value): Date32
```
"#,
    introduced_in: r#"21.9.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATE32ORDEFAULT_259F2A5E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts the argument to the [Date32](/reference/data-types/date32) data type. If the argument cannot be converted, which includes a numeric value outside of the range of [Date32](/reference/data-types/date32), the function returns a default value which is either the second argument (if specified), or otherwise `1900-01-01`, the historical default value of [Date32](/reference/data-types/date32) (not its lower boundary, which is `0000-01-01`). If the argument has [Date](/reference/data-types/date) type, its borders are taken into account.

Note that, unlike [to_date32](#to_date32), this function does not saturate an out-of-range numeric argument to the boundaries of [Date32](/reference/data-types/date32); such an argument is treated as unconvertible.
"#,
    syntax: r#"to_date32_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Date32`](/reference/data-types/date32)"#,
    parameters: r#""#,
    returned_value: r#"Value of type Date32 if successful, otherwise returns the default value if passed or 1900-01-01 if not. [`Date32`](/reference/data-types/date32)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_date32_or_default('1930-01-01', to_date32('2020-01-01'))
```

```response title=Response
1930-01-01
```

**Failed conversion**

```sql title=Query
SELECT to_date32_or_default('xx1930-01-01', to_date32('2020-01-01'))
```

```response title=Response
2020-01-01
```

**Out-of-range number**

```sql title=Query
SELECT to_date32_or_default(to_uint64(18446744073709551615), to_date32('2020-01-01'))
```

```response title=Response
2020-01-01
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATE32ORNULL_276BAD09: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type Date32 but returns `NULL` if an invalid argument is received.
The same as [`to_date32`](#to_date32) but returns `NULL` if an invalid argument is received.
"#,
    syntax: r#"to_date32_or_null(x)"#,
    arguments: r#"- `x` — A string representation of a date. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Date32 value if successful, otherwise `NULL`. [`Date32`](/reference/data-types/date32) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_date32_or_null('2025-01-01'), to_date32_or_null('invalid')
```

```response title=Response
┌─to_date32_or_null('2025-01-01')─┬─to_date32_or_null('invalid')─┐
│                   2025-01-01 │                      ᴺᵁᴸᴸ │
└──────────────────────────────┴───────────────────────────┘
```
"#,
    introduced_in: r#"21.9.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATE32ORZERO_C042AEF4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Date32](/reference/data-types/date32) but returns the default value `1900-01-01` if an invalid argument is received.
The same as [to_date32](#to_date32) but returns `1900-01-01` if an invalid argument is received.
Note that `1900-01-01` is a historical default value for invalid input, not the lower boundary of [Date32](/reference/data-types/date32), which is `0000-01-01`.

See also:
- [`to_date32`](#to_date32)
- [`to_date32_or_null`](#to_date32_or_null)
- [`to_date32_or_default`](#to_date32_or_default)
"#,
    syntax: r#"to_date32_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of a date. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Date32 value if successful, otherwise the historical default value for invalid input (`1900-01-01`). [`Date32`](/reference/data-types/date32)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_date32_or_zero('2025-01-01'), to_date32_or_zero('')
```

```response title=Response
┌─to_date32_or_zero('2025-01-01')─┬─to_date32_or_zero('')─┐
│                   2025-01-01 │         1900-01-01 │
└──────────────────────────────┴────────────────────┘
```
"#,
    introduced_in: r#"21.9.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATEORDEFAULT_9B728E56: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [to_date](#to_date) but if unsuccessful, returns a default value which is either the second argument (if specified), or otherwise the lower boundary of [Date](/reference/data-types/date).
"#,
    syntax: r#"to_date_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Date`](/reference/data-types/date)"#,
    parameters: r#""#,
    returned_value: r#"Value of type Date if successful, otherwise returns the default value if passed or 1970-01-01 if not. [`Date`](/reference/data-types/date)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_date_or_default('2022-12-30')
```

```response title=Response
2022-12-30
```

**Failed conversion**

```sql title=Query
SELECT to_date_or_default('', CAST('2023-01-01', 'Date'))
```

```response title=Response
2023-01-01
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATEORNULL_5FC7E97A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type `Date` but returns `NULL` if an invalid argument is received.
The same as [`to_date`](#to_date) but returns `NULL` if an invalid argument is received.
An integer argument is interpreted the same way as by `to_date` (a number of days since 1970-01-01 if it does not exceed 65535, a Unix timestamp otherwise), and produces `NULL` if it is out of range of the `Date` type.
"#,
    syntax: r#"to_date_or_null(x)"#,
    arguments: r#"- `x` — A string representation of a date, or an integer number of days or a Unix timestamp. [`String`](/reference/data-types/string) or [`(U)Int8/16/32/64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Date value if successful, otherwise `NULL`. [`Date`](/reference/data-types/date) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_date_or_null('2025-12-30'), to_date_or_null('invalid')
```

```response title=Response
┌─to_date_or_null('2025-12-30')─┬─to_date_or_null('invalid')─┐
│                 2025-12-30 │                    ᴺᵁᴸᴸ │
└────────────────────────────┴─────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATEORZERO_56AD5AEF: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Date`](/reference/data-types/date) but returns the lower boundary of [`Date`](/reference/data-types/date) if an invalid argument is received.
The same as [to_date](#to_date) but returns lower boundary of [`Date`](/reference/data-types/date) if an invalid argument is received.

See also:
- [`to_date`](#to_date)
- [`to_date_or_null`](#to_date_or_null)
- [`to_date_or_default`](#to_date_or_default)
"#,
    syntax: r#"to_date_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of a date. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Date value if successful, otherwise the lower boundary of Date (`1970-01-01`). [`Date`](/reference/data-types/date)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_date_or_zero('2025-12-30'), to_date_or_zero('')
```

```response title=Response
┌─to_date_or_zero('2025-12-30')─┬─to_date_or_zero('')─┐
│                 2025-12-30 │       1970-01-01 │
└────────────────────────────┴──────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATETIME_35824CC1: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to type [DateTime](/reference/data-types/datetime).

:::note
If `expr` is a number, it is interpreted as the number of seconds since the beginning of the Unix Epoch (as Unix timestamp).
If `expr` is a [String](/reference/data-types/string), it may be interpreted as a Unix timestamp or as a string representation of date / date with time.
Thus, parsing of short numbers' string representations (up to 4 digits) is explicitly disabled due to ambiguity, e.g. a string `'1999'` may be both a year (an incomplete string representation of Date / DateTime) or a unix timestamp. Longer numeric strings are allowed.
:::
"#,
    syntax: r#"to_datetime(expr[, time_zone])"#,
    arguments: r#"- `expr` — The value. [`String`](/reference/data-types/string) or [`Int`](/reference/data-types/int-uint) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)
- `time_zone` — Time zone. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a date time. [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_datetime('2025-01-01 00:00:00'), to_datetime(1735689600, 'UTC')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_datetime('2025-01-01 00:00:00'): 2025-01-01 00:00:00
to_datetime(1735689600, 'UTC'):     2025-01-01 00:00:00
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATETIME32_BDFF6404: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to type `DateTime`.
Supports conversion from `String`, `FixedString`, `Date`, `Date32`, `Time`, `DateTime`, `DateTime64`, or numeric types (`(U)Int8`, `(U)Int16`, `(U)Int32`, `(U)Int64`, `BFloat16`, `Float32`, `Float64`). `Decimal` and `Time64` values are not supported and result in an exception; the `Time` type and wide integer types such as `(U)Int128`/`(U)Int256` wrap around instead of saturating.
`DateTime32` is an alias of `DateTime` and supports dates from `1970-01-01 00:00:00` to `2106-02-07 06:28:15`.
When converting from a string or from one of the saturating numeric types listed above, values outside of this range are saturated to the range boundaries. Non-finite floating-point values (`NaN`, `inf`, `-inf`) cannot be converted and result in an exception.
Conversions from other date and time types such as `Date32` or `DateTime64` follow the `date_time_overflow_behavior` setting: the default `ignore` mode may produce wrapped-around values, `saturate` clamps them to the range boundaries, and `throw` throws an exception.
"#,
    syntax: r#"to_datetime32(x[, timezone])"#,
    arguments: r#"- `x` — Input value to convert. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`BFloat16`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`Time`](/reference/data-types/time) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `timezone` — Optional. Timezone for the returned `DateTime` value. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted input value. [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**From a string**

```sql title=Query
SELECT to_datetime32('2025-01-01 00:00:00') AS value, toTypeName(value);
```

```response title=Response
┌───────────────value─┬─toTypeName(value)─┐
│ 2025-01-01 00:00:00 │ DateTime          │
└─────────────────────┴───────────────────┘
```

**From a Unix timestamp**

```sql title=Query
SELECT to_datetime32(1735689600, 'UTC') AS value, toTypeName(value);
```

```response title=Response
┌───────────────value─┬─toTypeName(value)─┐
│ 2025-01-01 00:00:00 │ DateTime('UTC')   │
└─────────────────────┴───────────────────┘
```

**With a timezone**

```sql title=Query
SELECT to_datetime32('2025-01-01 00:00:00', 'Asia/Istanbul') AS value, toTypeName(value);
```

```response title=Response
┌───────────────value─┬─toTypeName(value)─────────┐
│ 2025-01-01 00:00:00 │ DateTime('Asia/Istanbul') │
└─────────────────────┴───────────────────────────┘
```
"#,
    introduced_in: r#"20.9.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATETIME64_E2C06BA8: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`DateTime64`](/reference/data-types/datetime64).
"#,
    syntax: r#"to_datetime64(expr, scale[, timezone])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `scale` — Tick size (precision): 10^(-scale) seconds. [`UInt8`](/reference/data-types/int-uint)
- `timezone` — Optional. Time zone for the specified `DateTime64` object. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a calendar date and time of day, with sub-second precision. [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**The value is within the range**

```sql title=Query
SELECT to_datetime64('2025-01-01 00:00:00.000', 3) AS value, toTypeName(value);
```

```response title=Response
┌───────────────────value─┬─toTypeName(to_datetime64('2025-01-01 00:00:00.000', 3))─┐
│ 2025-01-01 00:00:00.000 │ DateTime64(3)                                          │
└─────────────────────────┴────────────────────────────────────────────────────────┘
```

**As decimal with precision**

```sql title=Query
SELECT to_datetime64(1546300800.000, 3) AS value, toTypeName(value);
-- Without the decimal point the value is still treated as Unix Timestamp in seconds
SELECT to_datetime64(1546300800000, 3) AS value, toTypeName(value);
```

```response title=Response
┌───────────────────value─┬─toTypeName(to_datetime64(1546300800000, 3))─┐
│ 2282-12-31 00:00:00.000 │ DateTime64(3)                              │
└─────────────────────────┴────────────────────────────────────────────┘
```

**With timezone**

```sql title=Query
SELECT to_datetime64('2025-01-01 00:00:00', 3, 'Asia/Istanbul') AS value, toTypeName(value);
```

```response title=Response
┌───────────────────value─┬─toTypeName(to_datetime64('2025-01-01 00:00:00', 3, 'Asia/Istanbul'))─┐
│ 2025-01-01 00:00:00.000 │ DateTime64(3, 'Asia/Istanbul')                                      │
└─────────────────────────┴─────────────────────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATETIME64ORDEFAULT_B9374F77: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [to_datetime64](#to_datetime64), this function converts an input value to a value of type [DateTime64](/reference/data-types/datetime64),
but returns either the default value of [DateTime64](/reference/data-types/datetime64)
or the provided default if an invalid argument is received.
"#,
    syntax: r#"to_datetime64_or_default(expr, scale[, timezone, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `scale` — Tick size (precision): 10^-precision seconds. [`UInt8`](/reference/data-types/int-uint)
- `timezone` — Optional. Time zone. [`String`](/reference/data-types/string)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Value of type DateTime64 if successful, otherwise returns the default value if passed or 1970-01-01 00:00:00.000 if not. [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_datetime64_or_default('1976-10-18 00:00:00.30', 3)
```

```response title=Response
1976-10-18 00:00:00.300
```

**Failed conversion**

```sql title=Query
SELECT to_datetime64_or_default('1976-10-18 00:00:00 30', 3, 'UTC', to_datetime64('2001-01-01 00:00:00.00',3))
```

```response title=Response
2000-12-31 23:00:00.000
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATETIME64ORNULL_9F947FEB: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type `DateTime64` but returns `NULL` if an invalid argument is received.
The same as `to_datetime64` but returns `NULL` if an invalid argument is received.
An integer argument is interpreted as a Unix timestamp in whole seconds and produces `NULL` if it is out of range of the `DateTime64` type.
"#,
    syntax: r#"to_datetime64_or_null(x[, precision[, timezone]])"#,
    arguments: r#"- `x` — A string representation of a date with time and subsecond precision, or an integer Unix timestamp. [`String`](/reference/data-types/string) or [`(U)Int8/16/32/64`](/reference/data-types/int-uint)
- `precision` — Optional. The subsecond precision of the returned value. [`UInt8`](/reference/data-types/int-uint)
- `timezone` — Optional. Time zone of the returned value. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a DateTime64 value if successful, otherwise `NULL`. [`DateTime64`](/reference/data-types/datetime64) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_datetime64_or_null('2025-12-30 13:44:17.123'), to_datetime64_or_null('invalid')
```

```response title=Response
┌─to_datetime64_or_null('2025-12-30 13:44:17.123')─┬─to_datetime64_or_null('invalid')─┐
│                       2025-12-30 13:44:17.123 │                          ᴺᵁᴸᴸ │
└───────────────────────────────────────────────┴───────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATETIME64ORZERO_03A86E73: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [DateTime64](/reference/data-types/datetime64) but returns the lower boundary of [DateTime64](/reference/data-types/datetime64) if an invalid argument is received.
The same as [to_datetime64](#to_datetime64) but returns lower boundary of [DateTime64](/reference/data-types/datetime64) if an invalid argument is received.

See also:
- [to_datetime64](#to_datetime64).
- [to_datetime64_or_null](#to_datetime64_or_null).
- [to_datetime64_or_default](#to_datetime64_or_default).
"#,
    syntax: r#"to_datetime64_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of a date with time and subsecond precision. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a DateTime64 value if successful, otherwise the lower boundary of DateTime64 (`1970-01-01 00:00:00.000`). [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_datetime64_or_zero('2025-12-30 13:44:17.123'), to_datetime64_or_zero('invalid')
```

```response title=Response
┌─to_datetime64_or_zero('2025-12-30 13:44:17.123')─┬─to_datetime64_or_zero('invalid')─┐
│                       2025-12-30 13:44:17.123 │       1970-01-01 00:00:00.000 │
└───────────────────────────────────────────────┴───────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATETIMEORDEFAULT_FCB57DCA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [to_datetime](#to_datetime) but if unsuccessful, returns a default value which is either the third argument (if specified), or otherwise the lower boundary of [DateTime](/reference/data-types/datetime).
"#,
    syntax: r#"to_datetime_or_default(expr[, timezone, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `timezone` — Optional. Time zone. [`String`](/reference/data-types/string)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#""#,
    returned_value: r#"Value of type DateTime if successful, otherwise returns the default value if passed or 1970-01-01 00:00:00 if not. [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_datetime_or_default('2022-12-30 13:44:17')
```

```response title=Response
2022-12-30 13:44:17
```

**Failed conversion**

```sql title=Query
SELECT to_datetime_or_default('', 'UTC', CAST('2023-01-01', 'DateTime(\'UTC\')'))
```

```response title=Response
2023-01-01 00:00:00
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATETIMEORNULL_8C9F9BA3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type `DateTime` but returns `NULL` if an invalid argument is received.
The same as [`to_datetime`](#to_datetime) but returns `NULL` if an invalid argument is received.
An integer argument is interpreted as a Unix timestamp and produces `NULL` if it is out of range of the `DateTime` type.
"#,
    syntax: r#"to_datetime_or_null(x[, timezone])"#,
    arguments: r#"- `x` — A string representation of a date with time, or an integer Unix timestamp. [`String`](/reference/data-types/string) or [`(U)Int8/16/32/64`](/reference/data-types/int-uint)
- `timezone` — Optional. Time zone of the returned value. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a `DateTime` value if successful, otherwise `NULL`. [`DateTime`](/reference/data-types/datetime) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_datetime_or_null('2025-12-30 13:44:17'), to_datetime_or_null('invalid')
```

```response title=Response
┌─to_datetime_or_null('2025-12-30 13:44:17')─┬─to_datetime_or_null('invalid')─┐
│                     2025-12-30 13:44:17 │                        ᴺᵁᴸᴸ │
└─────────────────────────────────────────┴─────────────────────────────┘
```

**Integer argument with a time zone**

```sql title=Query
SELECT to_datetime_or_null(1583851242, 'Asia/Shanghai'), to_datetime_or_null(4294967296)
```

```response title=Response
┌─to_datetime_or_null(1583851242, 'Asia/Shanghai')─┬─to_datetime_or_null(4294967296)─┐
│                           2020-03-10 22:40:42 │                         ᴺᵁᴸᴸ │
└───────────────────────────────────────────────┴──────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATETIMEORZERO_320117D0: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [DateTime](/reference/data-types/datetime) but returns the lower boundary of [DateTime](/reference/data-types/datetime) if an invalid argument is received.
The same as [to_datetime](#to_datetime) but returns lower boundary of [DateTime](/reference/data-types/datetime) if an invalid argument is received.
"#,
    syntax: r#"to_datetime_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of a date with time. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a DateTime value if successful, otherwise the lower boundary of DateTime (`1970-01-01 00:00:00`). [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_datetime_or_zero('2025-12-30 13:44:17'), to_datetime_or_zero('invalid')
```

```response title=Response
┌─to_datetime_or_zero('2025-12-30 13:44:17')─┬─to_datetime_or_zero('invalid')─┐
│                     2025-12-30 13:44:17 │         1970-01-01 00:00:00 │
└─────────────────────────────────────────┴─────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVAL_DEF41CD3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Creates an Interval value from a numeric value and a unit string.

This function provides a unified way to create intervals of different types (seconds, minutes, hours, days, weeks, months, quarters, years)
from a single function by specifying the unit as a string argument. The unit string is case-insensitive.

This is equivalent to calling type-specific functions like `to_interval_second`, `to_interval_minute`, `to_interval_day`, etc.,
but allows the unit to be specified dynamically as a string parameter.
"#,
    syntax: r#"to_interval(value, unit)"#,
    arguments: r#"- `value` — The numeric value representing the number of units. Can be any numeric type. [`Int8`](/reference/data-types/int-uint) or [`Int16`](/reference/data-types/int-uint) or [`Int32`](/reference/data-types/int-uint) or [`Int64`](/reference/data-types/int-uint) or [`UInt8`](/reference/data-types/int-uint) or [`UInt16`](/reference/data-types/int-uint) or [`UInt32`](/reference/data-types/int-uint) or [`UInt64`](/reference/data-types/int-uint) or [`Float32`](/reference/data-types/float) or [`Float64`](/reference/data-types/float)
- `unit` — The unit of time. Must be a constant string. Valid values: 'nanosecond', 'microsecond', 'millisecond', 'second', 'minute', 'hour', 'day', 'week', 'month', 'quarter', 'year'. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an Interval value of the specified type. The result type depends on the unit: IntervalNanosecond, IntervalMicrosecond, IntervalMillisecond, IntervalSecond, IntervalMinute, IntervalHour, IntervalDay, IntervalWeek, IntervalMonth, IntervalQuarter, or IntervalYear. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Create intervals with different units**

```sql title=Query
SELECT
    to_interval(5, 'second') AS seconds,
    to_interval(3, 'day') AS days,
    to_interval(2, 'month') AS months
```

```response title=Response
┌─seconds─┬─days─┬─months─┐
│ 5       │ 3    │ 2      │
└─────────┴──────┴────────┘
```

**Use intervals in date arithmetic**

```sql title=Query
SELECT
    now() AS current_time,
    now() + to_interval(1, 'hour') AS one_hour_later,
    now() - to_interval(7, 'day') AS week_ago
```

```response title=Response
┌─────────current_time─┬──one_hour_later─────┬────────────week_ago─┐
│ 2025-01-04 10:30:00  │ 2025-01-04 11:30:00 │ 2024-12-28 10:30:00 │
└──────────────────────┴─────────────────────┴─────────────────────┘
```

**Dynamic interval creation**

```sql title=Query
SELECT to_date('2025-01-01') + to_interval(number, 'day') AS dates
FROM numbers(5)
```

```response title=Response
┌──────dates─┐
│ 2025-01-01 │
│ 2025-01-02 │
│ 2025-01-03 │
│ 2025-01-04 │
│ 2025-01-05 │
└────────────┘
```
"#,
    introduced_in: r#"25.4.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALDAY_43920214: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` days of data type [`IntervalDay`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_day(n)"#,
    arguments: r#"- `n` — Number of days. Integer numbers or string representations thereof, and float numbers. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` days. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_date('2025-06-15') AS date,
    to_interval_day(5) AS interval_to_days
SELECT date + interval_to_days AS result
```

```response title=Response
┌─────result─┐
│ 2025-06-20 │
└────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALHOUR_8153D0B6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` hours of data type [`IntervalHour`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_hour(n)"#,
    arguments: r#"- `n` — Number of hours. Integer numbers or string representations thereof, and float numbers. [`Int*`](/reference/data-types/int-uint) or [`UInt*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` hours. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_date('2025-06-15') AS date,
    to_interval_hour(12) AS interval_to_hours
SELECT date + interval_to_hours AS result
```

```response title=Response
┌──────────────result─┐
│ 2025-06-15 12:00:00 │
└─────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALMICROSECOND_98E0E8BD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` microseconds of data type [`IntervalMicrosecond`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_microsecond(n)"#,
    arguments: r#"- `n` — Number of microseconds. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` microseconds. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_datetime('2025-06-15') AS date,
    to_interval_microsecond(30) AS interval_to_microseconds
SELECT date + interval_to_microseconds AS result
```

```response title=Response
┌─────────────────────result─┐
│ 2025-06-15 00:00:00.000030 │
└────────────────────────────┘
```
"#,
    introduced_in: r#"22.6.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALMILLISECOND_63BAD08A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` milliseconds of data type [IntervalMillisecond](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_millisecond(n)"#,
    arguments: r#"- `n` — Number of milliseconds. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` milliseconds. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_datetime('2025-06-15') AS date,
    to_interval_millisecond(30) AS interval_to_milliseconds
SELECT date + interval_to_milliseconds AS result
```

```response title=Response
┌──────────────────result─┐
│ 2025-06-15 00:00:00.030 │
└─────────────────────────┘
```
"#,
    introduced_in: r#"22.6.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALMINUTE_75681B35: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` minutes of data type [`IntervalMinute`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_minute(n)"#,
    arguments: r#"- `n` — Number of minutes. Integer numbers or string representations thereof, and float numbers. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` minutes. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_date('2025-06-15') AS date,
    to_interval_minute(12) AS interval_to_minutes
SELECT date + interval_to_minutes AS result
```

```response title=Response
┌──────────────result─┐
│ 2025-06-15 00:12:00 │
└─────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALMONTH_3F42AC89: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` months of data type [`IntervalMonth`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_month(n)"#,
    arguments: r#"- `n` — Number of months. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` months. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_date('2025-06-15') AS date,
    to_interval_month(1) AS interval_to_month
SELECT date + interval_to_month AS result
```

```response title=Response
┌─────result─┐
│ 2025-07-15 │
└────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALNANOSECOND_BBD1D4F1: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` nanoseconds of data type [`IntervalNanosecond`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_nanosecond(n)"#,
    arguments: r#"- `n` — Number of nanoseconds. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` nanoseconds. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_datetime('2025-06-15') AS date,
    to_interval_nanosecond(30) AS interval_to_nanoseconds
SELECT date + interval_to_nanoseconds AS result
```

```response title=Response
┌────────────────────────result─┐
│ 2025-06-15 00:00:00.000000030 │
└───────────────────────────────┘
```
"#,
    introduced_in: r#"22.6.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALQUARTER_C0B12944: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` quarters of data type [`IntervalQuarter`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_quarter(n)"#,
    arguments: r#"- `n` — Number of quarters. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` quarters. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_date('2025-06-15') AS date,
    to_interval_quarter(1) AS interval_to_quarter
SELECT date + interval_to_quarter AS result
```

```response title=Response
┌─────result─┐
│ 2025-09-15 │
└────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALSECOND_F446164A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` seconds of data type [`IntervalSecond`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_second(n)"#,
    arguments: r#"- `n` — Number of seconds. Integer numbers or string representations thereof, and float numbers. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` seconds. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_date('2025-06-15') AS date,
    to_interval_second(30) AS interval_to_seconds
SELECT date + interval_to_seconds AS result
```

```response title=Response
┌──────────────result─┐
│ 2025-06-15 00:00:30 │
└─────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALWEEK_14B15C3A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` weeks of data type [`IntervalWeek`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_week(n)"#,
    arguments: r#"- `n` — Number of weeks. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` weeks. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_date('2025-06-15') AS date,
    to_interval_week(1) AS interval_to_week
SELECT date + interval_to_week AS result
```

```response title=Response
┌─────result─┐
│ 2025-06-22 │
└────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALYEAR_64A7A1BE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` years of data type [`IntervalYear`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_year(n)"#,
    arguments: r#"- `n` — Number of years. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` years. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_date('2024-06-15') AS date,
    to_interval_year(1) AS interval_to_year
SELECT date + interval_to_year AS result
```

```response title=Response
┌─────result─┐
│ 2025-06-15 │
└────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOTIME_9F8D22DA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to type [Time](/reference/data-types/time).
Supports conversion from String, FixedString, DateTime, DateTime64, or numeric types representing seconds since midnight.
Numeric values outside of the range of the type (`-999:59:59` to `999:59:59`, that is `-3599999` to `3599999` seconds) are saturated to the range boundaries, and non-finite floating-point values (`NaN`, `inf`, `-inf`) cannot be converted and result in an exception.
"#,
    syntax: r#"to_time(x)"#,
    arguments: r#"- `x` — Input value to convert. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`(U)Int*`](/reference/data-types/int-uint) or [`BFloat16`](/reference/data-types/float) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted value. [`Time`](/reference/data-types/time)"#,
    examples: r#"**DateTime64 to Time conversion**

```sql title=Query
SELECT to_time(to_datetime64('2025-04-15 14:30:25.123', 3))
```

```response title=Response
14:30:25
```

**DateTime to Time conversion**

```sql title=Query
SELECT to_time(to_datetime('2025-04-15 14:30:25'))
```

```response title=Response
14:30:25
```

**Integer (seconds since epoch) to Time conversion**

```sql title=Query
SELECT to_time(to_datetime(52225, 'UTC'))
```

```response title=Response
14:30:25
```
"#,
    introduced_in: r#"25.5.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOTIME64_54F9BEE7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to type [Time64](/reference/data-types/time64).
Supports conversion from String, FixedString, DateTime64, or numeric types representing seconds since midnight.
Provides sub-second precision for time values, up to `scale` fractional digits.
"#,
    syntax: r#"to_time64(x, scale)"#,
    arguments: r#"- `x` — Input value to convert. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) or [`DateTime64`](/reference/data-types/datetime64) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `scale` — Precision (number of fractional digits, `0`–`9`) of the resulting `Time64`. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted value with the requested `scale`. [`Time64`](/reference/data-types/time64)"#,
    examples: r#"**String to Time64 conversion**

```sql title=Query
SET enable_time_time64_type = 1;
SELECT to_time64('14:30:25.123456', 6)
```

```response title=Response
14:30:25.123456
```

**DateTime64 to Time64 conversion**

```sql title=Query
SET enable_time_time64_type = 1;
SELECT to_time64(to_datetime64('2025-04-15 14:30:25.123456', 6), 6)
```

```response title=Response
14:30:25.123456
```

**Float (seconds since midnight) to Time64 conversion**

```sql title=Query
SET enable_time_time64_type = 1;
SELECT to_time64(52225.123456, 6)
```

```response title=Response
14:30:25.123456
```
"#,
    introduced_in: r#"25.6.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOTIME64ORNULL_30F00CFD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type `Time64` but returns `NULL` in case of an error.
Like [`to_time64`](#to_time64) but returns `NULL` instead of throwing an exception on conversion errors.

See also:
- [`to_time64`](#to_time64)
- [`to_time64_or_zero`](#to_time64_or_zero)
"#,
    syntax: r#"to_time64_or_null(x)"#,
    arguments: r#"- `x` — A string representation of a time with subsecond precision. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Time64 value if successful, otherwise `NULL`. [`Time64`](/reference/data-types/time64) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_time64_or_null('12:30:45.123'), to_time64_or_null('invalid')
```

```response title=Response
┌─to_time64_or_null('12:30:45.123')─┬─to_time64_or_null('invalid')─┐
│                   12:30:45.123 │                      ᴺᵁᴸᴸ │
└────────────────────────────────┴───────────────────────────┘
```
"#,
    introduced_in: r#"25.6.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOTIME64ORZERO_A79DF58D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type Time64 but returns `00:00:00.000` in case of an error.
Like [`to_time64`](#to_time64) but returns `00:00:00.000` instead of throwing an exception on conversion errors."#,
    syntax: r#"to_time64_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of a time with subsecond precision. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Time64 value if successful, otherwise `00:00:00.000`. [`Time64`](/reference/data-types/time64)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_time64_or_zero('12:30:45.123'), to_time64_or_zero('invalid')
```

```response title=Response
┌─to_time64_or_zero('12:30:45.123')─┬─to_time64_or_zero('invalid')─┐
│                   12:30:45.123 │              00:00:00.000 │
└────────────────────────────────┴───────────────────────────┘
```
"#,
    introduced_in: r#"25.6.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOTIMEORNULL_0E6E2A5C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type Time but returns `NULL` in case of an error.
Like [`to_time`](#to_time) but returns `NULL` instead of throwing an exception on conversion errors.

See also:
- [`to_time`](#to_time)
- [`to_time_or_zero`](#to_time_or_zero)
"#,
    syntax: r#"to_time_or_null(x)"#,
    arguments: r#"- `x` — A string representation of a time. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Time value if successful, otherwise `NULL`. [`Time`](/reference/data-types/time) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_time_or_null('12:30:45'), to_time_or_null('invalid')
```

```response title=Response
┌─to_time_or_null('12:30:45')─┬─to_time_or_null('invalid')─┐
│                 12:30:45 │                    ᴺᵁᴸᴸ │
└──────────────────────────┴─────────────────────────┘
```
"#,
    introduced_in: r#"25.5.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOTIMEORZERO_0617A899: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type Time but returns `00:00:00` in case of an error.
Like to_time but returns `00:00:00` instead of throwing an exception on conversion errors.
"#,
    syntax: r#"to_time_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of a time. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Time value if successful, otherwise `00:00:00`. [`Time`](/reference/data-types/time)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_time_or_zero('12:30:45'), to_time_or_zero('invalid')
```

```response title=Response
┌─to_time_or_zero('12:30:45')─┬─to_time_or_zero('invalid')─┐
│                 12:30:45 │                00:00:00 │
└──────────────────────────┴─────────────────────────┘
```
"#,
    introduced_in: r#"25.5.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};
