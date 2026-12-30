/*!
 * Reading a value from text, the way the engine reads `CAST(String AS T)`:
 * [`read_text`], and [`read_text_or_null`] for `CAST(String AS Nullable(T))` and the
 * `OrNull` conversions.
 *
 * # Grammars
 *
 * A type has two text grammars. The *whole-text* grammar reads all
 * of a text as one value:
 *
 * | Type | Text |
 * |---|---|
 * | integers, `Interval*` | `[+-]digits`, leading zeros free; an unsigned type takes no `-` |
 * | `Bool` | `true`, `false`, and in any case `1 0 t f y n yes no on off enable(d) disable(d)` |
 * | floats | `[+-]`, digits with a point and an exponent; `inf`, `infinity`, `nan` in any case |
 * | `Decimal(P, S)` | a float without the words; fraction digits beyond `S` are cut |
 * | `String` | the bytes as they are |
 * | `FixedString(N)` | at most N bytes, padded with zero bytes |
 * | `Date`, `Date32` | `YYYY-MM-DD` (one-digit month and day, any separators) or `YYYYMMDD`, optionally with ` hh:mm:ss[.f]` |
 * | `DateTime`, `DateTime64` | every form of `parse_datetime_auto` |
 * | `Time`, `Time64` | `[-]HHH:MM:SS` down to `S`, a fraction for `Time64` |
 * | `UUID` | 32 hex digits, with or without the four dashes |
 * | `IPv4`, `IPv6` | a dotted quad; IPv6 text, or a dotted quad as `::ffff:a.b.c.d` |
 * | `Enum` | an element's name, else an element's number |
 * | `Array`, `Tuple`, `Map` | `[e, ...]`, `(e, ...)`, `{k: v, ...}`, the elements in the quoted grammar |
 * | `Variant` | `NULL` in any case, else the first member, in the engine's priority order, that reads the text |
 * | `Dynamic` | the text as a `String` |
 * | `JSON` | a JSON object, read by the `JSON` type's reader (`text::json`); quoted inside a composite |
 * | `AggregateFunction` | the bytes of the serialized state |
 *
 * The *quoted* grammar reads one element of an array, a tuple, or a map:
 *
 * - Strings, `UUID`s, and `Enum` names are single-quoted, with backslash escapes and
 *   `''` for a quote. Dates, date-times, times, and IP addresses are single-quoted
 *   without escapes; an `Enum` name may also be an element's number in quotes.
 * - Numbers are bare. An integer is read by the engine's fast reader: no `+`, and a
 *   leading `0` is a number by itself, so `[01]` is not an array.
 * - `DateTime` and `DateTime64` also take a bare Unix timestamp (`1704450030.5`), and
 *   `Time` and `Time64` a bare count of seconds or ticks.
 * - `Bool` is `true` or `false` in any case, `1`, `0`, or a quoted word.
 * - `NULL` in any case is NULL for a `Nullable` element and the type's default value
 *   for any other.
 *
 * Whitespace may surround the elements and separators of a composite, not the whole
 * text. A trailing comma is allowed in arrays, maps, and one-element tuples.
 *
 * # Modes
 *
 * The engine reads the same text in three slightly different ways, kept apart by
 * [`Mode`]: `CAST(String AS T)` wraps an integer modulo 2^N (`CAST('256' AS UInt8)` is
 * `0`); `CAST(String AS Nullable(T))` and the `OrNull` functions need the integer to
 * fit (`300` is NULL for `UInt8`); and a `Variant` trying its members needs integers to
 * fit, takes only `true` and `false` for `Bool`, and no time after a date.
 *
 * # Additional rules
 *
 * - Whole-text maps and maps inside other composites are accepted.
 * - Decimal values inside composite `Variant` members use the ordinary decimal reader.
 * - `\x` must be followed by two hex digits.
 * - Bare `Time` values saturate to 999:59:59 while being read.
 * - `Dynamic` inside a composite is unsupported (`UNSUPPORTED_FEATURE`); quoted
 *   text does not provide the required type inference.
 */

use std::fmt::Display;

use crate::num::{
    I256, U256, bf16_from_f32, bf16_to_f32, parse_decimal_text, parse_f32_text, parse_f64_text,
    read_decimal_prefix, round_to_f16,
};
use crate::text::json::read_json;
use crate::text::{cannot_parse, parse_error, quote};
use crate::time::{
    DATE_TIME_MAX_SECONDS, TIME_MAX_SECONDS, TimeZone, parse_bare_date, parse_date,
    parse_date_time, parse_date_time64, parse_date32, parse_time, parse_time64, read_date_time,
    read_date_time64, read_time, read_time64,
};
use crate::{
    BitmapValue, DataType, DecimalWidth, EnumDef, Error, ErrorCode, GeoKind, MAX_VARIANT_MEMBERS,
    MapDef, Result, TupleDef, Value,
};

/**
 * Read the whole of `text` as a value of `ty`, as in `CAST(text AS ty)`.
 * See the module documentation for each type's grammar.
 *
 * `Nullable(T)` and `LowCardinality(T)` read `T`: the text `NULL` is not NULL here
 * (`CAST('NULL' AS Nullable(String))` is the string `NULL`), and a text that is not a
 * `T` is an error; [`read_text_or_null`] makes it NULL. A `DateTime` without a zone
 * reads in the session zone, UTC.
 *
 * # Errors
 *
 * - The family's code when `text` is not a value of `ty` and the family's reader says
 *   why: `CANNOT_PARSE_NUMBER` (a float), `CANNOT_PARSE_BOOL`, `CANNOT_PARSE_DATE`,
 *   `CANNOT_PARSE_DATETIME` (a date and time, or a time), `CANNOT_PARSE_UUID`,
 *   `CANNOT_PARSE_IPV4`, `CANNOT_PARSE_IPV6`; in the text of a composite
 *   `CANNOT_READ_ARRAY_FROM_TEXT`, `CANNOT_READ_MAP_FROM_TEXT`,
 *   `CANNOT_PARSE_INPUT_ASSERTION_FAILED` (a missing bracket, comma, colon, or quote, or
 *   text that ends early), `CANNOT_PARSE_QUOTED_STRING`, and
 *   `UNEXPECTED_DATA_AFTER_PARSED_VALUE` (more text after the whole value).
 * - `CANNOT_PARSE_TEXT` — any other text that is not a value of `ty`: an integer, a
 *   decimal, or an interval that is not one, or a value followed by more text.
 * - `INCORRECT_DATA` — no member of a `Variant` reads the text.
 * - `DECIMAL_OVERFLOW` — a decimal has more integer digits than its type holds, or a
 *   `DateTime64` is out of its range.
 * - `TOO_LARGE_STRING_SIZE` — a string is longer than its `FixedString(N)`.
 * - `UNKNOWN_ELEMENT_OF_ENUM` — no element of an `Enum` has the name or number.
 * - `CANNOT_CONVERT_TYPE` — `ty` is `Nothing`, which has no values.
 * - `INCORRECT_DATA` — a `JSON` text is not a JSON object of the type.
 * - `UNSUPPORTED_FEATURE` — `ty` has `Dynamic` inside a composite.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{read_text, DataType, Value, ErrorCode};
 *
 * let ty = |name: &str| DataType::from_name(name).unwrap();
 * assert_eq!(read_text(&ty("UInt8"), b"+7").unwrap(), Value::UInt64(7));
 * assert_eq!(read_text(&ty("UInt8"), b"300").unwrap(), Value::UInt64(44)); // wraps
 * assert_eq!(read_text(&ty("Date"), b"2024-01-05").unwrap(), Value::UInt64(19_727));
 * assert_eq!(
 *     read_text(&ty("Array(Nullable(String))"), b"['a\\'b', NULL]").unwrap(),
 *     Value::Array(Box::new([Value::string("a'b"), Value::Null])),
 * );
 * assert_eq!(read_text(&ty("Int32"), b"1.5").unwrap_err().error_code(), ErrorCode::CannotParseText);
 * assert_eq!(read_text(&ty("Date"), b"x").unwrap_err().error_code(), ErrorCode::CannotParseDate);
 * assert_eq!(read_text(&ty("Array(UInt8)"), b"[1]x").unwrap_err().error_code(), ErrorCode::UnexpectedDataAfterParsedValue);
 * ```
 */
pub fn read_text(ty: &DataType, text: &[u8]) -> Result<Value> {
    read_whole(ty, text, Mode::Cast)
}

/**
 * Read the whole of `text` as a value of `ty` the way `CAST(text AS Nullable(ty))`
 * and the engine's `OrNull` functions do: like [`read_text`], but an integer must fit
 * its type (`300` is no `UInt8`), the elements of a composite are read as a `Variant`
 * member is, and a text that is not a value is NULL.
 *
 * `Bool`, `Enum8`, `Enum16`, the `Interval` types, and `JSON` are the exception: as
 * in the engine, whose parsing conversions to NULL cover only the numbers, strings,
 * dates, times, `UUID`s, and IP addresses, they read like [`read_text`] and fail on a
 * text that is not a value. (`checked_cast_or_null` makes a bad `Bool` NULL; its caller
 * gets that from [`read_text`].)
 *
 * # Returns
 *
 * The value, or `None` when `text` is not a value of `ty`.
 *
 * # Errors
 *
 * - The errors of [`read_text`], for a `Bool`, `Enum`, `Interval`, or `JSON` `ty`.
 * - `UNSUPPORTED_FEATURE` — `ty` has `Dynamic` inside a composite.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{read_text_or_null, DataType, Value, ErrorCode};
 *
 * assert_eq!(read_text_or_null(&DataType::UInt8, b"200").unwrap(), Some(Value::UInt64(200)));
 * assert_eq!(read_text_or_null(&DataType::UInt8, b"300").unwrap(), None);
 * assert_eq!(read_text_or_null(&DataType::Float64, b"x").unwrap(), None);
 * assert_eq!(read_text_or_null(&DataType::Bool, b"2").unwrap_err().error_code(), ErrorCode::CannotParseBool);
 * ```
 */
pub fn read_text_or_null(ty: &DataType, text: &[u8]) -> Result<Option<Value>> {
    let mut inner = ty;
    while let DataType::Nullable(t) | DataType::LowCardinality(t) = inner {
        inner = t;
    }
    if matches!(
        inner,
        DataType::Bool
            | DataType::Enum8(_)
            | DataType::Enum16(_)
            | DataType::Interval(_)
            | DataType::Json(_)
    ) {
        return read_whole(ty, text, Mode::Cast).map(Some);
    }
    match read_whole(ty, text, Mode::OrNull) {
        Ok(value) => Ok(Some(value)),
        // A type this reader cannot read yet is no text that is not a value.
        Err(e) if e.error_code() == ErrorCode::UnsupportedFeature => Err(e),
        Err(_) => Ok(None),
    }
}

/**
 * Read the whole of `text` as a value of `ty` with [`read_text_or_null`]'s grammar, but
 * fail where it gives NULL: integers must fit their type, and a composite's elements are
 * read as a `Variant` member is. This is the reader of `checked_cast` from text and of
 * The engine's `toTOrNull` and `toTOrZero` functions.
 *
 * # Errors
 *
 * The errors of [`read_text`].
 */
pub fn read_text_checked(ty: &DataType, text: &[u8]) -> Result<Value> {
    read_whole(ty, text, Mode::OrNull)
}

/** Read one complete value in the quoted Values grammar, including NULL and trailing whitespace. */
pub fn read_quoted_checked(ty: &DataType, text: &[u8]) -> Result<Value> {
    let mut reader = Reader::new(text);
    let value = read_quoted(ty, &mut reader, Mode::OrNull)?;
    reader.skip_whitespace();
    if !reader.at_end() {
        return Err(reader.expected(
            ErrorCode::UnexpectedDataAfterParsedValue,
            "the end of the text",
        ));
    }
    Ok(value)
}

/**
 * Read the whole of `text` as a value of `ty` the way the engine converts a string
 * constant to the type of the value it is compared with (`convertFieldToType`, which
 * reads with the type's whole-text serialization): the grammar of [`read_text`], except
 * that an integer must fit its type and a date takes no time after it
 * (`'2024-01-05 10:00:00'` is no `Date` here, though `CAST` reads it as one).
 *
 * # Errors
 *
 * The errors of [`read_text`]; `CANNOT_PARSE_TEXT` for a `Date` followed by a time.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{read_text_constant, DataType, ErrorCode, Value};
 *
 * assert_eq!(read_text_constant(&DataType::Date, b"2024-01-05").unwrap(), Value::UInt64(19_727));
 * let err = read_text_constant(&DataType::Date, b"2024-01-05 10:00:00").unwrap_err();
 * assert_eq!(err.error_code(), ErrorCode::CannotParseText);
 * ```
 */
pub fn read_text_constant(ty: &DataType, text: &[u8]) -> Result<Value> {
    read_whole(ty, text, Mode::Constant)
}

/**
 * Which of the engine's readers a text is read with. They agree on the grammar and
 * differ in what they make of a few texts.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /** `CAST(String AS T)`: the throwing readers. */
    Cast,
    /** `CAST(String AS Nullable(T))`, `toTOrNull`: the throwing grammar with checked integers. */
    OrNull,
    /** A `Variant` trying a member, and the elements of an `OrNull` composite: the non-throwing serializations. */
    Variant,
    /** A string constant converted to the type it is compared with: the whole-text serializations. */
    Constant,
}

impl Mode {
    /**
     * Whether an integer must fit its type (`tryReadIntText`) instead of wrapping
     * modulo 2^N (`readIntText`). The 128- and 256-bit integers wrap either way: their
     * overflow check is a no-op in the engine.
     */
    fn checks_overflow(self) -> bool {
        self != Mode::Cast
    }

    /** Whether `Bool` takes the words beyond `true` and `false` (`allow_special_bool_values`). */
    fn special_bools(self) -> bool {
        self != Mode::Variant
    }

    /** Whether a whole-text date may be followed by a time, which is ignored. */
    fn date_with_time(self) -> bool {
        matches!(self, Mode::Cast | Mode::OrNull)
    }

    /** The mode a composite's elements are read in: the serializations' throwing readers or their non-throwing ones. */
    fn elements(self) -> Mode {
        match self {
            Mode::Cast | Mode::Constant => Mode::Cast,
            Mode::OrNull | Mode::Variant => Mode::Variant,
        }
    }
}

/** Read the whole of `text` as a value of `ty`; see [`read_text`]. */
fn read_whole(ty: &DataType, text: &[u8], mode: Mode) -> Result<Value> {
    match ty {
        DataType::Nothing => Err(Error::new(
            ErrorCode::CannotConvertType,
            "Cannot convert String to Nothing: it has no values",
        )),
        DataType::Bool => bool_word(text, mode.special_bools())
            .map(|b| Value::UInt64(b as u64))
            .ok_or_else(|| parse_error(ErrorCode::CannotParseBool, text, "Bool")),
        DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::UInt128
        | DataType::UInt256
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Int128
        | DataType::Int256 => whole_integer(ty, ty, text, mode),
        DataType::Interval(_) => whole_integer(&DataType::Int64, ty, text, mode),
        DataType::Float16 => parse_f64_text(text)
            .map(|x| Value::Float64(round_to_f16(x)))
            .ok_or_else(|| float_error(text, "Float16")),
        DataType::BFloat16 => parse_f32_text(text)
            .map(|x| Value::Float64(bf16_to_f32(bf16_from_f32(x)) as f64))
            .ok_or_else(|| float_error(text, "BFloat16")),
        DataType::Float32 => parse_f32_text(text)
            .map(|x| Value::Float64(x as f64))
            .ok_or_else(|| float_error(text, "Float32")),
        DataType::Float64 => parse_f64_text(text)
            .map(Value::Float64)
            .ok_or_else(|| float_error(text, "Float64")),
        DataType::Decimal { precision, scale } => {
            let width = DecimalWidth::of_precision(*precision);
            let unscaled = match mode {
                // CAST counts digits against the width's largest precision.
                Mode::Cast | Mode::OrNull | Mode::Constant => {
                    parse_decimal_text(text, width, *scale)?
                }
                // The serialization counts them against P and stops at nothing but digits.
                Mode::Variant => {
                    let read = read_decimal_prefix(text, *precision, *scale, true)?;
                    if read.len != text.len() {
                        return Err(bad(text, ty));
                    }
                    read.unscaled
                }
            };
            Ok(Value::from_decimal(unscaled, width))
        }
        DataType::String => Ok(Value::String(text.into())),
        DataType::FixedString(n) => fixed_string(text.to_vec(), *n),
        DataType::Date => {
            let days = if mode.date_with_time() {
                parse_date(text)?
            } else {
                parse_bare_date(text, false, ErrorCode::CannotParseText)?
            };
            Ok(Value::UInt64(days as u64))
        }
        DataType::Date32 => Ok(Value::Int64(if mode.date_with_time() {
            parse_date32(text)?
        } else {
            parse_bare_date(text, true, ErrorCode::CannotParseText)?
        })),
        DataType::DateTime(tz) => Ok(Value::UInt64(parse_date_time(
            text,
            TimeZone::or_session(tz.as_ref()),
        )? as u64)),
        DataType::DateTime64(precision, tz) => Ok(Value::Int64(parse_date_time64(
            text,
            *precision,
            TimeZone::or_session(tz.as_ref()),
        )?)),
        DataType::Time => Ok(Value::Int64(parse_time(text)?)),
        DataType::Time64(precision) => Ok(Value::Int64(parse_time64(text, *precision)?)),
        DataType::Uuid => read_uuid(text).map(Value::from_u128),
        DataType::IPv4 => parse_ipv4(text)
            .map(|v| Value::UInt64(v as u64))
            .ok_or_else(|| parse_error(ErrorCode::CannotParseIpv4, text, "IPv4")),
        DataType::IPv6 => parse_ipv6(text)
            .map(Value::from_u128)
            .ok_or_else(|| parse_error(ErrorCode::CannotParseIpv6, text, "IPv6")),
        DataType::Enum8(def) | DataType::Enum16(def) => enum_element(def, ty, text),
        DataType::Nullable(inner) | DataType::LowCardinality(inner) => {
            read_whole(inner, text, mode)
        }
        DataType::SimpleAggregateFunction(sig) => read_whole(&sig.args[0], text, mode),
        DataType::Array(_)
        | DataType::Nested(_)
        | DataType::QBit(_)
        | DataType::Tuple(_)
        | DataType::Map(_)
        | DataType::Geo(
            GeoKind::Point
            | GeoKind::Ring
            | GeoKind::LineString
            | GeoKind::MultiLineString
            | GeoKind::Polygon
            | GeoKind::MultiPolygon
            | GeoKind::MultiPoint,
        ) => {
            let mut r = Reader::new(text);
            read_value(ty, &mut r, mode.elements())
                .and_then(|value| {
                    if r.at_end() {
                        Ok(value)
                    } else {
                        Err(r.expected(
                            ErrorCode::UnexpectedDataAfterParsedValue,
                            "the end of the text",
                        ))
                    }
                })
                .map_err(|e| e.with_context(format_args!("Cannot read {ty} from {}", quote(text))))
        }
        DataType::Variant(def) => whole_variant(ty, &def.members, text),
        DataType::Geo(GeoKind::Geometry) => whole_variant(ty, &geometry_members(), text),
        DataType::Dynamic { .. } => Ok(Value::Dynamic(Box::new((
            DataType::String,
            Value::String(text.into()),
        )))),
        DataType::Json(def) => read_json(def, text).map(|object| Value::Json(Box::new(object))),
        DataType::AggregateFunction(_) => Ok(Value::AggState(text.into())),
        DataType::Bitmap => BitmapValue::parse_text(text).map(Value::Bitmap),
    }
}

/**
 * Read the whole of `text` as an integer of `int_ty` (`ty` itself, or `Int64` for an
 * interval `ty`), with `readIntText`'s grammar.
 *
 * # Errors
 *
 * The error of [`integer_error`]; in the checked mode (`checked_cast`) every failure
 * into an integer of at most 64 bits is `CANNOT_PARSE_TEXT` one failure whatever its cause. The wider integers keep
 * `readIntText`'s codes there too with it.
 */
fn whole_integer(int_ty: &DataType, ty: &DataType, text: &[u8], mode: Mode) -> Result<Value> {
    let unsigned = int_ty.is_unsigned_integer();
    let wide = matches!(
        int_ty,
        DataType::UInt128 | DataType::UInt256 | DataType::Int128 | DataType::Int256
    );
    scan_int(text, unsigned)
        .filter(|int| int.end == text.len())
        .and_then(|int| {
            integer_value(
                int_ty,
                int.negative,
                &text[int.start..int.end],
                mode.checks_overflow(),
            )
        })
        .ok_or_else(|| {
            if mode == Mode::OrNull && !wide {
                parse_error(ErrorCode::CannotParseText, text, &ty.to_string())
            } else {
                integer_error(text, unsigned, ty)
            }
        })
}

/**
 * The error for `text` that is no integer of `ty`: `ATTEMPT_TO_READ_AFTER_EOF` for empty text, `CANNOT_PARSE_NUMBER` for a
 * sign that no digit follows or a `-` before an unsigned one, and `CANNOT_PARSE_TEXT`
 * otherwise (no digit or sign first, more text after the digits, or a value out of range).
 */
fn integer_error(text: &[u8], unsigned: bool, ty: &DataType) -> Error {
    let code = match text {
        [] => ErrorCode::AttemptToReadAfterEof,
        [b'-', ..] if unsigned => ErrorCode::CannotParseNumber,
        [b'+' | b'-', rest @ ..] if !rest.first().is_some_and(u8::is_ascii_digit) => {
            ErrorCode::CannotParseNumber
        }
        _ => ErrorCode::CannotParseText,
    };
    parse_error(code, text, &ty.to_string())
}

/**
 * Read the whole of `text` as a value of the `Variant` `ty` with `members`: NULL for
 * `NULL` in any case (or `ᴺᵁᴸᴸ`), else the first member in text priority order that
 * reads the whole text as a `Variant` member.
 */
fn whole_variant(ty: &DataType, members: &[DataType], text: &[u8]) -> Result<Value> {
    if text.eq_ignore_ascii_case(b"NULL") || text == "ᴺᵁᴸᴸ".as_bytes() {
        return Ok(Value::Null);
    }
    let (order, n) = text_read_order(members);
    for &i in &order[..n] {
        if let Ok(value) = read_whole(&members[i as usize], text, Mode::Variant) {
            return Ok(Value::Variant(Box::new((i, value))));
        }
    }
    Err(no_variant(text, ty))
}

/**
 * Read one element of type `ty` in the quoted grammar: `NULL` (in any case) is NULL for
 * a type that can hold it and the type's default value for any other, as the engine
 * reads with `input_format_null_as_default`.
 */
fn read_quoted(ty: &DataType, r: &mut Reader<'_>, mode: Mode) -> Result<Value> {
    let ty = match ty {
        DataType::SimpleAggregateFunction(sig) => &sig.args[0],
        ty => ty,
    };
    if r.eat_ignore_case(b"null") {
        return Ok(if ty.is_nullable_or_lc_nullable() {
            Value::Null
        } else {
            ty.default_value()
        });
    }
    read_value(ty, r, mode)
}

/**
 * The error of a composite's text that lacks a character its syntax needs at that place:
 * the closing quote after a date or a time, the rest of `true` or `false`.
 */
const EXPECTED_CHARACTER: ErrorCode = ErrorCode::CannotParseInputAssertionFailed;

/** Read one value of type `ty` (not NULL) in the quoted grammar. */
fn read_value(ty: &DataType, r: &mut Reader<'_>, mode: Mode) -> Result<Value> {
    match ty {
        DataType::Nothing => {
            Err(r.expected(ErrorCode::CannotParseText, "nothing: Nothing has no values"))
        }
        DataType::Bool => quoted_bool(r, mode),
        DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::UInt128
        | DataType::UInt256
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Int128
        | DataType::Int256 => quoted_integer(ty, r, mode),
        DataType::Interval(_) => quoted_integer(&DataType::Int64, r, mode),
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
            quoted_float(ty, r)
        }
        DataType::Decimal { precision, scale } => {
            let read = read_decimal_prefix(r.rest(), *precision, *scale, false)?;
            r.pos += read.len;
            Ok(Value::from_decimal(
                read.unscaled,
                DecimalWidth::of_precision(*precision),
            ))
        }
        DataType::String => Ok(Value::String(r.quoted_string()?.into_boxed_slice())),
        DataType::FixedString(n) => fixed_string(r.quoted_string()?, *n),
        // Inside quotes the closing quote must follow a date, a date and time, or a
        // time, so more text there fails as the missing quote.
        DataType::Date => {
            Ok(Value::UInt64(
                parse_bare_date(r.raw_quoted()?, false, EXPECTED_CHARACTER)? as u64,
            ))
        }
        DataType::Date32 => Ok(Value::Int64(parse_bare_date(
            r.raw_quoted()?,
            true,
            EXPECTED_CHARACTER,
        )?)),
        DataType::DateTime(tz) => {
            let seconds = if r.peek() == Some(b'\'') {
                read_date_time(
                    r.raw_quoted()?,
                    TimeZone::or_session(tz.as_ref()),
                    EXPECTED_CHARACTER,
                )?
            } else {
                // A Unix timestamp, saturated to the DateTime range; a fraction is cut.
                let seconds = r.timestamp(0)?;
                if seconds.is_negative() {
                    0
                } else {
                    seconds
                        .to_i64()
                        .map_or(DATE_TIME_MAX_SECONDS, |s| s.min(DATE_TIME_MAX_SECONDS))
                }
            };
            Ok(Value::UInt64(seconds as u64))
        }
        DataType::DateTime64(precision, tz) => {
            let ticks = if r.peek() == Some(b'\'') {
                read_date_time64(
                    r.raw_quoted()?,
                    *precision,
                    TimeZone::or_session(tz.as_ref()),
                    Some(EXPECTED_CHARACTER),
                )?
            } else {
                r.timestamp(*precision)?.to_i64().ok_or_else(|| {
                    Error::new(
                        ErrorCode::DecimalOverflow,
                        format!("Numeric value is out of range for {ty}"),
                    )
                })?
            };
            Ok(Value::Int64(ticks))
        }
        DataType::Time => {
            let seconds = if r.peek() == Some(b'\'') {
                read_time(r.raw_quoted()?, EXPECTED_CHARACTER)?
            } else {
                // The engine keeps the low 32 bits of the count.
                (quoted_int64(r, mode)? as i32 as i64).clamp(-TIME_MAX_SECONDS, TIME_MAX_SECONDS)
            };
            Ok(Value::Int64(seconds))
        }
        DataType::Time64(precision) => {
            let ticks = if r.peek() == Some(b'\'') {
                read_time64(r.raw_quoted()?, *precision, EXPECTED_CHARACTER)?
            } else {
                quoted_int64(r, mode)?
            };
            Ok(Value::Int64(ticks))
        }
        DataType::Uuid => {
            let text = r.quoted_string()?;
            parse_uuid(&text)
                .map(Value::from_u128)
                .ok_or_else(|| uuid_error(&text))
        }
        DataType::IPv4 => {
            let text = r.raw_quoted()?;
            parse_ipv4(text)
                .map(|v| Value::UInt64(v as u64))
                .ok_or_else(|| parse_error(ErrorCode::CannotParseIpv4, text, "IPv4"))
        }
        DataType::IPv6 => {
            let text = r.raw_quoted()?;
            parse_ipv6(text)
                .map(Value::from_u128)
                .ok_or_else(|| parse_error(ErrorCode::CannotParseIpv6, text, "IPv6"))
        }
        DataType::Enum8(def) | DataType::Enum16(def) => enum_element(def, ty, &r.quoted_string()?),
        DataType::Nullable(inner) | DataType::LowCardinality(inner) => read_value(inner, r, mode),
        DataType::SimpleAggregateFunction(sig) => read_value(&sig.args[0], r, mode),
        DataType::Array(element) => Ok(Value::Array(
            read_array(r, |r| read_quoted(element, r, mode))?.into(),
        )),
        DataType::Nested(def) => {
            let element = DataType::Tuple(def.clone());
            Ok(Value::Array(
                read_array(r, |r| read_quoted(&element, r, mode))?.into(),
            ))
        }
        DataType::QBit(def) => {
            let items = read_array(r, |r| read_quoted(&def.element, r, mode))?;
            if items.len() != def.dimension as usize {
                return Err(Error::new(
                    ErrorCode::CannotParseInputAssertionFailed,
                    format!(
                        "{ty} needs {} elements, the text has {}",
                        def.dimension,
                        items.len()
                    ),
                ));
            }
            Ok(Value::Array(items.into()))
        }
        DataType::Tuple(def) => read_tuple(def, r, mode),
        DataType::Map(def) => read_map(def, r, mode),
        DataType::Geo(GeoKind::Point) => Ok(Value::Tuple(
            read_tuple_items(r, 2, |_, r| read_quoted(&DataType::Float64, r, mode))?.into(),
        )),
        DataType::Geo(GeoKind::Geometry) => quoted_variant(ty, &geometry_members(), r),
        DataType::Geo(kind) => {
            let element = DataType::Geo(geo_element(*kind));
            Ok(Value::Array(
                read_array(r, |r| read_quoted(&element, r, mode))?.into(),
            ))
        }
        DataType::Variant(def) => quoted_variant(ty, &def.members, r),
        DataType::Dynamic { .. } => Err(unsupported("Dynamic values inside a composite")),
        DataType::Json(def) => Ok(Value::Json(Box::new(read_json(def, &r.quoted_string()?)?))),
        DataType::AggregateFunction(_) => {
            Ok(Value::AggState(r.quoted_string()?.into_boxed_slice()))
        }
        DataType::Bitmap => {
            let text = r.quoted_string()?;
            BitmapValue::parse_text(&text).map(Value::Bitmap)
        }
    }
}

/**
 * Read a `Variant` element: the next quoted field (see [`Reader::quoted_field`]) is NULL
 * when it is `NULL` in any case, and otherwise the value of the first member in text
 * priority order that reads all of it.
 */
fn quoted_variant(ty: &DataType, members: &[DataType], r: &mut Reader<'_>) -> Result<Value> {
    let field = r.quoted_field()?;
    if field.eq_ignore_ascii_case(b"NULL") {
        return Ok(Value::Null);
    }
    let (order, n) = text_read_order(members);
    for &i in &order[..n] {
        let mut sub = Reader::new(field);
        if let Ok(value) = read_value(&members[i as usize], &mut sub, Mode::Variant)
            && sub.at_end()
        {
            return Ok(Value::Variant(Box::new((i, value))));
        }
    }
    Err(no_variant(field, ty))
}

/**
 * Read `[e, ...]`, each element with `element`. Whitespace may surround the elements
 * and commas, and a comma may end the list.
 */
fn read_array(
    r: &mut Reader<'_>,
    mut element: impl FnMut(&mut Reader<'_>) -> Result<Value>,
) -> Result<Vec<Value>> {
    r.expect(b'[', ErrorCode::CannotReadArrayFromText)?;
    let mut items = Vec::new();
    // The engine's loop: an element follows `[` or a comma, possibly after whitespace;
    // `]` may come instead of any element.
    while let Some(byte) = r.peek() {
        if byte == b']' {
            break;
        }
        // Every pass that does not end the loop reads an element, so a non-empty list
        // means this is not the first pass.
        if !items.is_empty() {
            if byte != b',' {
                return Err(r.expected(ErrorCode::CannotReadArrayFromText, "',' or ']'"));
            }
            r.pos += 1;
        }
        r.skip_whitespace();
        if r.peek() == Some(b']') {
            break;
        }
        items.push(element(r)?);
        r.skip_whitespace();
    }
    // The loop ends at `]` or at the end of the text, where this fails.
    r.expect(b']', ErrorCode::CannotParseInputAssertionFailed)?;
    Ok(items)
}

/** Read a tuple of `def`'s elements: `(e, ...)`. */
fn read_tuple(def: &TupleDef, r: &mut Reader<'_>, mode: Mode) -> Result<Value> {
    let items = read_tuple_items(r, def.elements.len(), |i, r| {
        read_quoted(&def.elements[i], r, mode)
    })?;
    Ok(Value::Tuple(items.into()))
}

/**
 * Read `(e1, ..., en)`, element `i` with `element(i)`. A tuple of one element may end
 * with a comma: `(1,)`.
 */
fn read_tuple_items(
    r: &mut Reader<'_>,
    n: usize,
    mut element: impl FnMut(usize, &mut Reader<'_>) -> Result<Value>,
) -> Result<Vec<Value>> {
    r.expect(b'(', ErrorCode::CannotParseInputAssertionFailed)?;
    let mut items = Vec::with_capacity(n);
    for i in 0..n {
        r.skip_whitespace();
        if i != 0 {
            r.expect(b',', ErrorCode::CannotParseInputAssertionFailed)?;
            r.skip_whitespace();
        }
        items.push(element(i, r)?);
    }
    if n == 1 {
        r.skip_whitespace();
        r.eat(b',');
    }
    r.skip_whitespace();
    r.expect(b')', ErrorCode::CannotParseInputAssertionFailed)?;
    Ok(items)
}

/** Read a map of `def`'s key and value types: `{k: v, ...}`, a comma allowed at the end. */
fn read_map(def: &MapDef, r: &mut Reader<'_>, mode: Mode) -> Result<Value> {
    r.expect(b'{', ErrorCode::CannotParseInputAssertionFailed)?;
    let mut entries = Vec::new();
    while let Some(byte) = r.peek() {
        if byte == b'}' {
            break;
        }
        if !entries.is_empty() {
            if byte != b',' {
                return Err(r.expected(ErrorCode::CannotReadMapFromText, "',' or '}'"));
            }
            r.pos += 1;
        }
        r.skip_whitespace();
        if r.peek() == Some(b'}') {
            break;
        }
        let key = read_quoted(&def.key, r, mode)?;
        r.skip_whitespace();
        r.expect(b':', ErrorCode::CannotParseInputAssertionFailed)?;
        r.skip_whitespace();
        let value = read_quoted(&def.value, r, mode)?;
        entries.push((key, value));
        r.skip_whitespace();
    }
    // The loop ends at `}` or at the end of the text, where this fails.
    r.expect(b'}', ErrorCode::CannotParseInputAssertionFailed)?;
    Ok(Value::Map(entries.into()))
}

/**
 * Read a bare integer of `int_ty` inside a composite: with the engine's fast reader
 * when casting (no `+`, a leading `0` is the whole number, nothing at all reads as 0),
 * and with `tryReadIntText` otherwise.
 */
fn quoted_integer(int_ty: &DataType, r: &mut Reader<'_>, mode: Mode) -> Result<Value> {
    let unsigned = int_ty.is_unsigned_integer();
    let rest = r.rest();
    let int = if mode.checks_overflow() {
        scan_int(rest, unsigned)
    } else {
        scan_int_fast(rest, unsigned)
    };
    let int = int.ok_or_else(|| r.expected(ErrorCode::CannotParseText, "a number"))?;
    let value = integer_value(
        int_ty,
        int.negative,
        &rest[int.start..int.end],
        mode.checks_overflow(),
    )
    .ok_or_else(|| cannot_parse(&rest[..int.end], &int_ty.to_string()))?;
    r.pos += int.end;
    Ok(value)
}

/** Read a bare `Int64` inside a composite with `readIntText` (wrapping when casting, checked otherwise). */
fn quoted_int64(r: &mut Reader<'_>, mode: Mode) -> Result<i64> {
    let rest = r.rest();
    let int =
        scan_int(rest, false).ok_or_else(|| r.expected(ErrorCode::CannotParseText, "a number"))?;
    match integer_value(
        &DataType::Int64,
        int.negative,
        &rest[int.start..int.end],
        mode.checks_overflow(),
    ) {
        Some(Value::Int64(v)) => {
            r.pos += int.end;
            Ok(v)
        }
        _ => Err(cannot_parse(&rest[..int.end], "Int64")),
    }
}

/** Read a bare float of `ty` (`Float16`, `BFloat16`, `Float32`, or `Float64`) inside a composite. */
fn quoted_float(ty: &DataType, r: &mut Reader<'_>) -> Result<Value> {
    let len = float_len(r.rest());
    let token = &r.rest()[..len];
    let value = match ty {
        DataType::Float64 => parse_f64_text(token),
        DataType::Float32 => parse_f32_text(token).map(|x| x as f64),
        DataType::Float16 => parse_f64_text(token).map(round_to_f16),
        _ => parse_f32_text(token).map(|x| bf16_to_f32(bf16_from_f32(x)) as f64),
    };
    let value = value
        .filter(|_| len > 0)
        .ok_or_else(|| r.expected(ErrorCode::CannotParseNumber, "a number"))?;
    r.pos += len;
    Ok(Value::Float64(value))
}

/**
 * Read a `Bool` inside a composite: `true` or `false` in any case, `1`, `0`, or a quoted
 * word of the whole-text grammar.
 */
fn quoted_bool(r: &mut Reader<'_>, mode: Mode) -> Result<Value> {
    let value = match r.peek().map(|b| b.to_ascii_lowercase()) {
        // A `t` or an `f` starts the word: the rest of it must follow.
        Some(b't') => {
            if !r.eat_ignore_case(b"true") {
                return Err(r.expected(EXPECTED_CHARACTER, "true"));
            }
            true
        }
        Some(b'f') => {
            if !r.eat_ignore_case(b"false") {
                return Err(r.expected(EXPECTED_CHARACTER, "false"));
            }
            false
        }
        Some(b'1') => {
            r.pos += 1;
            true
        }
        Some(b'0') => {
            r.pos += 1;
            false
        }
        Some(b'\'') => {
            let word = r.raw_quoted()?;
            bool_word(word, mode.special_bools())
                .ok_or_else(|| parse_error(ErrorCode::CannotParseBool, word, "Bool"))?
        }
        _ => return Err(r.expected(ErrorCode::CannotParseBool, "a Bool")),
    };
    Ok(Value::UInt64(value as u64))
}

/**
 * The value of a whole-text `Bool` word: `true` or `false`, and with `special` the
 * other words of the engine's `allow_special_bool_values`, in any case.
 */
fn bool_word(text: &[u8], special: bool) -> Option<bool> {
    const TRUE: [&[u8]; 8] = [
        b"1", b"t", b"true", b"y", b"yes", b"on", b"enable", b"enabled",
    ];
    const FALSE: [&[u8]; 8] = [
        b"0",
        b"f",
        b"false",
        b"n",
        b"no",
        b"off",
        b"disable",
        b"disabled",
    ];
    match text {
        b"true" => Some(true),
        b"false" => Some(false),
        _ if !special => None,
        _ if TRUE.iter().any(|w| text.eq_ignore_ascii_case(w)) => Some(true),
        _ if FALSE.iter().any(|w| text.eq_ignore_ascii_case(w)) => Some(false),
        _ => None,
    }
}

/**
 * The element of `def` that `text` names, else the element whose number `text` is.
 *
 * # Errors
 *
 * `UNKNOWN_ELEMENT_OF_ENUM` when there is no such element.
 */
fn enum_element(def: &EnumDef, ty: &DataType, text: &[u8]) -> Result<Value> {
    if let Some(value) = std::str::from_utf8(text)
        .ok()
        .and_then(|name| def.value_of(name))
    {
        return Ok(Value::Int64(value as i64));
    }
    let number = scan_int(text, false)
        .filter(|int| int.end == text.len() && int.end > int.start)
        .and_then(|int| {
            integer_value(
                &DataType::Int16,
                int.negative,
                &text[int.start..int.end],
                true,
            )
        });
    if let Some(Value::Int64(value)) = number
        && def.name_of(value as i16).is_some()
    {
        return Ok(Value::Int64(value));
    }
    Err(Error::new(
        ErrorCode::UnknownElementOfEnum,
        format!("Unknown element {} for type {ty}", quote(text)),
    ))
}

/**
 * A `FixedString(n)` value of `bytes`, padded with zero bytes.
 *
 * # Errors
 *
 * `TOO_LARGE_STRING_SIZE` when `bytes` is longer than `n`.
 */
fn fixed_string(mut bytes: Vec<u8>, n: u32) -> Result<Value> {
    if bytes.len() > n as usize {
        return Err(Error::new(
            ErrorCode::TooLargeStringSize,
            format!(
                "String of {} bytes is too long for type FixedString({n})",
                bytes.len()
            ),
        ));
    }
    bytes.resize(n as usize, 0);
    Ok(Value::String(bytes.into_boxed_slice()))
}

/** The position of an integer in a text: the sign, and the range of its digits (possibly empty). */
#[derive(Debug, Clone, Copy)]
struct IntText {
    negative: bool,
    start: usize,
    end: usize,
}

/**
 * Scan an integer at the start of `text`: one
 * optional sign (no `-` when `unsigned`), then digits up to the first other byte. With
 * no sign and no digits it is an empty integer, read as 0.
 *
 * # Returns
 *
 * `None` for an empty text, a sign without digits (`+`, `+-1`), or `-` for an
 * unsigned type.
 */
fn scan_int(text: &[u8], unsigned: bool) -> Option<IntText> {
    let (negative, start) = match *text.first()? {
        b'+' => (false, 1),
        b'-' if unsigned => return None,
        b'-' => (true, 1),
        _ => (false, 0),
    };
    let end = start
        + text[start..]
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .count();
    if start == 1 && end == start {
        return None;
    }
    Some(IntText {
        negative,
        start,
        end,
    })
}

/**
 * Scan an integer: `-` only for a signed
 * type, no `+`, and a leading `0` is the whole number. With no digits it is an empty
 * integer, read as 0.
 *
 * # Returns
 *
 * `None` for an empty text or a lone `-`.
 */
fn scan_int_fast(text: &[u8], unsigned: bool) -> Option<IntText> {
    let negative = !unsigned && text.first() == Some(&b'-');
    let start = negative as usize;
    match text.get(start) {
        None => None,
        Some(b'0') => Some(IntText {
            negative,
            start,
            end: start + 1,
        }),
        Some(_) => {
            let end = start
                + text[start..]
                    .iter()
                    .take_while(|b| b.is_ascii_digit())
                    .count();
            Some(IntText {
                negative,
                start,
                end,
            })
        }
    }
}

/**
 * The value of the integer type `ty` with the decimal `digits` and sign. With
 * `checked`, the value must fit `ty` (`None` otherwise); without, it wraps modulo
 * 2^N. The 128- and 256-bit types always wrap.
 */
fn integer_value(ty: &DataType, negative: bool, digits: &[u8], checked: bool) -> Option<Value> {
    let unsigned = ty.is_unsigned_integer();
    let bits = ty.number_size()? as u32 * 8;
    match bits {
        8..=64 => {
            let magnitude = if checked {
                let m = digits.iter().try_fold(0u64, |acc, &d| {
                    acc.checked_mul(10)?.checked_add((d - b'0') as u64)
                })?;
                let limit = if unsigned {
                    u64::MAX >> (64 - bits)
                } else {
                    (1u64 << (bits - 1)) - 1 + negative as u64
                };
                if m > limit {
                    return None;
                }
                m
            } else {
                digits.iter().fold(0u64, |acc, &d| {
                    acc.wrapping_mul(10).wrapping_add((d - b'0') as u64)
                })
            };
            let v = if negative {
                magnitude.wrapping_neg()
            } else {
                magnitude
            };
            let shift = 64 - bits;
            Some(if unsigned {
                Value::UInt64(v << shift >> shift)
            } else {
                Value::Int64(((v << shift) as i64) >> shift)
            })
        }
        128 => {
            let m = digits.iter().fold(0u128, |acc, &d| {
                acc.wrapping_mul(10).wrapping_add((d - b'0') as u128)
            });
            let v = if negative { m.wrapping_neg() } else { m };
            Some(if unsigned {
                Value::from_u128(v)
            } else {
                Value::from_i128(v as i128)
            })
        }
        _ => {
            let ten = U256::from_u64(10);
            let m = digits.iter().fold(U256::ZERO, |acc, &d| {
                acc.wrapping_mul(ten)
                    .wrapping_add(U256::from_u64((d - b'0') as u64))
            });
            let v = if negative {
                U256::ZERO.wrapping_sub(m)
            } else {
                m
            };
            Some(if unsigned {
                Value::UInt256(Box::new(v))
            } else {
                Value::Int256(Box::new(v.as_i256()))
            })
        }
    }
}

/**
 * The length of the float at the start of `text` in the engine's syntax: a sign, then
 * `inf`, `infinity`, or `nan` in any case, or digits with an optional point and an
 * optional exponent (taken only with digits after it). 0 when no float starts there.
 */
fn float_len(text: &[u8]) -> usize {
    let digits_from = |pos: usize| {
        text[pos.min(text.len())..]
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .count()
    };
    let mut pos = matches!(text.first(), Some(b'+' | b'-')) as usize;
    let rest = &text[pos..];
    for word in [&b"infinity"[..], b"inf", b"nan"] {
        if rest.len() >= word.len() && rest[..word.len()].eq_ignore_ascii_case(word) {
            return pos + word.len();
        }
    }
    let integer = digits_from(pos);
    pos += integer;
    let mut fraction = 0;
    if text.get(pos) == Some(&b'.') {
        fraction = digits_from(pos + 1);
        pos += 1 + fraction;
    }
    if integer + fraction == 0 {
        return 0;
    }
    if matches!(text.get(pos), Some(b'e' | b'E')) {
        let sign = matches!(text.get(pos + 1), Some(b'+' | b'-')) as usize;
        let exponent = digits_from(pos + 1 + sign);
        if exponent > 0 {
            pos += 1 + sign + exponent;
        }
    }
    pos
}

/**
 * The `UUID` of `text`: 32 hex digits in either case, with dashes after the 8th, 12th,
 * 16th, and 20th or without any. The value is the digits read as one big-endian number.
 */
fn parse_uuid(text: &[u8]) -> Option<u128> {
    use uuid_simd::AsOut;
    let mut bytes = [0u8; 16];
    match text.len() {
        32 => uuid_simd::parse_simple(text, bytes.as_out()).ok()?,
        36 if text[8] == b'-' => uuid_simd::parse_hyphenated(text, bytes.as_out()).ok()?,
        // An undashed 36-digit integer retains its low 128 bits.
        36 if text[..4].iter().all(u8::is_ascii_hexdigit) => {
            uuid_simd::parse_simple(&text[4..], bytes.as_out()).ok()?
        }
        _ => return None,
    };
    Some(u128::from_be_bytes(bytes))
}

/** Read an unquoted SQL UUID, preserving the conversion error and its input detail. */
pub fn read_uuid(text: &[u8]) -> Result<u128> {
    parse_uuid(text).ok_or_else(|| uuid_error(text))
}

/** The value of the hex digit `b`, in either case. */
fn hex_digit(b: u8) -> Option<u8> {
    (b as char).to_digit(16).map(|d| d as u8)
}

/** The `IPv4` address of the whole `text`, a dotted quad, as a number (`1.2.3.4` is `0x01020304`). */
fn parse_ipv4(text: &[u8]) -> Option<u32> {
    read_ipv4(text, 0, None)
        .filter(|&(_, end)| end == text.len())
        .map(|(v, _)| v)
}

/**
 * Read a dotted quad from `text` at `pos`: each octet
 * one to four digits worth at most 255, the octets separated by `.`. With
 * `first_octet`, the first octet was already read and `pos` is past its dot.
 *
 * # Returns
 *
 * The address and the position after it.
 */
fn read_ipv4(text: &[u8], mut pos: usize, first_octet: Option<u32>) -> Option<(u32, usize)> {
    let mut address = first_octet.map_or(0, |o| o << 24);
    for octet in first_octet.is_some() as u32..4 {
        let start = pos;
        let mut value = 0u32;
        while pos < text.len() && text[pos].is_ascii_digit() && pos - start <= 3 {
            value = value * 10 + (text[pos] - b'0') as u32;
            pos += 1;
        }
        if pos == start || value > 255 {
            return None;
        }
        address |= value << (24 - 8 * octet);
        if octet < 3 {
            if text.get(pos) != Some(&b'.') {
                return None;
            }
            pos += 1;
        }
    }
    Some((address, pos))
}

/**
 * The `IPv6` address of the whole `text`: IPv6 text
 * it (`::` once, an IPv4 tail), or else a dotted quad as `::ffff:a.b.c.d`.
 */
fn parse_ipv6(text: &[u8]) -> Option<u128> {
    read_ipv6(text).or_else(|| parse_ipv4(text).map(|v4| 0xffff_u128 << 32 | v4 as u128))
}

/** The engine's `parseIPv6` over the whole of `text`. */
fn read_ipv6(text: &[u8]) -> Option<u128> {
    let len = text.len();
    if len == 0 {
        return None;
    }
    let mut dst = [0u8; 16];
    let (mut src, mut iter, mut groups) = (0usize, 0usize, 0usize);
    // Where in `dst` the run of zero groups (`::`) starts.
    let mut zeros: Option<usize> = None;
    let mut group_start = true;
    while src < len && groups < 8 {
        if text[src] == b':' {
            src += 1;
            if src == len {
                return None; // a trailing colon
            }
            if text[src] == b':' {
                if zeros.is_some() {
                    return None; // a second `::`
                }
                zeros = Some(iter);
                src += 1;
                group_start = true;
                continue;
            }
            if group_start {
                return None; // a leading colon (`:1`) or triple colon (`1:::2`)
            }
            group_start = true;
        }
        if text[src] == b'.' {
            // An IPv4 tail: the group just read was its first octet, in decimal.
            if (groups <= 1 && zeros.is_none()) || group_start {
                return None;
            }
            src += 1;
            if src == len {
                return None;
            }
            groups -= 1;
            iter -= 2;
            let mut first = 0u32;
            for &byte in &dst[iter..iter + 2] {
                let (high, low) = (byte >> 4, byte & 0x0f);
                if high > 9 || low > 9 {
                    return None;
                }
                first = first * 100 + (high * 10 + low) as u32;
            }
            if first > 255 {
                return None;
            }
            let (v4, end) = read_ipv4(text, src, Some(first))?;
            dst[iter..iter + 4].copy_from_slice(&v4.to_be_bytes());
            iter += 4;
            groups += 2;
            src = end;
            break;
        }
        if !group_start {
            break;
        }
        group_start = false;
        let (mut value, mut digits) = (0u16, 0);
        while src < len && digits < 4 {
            let Some(d) = hex_digit(text[src]) else { break };
            value = value << 4 | d as u16;
            src += 1;
            digits += 1;
        }
        if digits == 0 {
            break;
        }
        dst[iter..iter + 2].copy_from_slice(&value.to_be_bytes());
        iter += 2;
        groups += 1;
    }
    // `::` must compress at least one zero group, so 8 explicit groups plus `::` is invalid.
    if (groups < 8 && zeros.is_none()) || (groups >= 8 && zeros.is_some()) {
        return None;
    }
    if let Some(z) = zeros {
        let moved = iter - z;
        dst.copy_within(z..iter, 16 - moved);
        dst[z..16 - moved].fill(0);
    }
    (src == len).then(|| u128::from_be_bytes(dst))
}

/** The members of `Geometry`, in discriminator order. */
fn geometry_members() -> [DataType; 7] {
    GeoKind::GEOMETRY_MEMBERS.map(DataType::Geo)
}

/** The element of an array-shaped geo domain: `Point` for `Ring`, `Ring` for `Polygon`, .... */
fn geo_element(kind: GeoKind) -> GeoKind {
    match kind {
        GeoKind::Ring | GeoKind::LineString | GeoKind::MultiPoint => GeoKind::Point,
        GeoKind::MultiLineString => GeoKind::LineString,
        GeoKind::Polygon => GeoKind::Ring,
        GeoKind::MultiPolygon => GeoKind::Polygon,
        GeoKind::Point | GeoKind::Geometry => {
            unreachable!("{} is not an array domain", kind.name())
        }
    }
}

/**
 * The indexes of `members` in the order the engine tries them on text
 * (`SerializationVariant::getVariantsDeserializeTextOrder`): by [`text_priority`],
 * highest first, ties in member order.
 *
 * # Returns
 *
 * The order in the first `members.len()` slots of the array, and that length.
 */
pub(crate) fn text_read_order(members: &[DataType]) -> ([u8; MAX_VARIANT_MEMBERS], usize) {
    let n = members.len().min(MAX_VARIANT_MEMBERS);
    let mut keys = [(0u32, 0u32, 0u32); MAX_VARIANT_MEMBERS];
    let mut order = [0u8; MAX_VARIANT_MEMBERS];
    for i in 0..n {
        keys[i] = text_priority(&members[i], 0, 0);
        order[i] = i as u8;
    }
    // A stable insertion sort: n is small, and the arrays stay on the stack.
    for i in 1..n {
        let mut j = i;
        while j > 0 && keys[order[j - 1] as usize] < keys[order[j] as usize] {
            order.swap(j - 1, j);
            j -= 1;
        }
    }
    (order, n)
}

/**
 * The text parsing priority of a `Variant` member:
 * the depth of its `Array`/`Tuple`/`Map` nesting, the sum of its families' priorities,
 * and the depth of its `Nullable`/`LowCardinality` wrappers. Deeper composites come
 * first, so `[1]` is tried as an `Array(Int64)` before a `String`.
 */
fn text_priority(ty: &DataType, depth: u32, wrappers: u32) -> (u32, u32, u32) {
    let array = |element: &DataType| {
        let (d, p, w) = text_priority(element, depth + 1, wrappers);
        (d, p + ARRAY_PRIORITY, w)
    };
    let tuple = |elements: &mut dyn Iterator<Item = &DataType>| {
        let (mut d, mut p, mut w) = (0, TUPLE_PRIORITY, 0);
        for element in elements {
            let (ed, ep, ew) = text_priority(element, depth + 1, wrappers);
            (d, p, w) = (d.max(ed), p + ep, w.max(ew));
        }
        (d, p, w)
    };
    let variant = |members: &mut dyn Iterator<Item = &DataType>| {
        members
            .map(|m| text_priority(m, depth, wrappers))
            .fold((0, 0, 0), |a, b| (a.0.max(b.0), a.1.max(b.1), a.2.max(b.2)))
    };
    match ty {
        DataType::Nullable(inner) | DataType::LowCardinality(inner) => {
            text_priority(inner, depth, wrappers + 1)
        }
        DataType::SimpleAggregateFunction(sig) => text_priority(&sig.args[0], depth, wrappers),
        DataType::Array(element) => array(element),
        DataType::Nested(def) => {
            let (d, p, w) = tuple(&mut def.elements.iter());
            // The tuple is one level deeper than the array holding it.
            let (d, p, w) = if def.elements.is_empty() {
                (0, p, w)
            } else {
                (d + 1, p, w)
            };
            (d, p + ARRAY_PRIORITY, w)
        }
        DataType::Tuple(def) => tuple(&mut def.elements.iter()),
        DataType::Map(def) => {
            let (kd, kp, kw) = text_priority(&def.key, depth + 1, wrappers);
            let (vd, vp, vw) = text_priority(&def.value, depth + 1, wrappers);
            (kd.max(vd), kp + vp + MAP_PRIORITY, kw.max(vw))
        }
        DataType::Variant(def) => variant(&mut def.members.iter()),
        DataType::Geo(GeoKind::Point) => tuple(&mut [DataType::Float64, DataType::Float64].iter()),
        DataType::Geo(GeoKind::Geometry) => variant(&mut geometry_members().iter()),
        DataType::Geo(kind) => array(&DataType::Geo(geo_element(*kind))),
        DataType::Bool => (depth, family_priority(&DataType::Int8) + 1, wrappers),
        _ => (depth, family_priority(ty), wrappers),
    }
}

const ARRAY_PRIORITY: u32 = 34;
const TUPLE_PRIORITY: u32 = 33;
const MAP_PRIORITY: u32 = 32;

/**
 * The priority of a family in the engine's text-deserialization list: composites
 * first, then enums, the string-only scalars, integers from the narrowest, decimals,
 * floats, dates, and strings last, since almost any text is a string. Families not in
 * the list (`Time`, `Interval`, `BFloat16`, ...) have 0.
 */
fn family_priority(ty: &DataType) -> u32 {
    match ty {
        DataType::Array(_) => ARRAY_PRIORITY,
        DataType::Tuple(_) => TUPLE_PRIORITY,
        DataType::Map(_) => MAP_PRIORITY,
        DataType::AggregateFunction(_) => 31,
        DataType::Enum8(_) => 30,
        DataType::Enum16(_) => 29,
        DataType::Uuid => 28,
        DataType::IPv4 => 27,
        DataType::IPv6 => 26,
        DataType::Int8 => 25,
        DataType::UInt8 => 24,
        DataType::Int16 => 23,
        DataType::UInt16 => 22,
        DataType::Int32 => 21,
        DataType::UInt32 => 20,
        DataType::Int64 => 19,
        DataType::UInt64 => 18,
        DataType::Int128 => 17,
        DataType::UInt128 => 16,
        DataType::Int256 => 15,
        DataType::UInt256 => 14,
        DataType::Decimal { precision, .. } => match DecimalWidth::of_precision(*precision) {
            DecimalWidth::W32 => 13,
            DecimalWidth::W64 => 12,
            DecimalWidth::W128 => 11,
            DecimalWidth::W256 => 10,
        },
        DataType::Float16 => 9,
        DataType::Float32 => 8,
        DataType::Float64 => 7,
        DataType::Date => 6,
        DataType::Date32 => 5,
        DataType::DateTime(_) => 4,
        DataType::DateTime64(..) => 3,
        DataType::FixedString(_) => 2,
        DataType::String => 1,
        _ => 0,
    }
}

/** The `CANNOT_PARSE_TEXT` error for `text` that is no value of `ty`. */
fn bad(text: &[u8], ty: &DataType) -> Error {
    cannot_parse(text, &ty.to_string())
}

/**
 * The error for `text` that is no float of `type_name`: `CANNOT_PARSE_NUMBER` when no
 * number begins it (`'x'`, `' 1'`, `''`), `CANNOT_PARSE_TEXT` when one is followed by
 * more text (`'1.5x'`), as the engine reports them.
 */
fn float_error(text: &[u8], type_name: &str) -> Error {
    let code = if float_len(text) == 0 {
        ErrorCode::CannotParseNumber
    } else {
        ErrorCode::CannotParseText
    };
    parse_error(code, text, type_name)
}

/**
 * The error for `text` that is no `UUID`: `CANNOT_PARSE_TEXT` when a UUID (with or
 * without dashes) is followed by more text, `CANNOT_PARSE_UUID` otherwise.
 */
fn uuid_error(text: &[u8]) -> Error {
    let prefix = [36, 32]
        .iter()
        .any(|&n| text.len() > n && parse_uuid(&text[..n]).is_some());
    parse_error(
        if prefix {
            ErrorCode::CannotParseText
        } else {
            ErrorCode::CannotParseUuid
        },
        text,
        "UUID",
    )
}

/** The `INCORRECT_DATA` error for `text` that no member of the `Variant` `ty` reads. */
fn no_variant(text: &[u8], ty: &DataType) -> Error {
    parse_error(ErrorCode::IncorrectData, text, &ty.to_string())
}

/** The `UNSUPPORTED_FEATURE` error for reading `what`. */
fn unsupported(what: &str) -> Error {
    Error::new(
        ErrorCode::UnsupportedFeature,
        format!("Reading {what} from text is not supported yet"),
    )
}

/** A position in a text being read in the quoted grammar. */
struct Reader<'a> {
    text: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(text: &'a [u8]) -> Reader<'a> {
        Reader { text, pos: 0 }
    }

    fn peek(&self) -> Option<u8> {
        self.text.get(self.pos).copied()
    }

    fn rest(&self) -> &'a [u8] {
        &self.text[self.pos..]
    }

    fn at_end(&self) -> bool {
        self.pos == self.text.len()
    }

    /** Skip ASCII whitespace: space, `\t`, `\n`, `\v`, `\f`, `\r`. */
    fn skip_whitespace(&mut self) {
        while matches!(
            self.peek(),
            Some(b' ' | b'\t' | b'\n' | b'\x0B' | b'\x0C' | b'\r')
        ) {
            self.pos += 1;
        }
    }

    /** Take `byte` if it is next. */
    fn eat(&mut self, byte: u8) -> bool {
        let found = self.peek() == Some(byte);
        self.pos += found as usize;
        found
    }

    /** Take `word` (lowercase ASCII) if it is next, in any case. */
    fn eat_ignore_case(&mut self, word: &[u8]) -> bool {
        let rest = self.rest();
        let found = rest.len() >= word.len() && rest[..word.len()].eq_ignore_ascii_case(word);
        if found {
            self.pos += word.len();
        }
        found
    }

    /** Take `byte`, which must be next; the error `code` when it is not. */
    fn expect(&mut self, byte: u8, code: ErrorCode) -> Result<()> {
        if self.eat(byte) {
            Ok(())
        } else {
            Err(self.expected(code, format_args!("'{}'", byte as char)))
        }
    }

    /**
     * The error `code` for finding something other than `what` here; the caller picks
     * the code from what it was reading (see [`read_text`]).
     */
    fn expected(&self, code: ErrorCode, what: impl Display) -> Error {
        let found = if self.at_end() {
            "the end of the text".to_string()
        } else {
            quote(&self.rest()[..self.rest().len().min(10)])
        };
        Error::new(
            code,
            format!("expected {what} at offset {}, found {found}", self.pos),
        )
    }

    /**
     * Read a single-quoted string with the engine's escapes: `''` and `\'` for a quote,
     * `\a \b \e \f \n \r \t \v \0`, `\xHH` for any byte, `\N` for nothing, and a
     * backslash kept before any other byte that is not `\ ' " ` / =` or a control byte
     * (`'100\%'` is `100\%`).
     *
     * # Errors
     *
     * `CANNOT_PARSE_QUOTED_STRING` when no quote is next, the string does not end, or
     * `\x` is not followed by two hex digits.
     */
    fn quoted_string(&mut self) -> Result<Vec<u8>> {
        const CODE: ErrorCode = ErrorCode::CannotParseQuotedString;
        if !self.eat(b'\'') {
            return Err(self.expected(CODE, "a quoted string"));
        }
        let mut out = Vec::new();
        loop {
            let rest = self.rest();
            let Some(i) = rest.iter().position(|&b| b == b'\'' || b == b'\\') else {
                return Err(self.unterminated(CODE));
            };
            out.extend_from_slice(&rest[..i]);
            self.pos += i + 1;
            if rest[i] == b'\'' {
                if self.eat(b'\'') {
                    out.push(b'\'');
                    continue;
                }
                return Ok(out);
            }
            let Some(c) = self.peek() else {
                return Err(self.unterminated(CODE));
            };
            match c {
                b'x' => {
                    let byte = self
                        .text
                        .get(self.pos + 1..self.pos + 3)
                        .and_then(|h| Some(hex_digit(h[0])? << 4 | hex_digit(h[1])?))
                        .ok_or_else(|| self.expected(CODE, "two hex digits after \\x"))?;
                    out.push(byte);
                    self.pos += 3;
                }
                b'N' => self.pos += 1,
                _ => {
                    let decoded = match c {
                        b'a' => 0x07,
                        b'b' => 0x08,
                        b'e' => 0x1B,
                        b'f' => 0x0C,
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        b'v' => 0x0B,
                        b'0' => 0,
                        c => c,
                    };
                    if !matches!(decoded, b'\\' | b'\'' | b'"' | b'`' | b'/' | b'=')
                        && decoded > 0x1F
                    {
                        out.push(b'\\');
                    }
                    out.push(decoded);
                    self.pos += 1;
                }
            }
        }
    }

    /**
     * Read a single-quoted text without escapes: the bytes up to the next quote. A
     * missing quote is `CANNOT_PARSE_INPUT_ASSERTION_FAILED`.
     */
    fn raw_quoted(&mut self) -> Result<&'a [u8]> {
        const CODE: ErrorCode = ErrorCode::CannotParseInputAssertionFailed;
        if !self.eat(b'\'') {
            return Err(self.expected(CODE, "a quoted value"));
        }
        let rest = self.rest();
        let end = rest
            .iter()
            .position(|&b| b == b'\'')
            .ok_or_else(|| self.unterminated(CODE))?;
        self.pos += end + 1;
        Ok(&rest[..end])
    }

    /**
     * Read a bare Unix timestamp as a decimal at `scale`; it needs at least one digit.
     */
    fn timestamp(&mut self, scale: u8) -> Result<I256> {
        let read = read_decimal_prefix(self.rest(), 38, scale, false)?;
        if !read.has_digits {
            return Err(self.expected(ErrorCode::CannotParseDatetime, "a Unix timestamp"));
        }
        self.pos += read.len;
        Ok(read.unscaled)
    }

    /**
     * Take the next value of the quoted grammar without reading it for a `Variant`: a quoted string (escapes skipped), a
     * bracketed `[...]`, `(...)`, or `{...}` (quoted strings inside skipped), `NULL`,
     * `NaN`, `true`, or `false` in any case, or a number (possibly empty). A field that
     * does not end is `INCORRECT_DATA`, as no member can read it.
     */
    fn quoted_field(&mut self) -> Result<&'a [u8]> {
        const CODE: ErrorCode = ErrorCode::IncorrectData;
        let start = self.pos;
        match self.peek() {
            None => return Err(self.expected(CODE, "a value")),
            Some(b'\'') => self.skip_quoted_string()?,
            Some(b'[') => self.skip_brackets(b'[', b']')?,
            Some(b'(') => self.skip_brackets(b'(', b')')?,
            Some(b'{') => self.skip_brackets(b'{', b'}')?,
            Some(b'n' | b'N') => {
                if !self.eat_ignore_case(b"null") && !self.eat_ignore_case(b"nan") {
                    return Err(self.expected(CODE, "NULL or NaN"));
                }
            }
            Some(b't' | b'T') => {
                if !self.eat_ignore_case(b"true") {
                    return Err(self.expected(CODE, "true"));
                }
            }
            Some(b'f' | b'F') => {
                if !self.eat_ignore_case(b"false") {
                    return Err(self.expected(CODE, "false"));
                }
            }
            Some(_) => self.pos += float_len(self.rest()),
        }
        Ok(&self.text[start..self.pos])
    }

    /** Skip a quoted string from its opening quote: a backslash skips the byte after it, and the next quote ends it. */
    fn skip_quoted_string(&mut self) -> Result<()> {
        self.pos += 1;
        loop {
            let i = self
                .rest()
                .iter()
                .position(|&b| b == b'\'' || b == b'\\')
                .ok_or_else(|| self.unterminated(ErrorCode::IncorrectData))?;
            self.pos += i;
            if self.text[self.pos] == b'\'' {
                self.pos += 1;
                return Ok(());
            }
            self.pos += 2;
            if self.pos > self.text.len() {
                self.pos = self.text.len();
                return Err(self.unterminated(ErrorCode::IncorrectData));
            }
        }
    }

    /** Skip balanced `open` ... `close` brackets from the opening one, quoted strings inside skipped. */
    fn skip_brackets(&mut self, open: u8, close: u8) -> Result<()> {
        self.pos += 1;
        let mut depth = 1usize;
        while depth > 0 {
            let i = self
                .rest()
                .iter()
                .position(|&b| b == b'\'' || b == open || b == close)
                .ok_or_else(|| {
                    self.expected(
                        ErrorCode::IncorrectData,
                        format_args!("'{}'", close as char),
                    )
                })?;
            self.pos += i;
            match self.text[self.pos] {
                b'\'' => self.skip_quoted_string()?,
                b if b == open => {
                    depth += 1;
                    self.pos += 1;
                }
                _ => {
                    depth -= 1;
                    self.pos += 1;
                }
            }
        }
        Ok(())
    }

    /** The error `code` for a quoted text that does not end. */
    fn unterminated(&self, code: ErrorCode) -> Error {
        Error::new(code, "unterminated quoted string")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ty(name: &str) -> DataType {
        DataType::from_name(name).unwrap()
    }

    /** The text of `CAST(text AS name)`, or the error code. */
    fn cast(name: &str, text: &str) -> std::result::Result<String, ErrorCode> {
        let t = ty(name);
        read_text(&t, text.as_bytes())
            .map(|v| plain(&t, &v))
            .map_err(|e| e.error_code())
    }

    fn or_null(name: &str, text: &str) -> Option<String> {
        let t = ty(name);
        read_text_or_null(&t, text.as_bytes())
            .unwrap()
            .map(|v| plain(&t, &v))
    }

    fn plain(t: &DataType, v: &Value) -> String {
        let mut out = Vec::new();
        crate::write_text(t, v, crate::TextStyle::Plain, &mut out);
        String::from_utf8(out).unwrap()
    }

    fn ok(s: &str) -> std::result::Result<String, ErrorCode> {
        Ok(s.to_string())
    }

    use ErrorCode::{
        AttemptToReadAfterEof as EOF, CannotParseBool as BOOL, CannotParseDate as DATE,
        CannotParseDatetime as DATETIME, CannotParseInputAssertionFailed as EXPECTED,
        CannotParseIpv4 as IPV4, CannotParseIpv6 as IPV6, CannotParseNumber as NUMBER,
        CannotParseQuotedString as QUOTED, CannotParseText as PARSE, CannotParseUuid as UUID,
        CannotReadArrayFromText as ARRAY, DecimalOverflow, IncorrectData, TooLargeStringSize,
        UnexpectedDataAfterParsedValue as AFTER, UnknownElementOfEnum,
    };

    // Every expected error code below is for the same CAST.

    #[test]
    fn integers_wrap_when_cast_and_fit_otherwise() {
        assert_eq!(cast("UInt64", "+1"), ok("1"));
        assert_eq!(cast("UInt64", "01"), ok("1"));
        assert_eq!(cast("UInt64", "18446744073709551616"), ok("0"));
        assert_eq!(cast("UInt8", "99999999999999999999999"), ok("255"));
        assert_eq!(cast("UInt8", "256"), ok("0"));
        assert_eq!(
            cast("Int64", "9223372036854775808"),
            ok("-9223372036854775808")
        );
        assert_eq!(
            cast("Int64", "-9223372036854775809"),
            ok("9223372036854775807")
        );
        assert_eq!(cast("Int8", "-128"), ok("-128"));
        assert_eq!(
            cast("UInt128", "340282366920938463463374607431768211456"),
            ok("0")
        );
        assert_eq!(cast("Int256", "-5"), ok("-5"));
        for (bad, code) in [
            ("-1", NUMBER),
            ("-0", NUMBER),
            (" 1", PARSE),
            ("1 ", PARSE),
            ("0x10", PARSE),
            ("1.5", PARSE),
            ("1e3", PARSE),
            ("", EOF),
            ("+", NUMBER),
            ("+-1", NUMBER),
            ("--1", NUMBER),
            ("1+", PARSE),
        ] {
            assert_eq!(cast("UInt64", bad), Err(code), "{bad:?}");
        }
        assert_eq!(or_null("UInt8", "300"), None);
        assert_eq!(or_null("UInt8", "255"), Some("255".into()));
        assert_eq!(or_null("Int8", "-128"), Some("-128".into()));
        assert_eq!(or_null("Int8", "128"), None);
        assert_eq!(
            or_null("Int128", "170141183460469231731687303715884105728"),
            Some("-170141183460469231731687303715884105728".into())
        );
        assert_eq!(cast("IntervalDay", "-5"), ok("-5"));
        assert_eq!(cast("IntervalDay", "5 day"), Err(PARSE));
    }

    #[test]
    fn bools_floats_and_decimals() {
        for (text, value) in [
            ("true", "true"),
            ("TRUE", "true"),
            ("yes", "true"),
            ("Enabled", "true"),
            ("0", "false"),
            ("n", "false"),
        ] {
            assert_eq!(cast("Bool", text), ok(value), "{text}");
        }
        for bad in ["2", "", "01", "-1", "true ", "tru"] {
            assert_eq!(cast("Bool", bad), Err(BOOL), "{bad:?}");
        }
        assert_eq!(cast("Float64", "5."), ok("5"));
        assert_eq!(cast("Float64", "-Infinity"), ok("-inf"));
        assert_eq!(cast("Float64", "1e"), Err(PARSE));
        assert_eq!(cast("BFloat16", "1.005859375"), ok("1"));
        assert_eq!(cast("BFloat16", "3.4e38"), ok("3.3895314e38"));
        assert_eq!(cast("Decimal(5, 2)", "1234567.89"), ok("1234567.89"));
        assert_eq!(cast("Decimal(9, 2)", "1.555"), ok("1.55"));
        assert_eq!(cast("Decimal(9, 2)", "1x"), Err(PARSE));
        assert_eq!(cast("Decimal(9, 2)", "1e99999999999"), Err(NUMBER));
        assert_eq!(cast("Float64", "x"), Err(NUMBER));
        assert_eq!(cast("Float64", "1.5x"), Err(PARSE));
        assert_eq!(or_null("Decimal(9, 2)", "1.2.3"), Some("1.23".into()));
    }

    #[test]
    fn strings_and_scalars() {
        assert_eq!(cast("FixedString(3)", "ab"), ok("ab\0"));
        assert_eq!(cast("FixedString(2)", "abc"), Err(TooLargeStringSize));
        assert_eq!(
            cast("UUID", "61F0C404-5CB3-11E7-907B-A6006AD3DBA0"),
            ok("61f0c404-5cb3-11e7-907b-a6006ad3dba0")
        );
        assert_eq!(
            cast("UUID", "61f0c4045cb311e7907ba6006ad3dba0"),
            ok("61f0c404-5cb3-11e7-907b-a6006ad3dba0")
        );
        for bad in [
            "{61f0c404-5cb3-11e7-907b-a6006ad3dba0}",
            "61f0c404",
            "",
            "61f0c404-5cb3-11e7-907b-a6006ad3dbag",
        ] {
            assert_eq!(cast("UUID", bad), Err(UUID), "{bad:?}");
        }
        assert_eq!(
            cast("UUID", "00000000-0000-0000-0000-000000000000x"),
            Err(PARSE)
        );
        for (text, value) in [
            ("1.2.3.4", "1.2.3.4"),
            ("001.002.003.004", "1.2.3.4"),
            ("0001.2.3.4", "1.2.3.4"),
        ] {
            assert_eq!(cast("IPv4", text), ok(value));
        }
        for bad in ["1.2.3.256", "1.2.3", "1.2.3.4.", "", " 1.2.3.4", "16909060"] {
            assert_eq!(cast("IPv4", bad), Err(IPV4), "{bad:?}");
        }
        for (text, value) in [
            ("1.2.3.4", "::ffff:1.2.3.4"),
            ("01.2.3.4", "::ffff:1.2.3.4"),
            ("::1", "::1"),
            ("1::", "1::"),
            ("::ffff:1.2.3.4", "::ffff:1.2.3.4"),
            ("1:2:3:4:5:6:1.2.3.4", "1:2:3:4:5:6:102:304"),
            ("1:2:3:4:5:6:7:8", "1:2:3:4:5:6:7:8"),
            ("0::", "::"),
            ("::0.0.0.0", "::"),
            ("2001:DB8::1", "2001:db8::1"),
        ] {
            assert_eq!(cast("IPv6", text), ok(value), "{text}");
        }
        for bad in [
            ":1",
            "::1:",
            ":::1",
            "1:::2",
            "1:2:::3",
            "12345::",
            "1::2::3",
            "1:2:3:4:5:6:7:8:9",
            "::1:2:3:4:5:6:7:8",
            "1::2:3:4:5:6:7:8",
            "1:2:3:4:5:6::1.2.3.4",
            "::1:2:3:4:5:6:7.2.3.4",
            "g::",
            "[::1]",
            "",
        ] {
            assert_eq!(cast("IPv6", bad), Err(IPV6), "{bad:?}");
        }
        // Boundary valid compressed forms (exactly 1 zero group compressed by `::`).
        assert_eq!(cast("IPv6", "1:2:3:4:5:6:7::"), ok("1:2:3:4:5:6:7:0"));
        assert_eq!(cast("IPv6", "::1:2:3:4:5:6:7"), ok("0:1:2:3:4:5:6:7"));
        assert_eq!(
            cast("IPv6", "1:2:3:4:5::1.2.3.4"),
            ok("1:2:3:4:5:0:102:304")
        );
        let e = "Enum8('a' = 1, 'b' = 2)";
        assert_eq!(cast(e, "b"), ok("b"));
        assert_eq!(cast(e, "2"), ok("b"));
        assert_eq!(cast(e, "+1"), ok("a"));
        assert_eq!(cast(e, "01"), ok("a"));
        assert_eq!(cast(e, "3"), Err(UnknownElementOfEnum));
        assert_eq!(cast(e, " a"), Err(UnknownElementOfEnum));
        assert_eq!(cast("Nothing", "a"), Err(ErrorCode::CannotConvertType));
        assert_eq!(cast("Nullable(String)", "NULL"), ok("NULL"));
        assert_eq!(or_null("Nullable(Int32)", "NULL"), None);
        assert_eq!(cast("Dynamic", "1"), ok("1"));
        assert_eq!(
            read_text(&ty("Dynamic"), b"1").unwrap(),
            Value::Dynamic(Box::new((DataType::String, Value::string("1"))))
        );
    }

    #[test]
    fn dates_and_times() {
        assert_eq!(cast("Date", "2024-01-05 10:20:30"), ok("2024-01-05"));
        assert_eq!(cast("Date32", "2024-01-05"), ok("2024-01-05"));
        assert_eq!(
            or_null("Date", "2024-01-01 10:00:00"),
            Some("2024-01-01".into())
        );
        // Bool, Enum, and Interval have no NULL-making reader in the engine.
        for (name, text, code) in [
            ("Bool", "2", BOOL),
            ("Nullable(Bool)", "x", BOOL),
            ("Enum8('a' = 1)", "x", UnknownElementOfEnum),
            ("IntervalDay", "x", PARSE),
        ] {
            assert_eq!(
                read_text_or_null(&ty(name), text.as_bytes()).map_err(|e| e.error_code()),
                Err(code),
                "{name}"
            );
        }
        assert_eq!(or_null("Bool", "yes"), Some("true".into()));
        assert_eq!(or_null("IntervalDay", "-5"), Some("-5".into()));
        assert_eq!(
            cast("DateTime('UTC')", "2024-01-05T10:00:00Z"),
            ok("2024-01-05 10:00:00")
        );
        assert_eq!(
            cast("DateTime64(3, 'UTC')", "2024-01-05 10:00:00.5"),
            ok("2024-01-05 10:00:00.500")
        );
        assert_eq!(cast("Time", "1:02"), ok("00:01:02"));
        assert_eq!(cast("Time64(3)", "01:02:03.5"), ok("01:02:03.500"));
    }

    #[test]
    fn arrays_follow_reference() {
        let a = "Array(Int32)";
        for (text, value) in [
            ("[]", "[]"),
            ("[ ]", "[]"),
            ("[ 1 , 2 ]", "[1,2]"),
            ("[1, 2,]", "[1,2]"),
            ("[1,]", "[1]"),
            ("[,]", "[0]"),
            ("[-]", "[0]"),
            ("[1,,2]", "[1,0,2]"),
            ("[-0]", "[0]"),
            ("[2147483648]", "[-2147483648]"),
            ("[NULL, null]", "[0,0]"),
        ] {
            assert_eq!(cast(a, text), ok(value), "{text}");
        }
        for bad in ["[+1]", "[01]", "['1']", " [1]", "[1.5]", "", "1", "[1 2]"] {
            assert_eq!(cast(a, bad), Err(ARRAY), "{bad:?}");
        }
        assert_eq!(cast(a, "[1"), Err(EXPECTED));
        assert_eq!(cast(a, "[1] "), Err(AFTER));
        assert_eq!(cast("Array(UInt8)", "[256]"), ok("[0]"));
        assert_eq!(cast("Array(UInt8)", "[-1]"), Err(ARRAY));
        assert_eq!(
            cast("Array(Nullable(UInt8))", "[300, NULL]"),
            ok("[44,NULL]")
        );
        assert_eq!(
            cast("Array(String)", "['a\\'b', 'c''d', NULL, '\\x41\\N\\%']"),
            ok("['a\\'b','c\\'d','','A\\\\%']")
        );
        assert_eq!(
            cast("Array(Nullable(String))", "['NULL', NULL]"),
            ok("['NULL',NULL]")
        );
        assert_eq!(cast("Array(FixedString(2))", "['a']"), ok("['a\\0']"));
        assert_eq!(
            cast("Array(FixedString(2))", "['abc']"),
            Err(TooLargeStringSize)
        );
        assert_eq!(
            cast("Array(Array(Int8))", "[[1], [], NULL]"),
            ok("[[1],[],[]]")
        );
    }

    #[test]
    fn scalars_inside_arrays() {
        assert_eq!(
            cast("Array(Float64)", "[+.5, -inf, infinity, NaN, 1e5]"),
            ok("[0.5,-inf,inf,nan,100000]")
        );
        for (bad, code) in [
            ("[,]", NUMBER),
            ("[-]", NUMBER),
            ("[.]", NUMBER),
            ("[1e]", ARRAY),
            ("[0x10]", ARRAY),
            ("[1.5.5]", ARRAY),
        ] {
            assert_eq!(cast("Array(Float64)", bad), Err(code), "{bad:?}");
        }
        assert_eq!(
            cast("Array(Decimal(5, 2))", "[1.555, 1e2, 1e, ., -, 1.2.3]"),
            ok("[1.55,100,1,0,0,1.23]")
        );
        assert_eq!(
            cast("Array(Decimal(5, 2))", "[1234.5]"),
            Err(DecimalOverflow)
        );
        assert_eq!(cast("Array(Decimal(5, 2))", "['1.5']"), Err(ARRAY));
        assert_eq!(
            cast("Array(Bool)", "[TRUE, 'yes', 'Y', '1', 0]"),
            ok("[true,true,true,true,false]")
        );
        for (bad, code) in [
            ("[yes]", BOOL),
            ("[t]", EXPECTED),
            ("[2]", BOOL),
            ("[,]", BOOL),
            ("[01]", ARRAY),
        ] {
            assert_eq!(cast("Array(Bool)", bad), Err(code), "{bad:?}");
        }
        assert_eq!(
            cast(
                "Array(Date)",
                "['2024-01-01', '20240101', '2024-1-1', '2024-13-01']"
            ),
            ok("['2024-01-01','2024-01-01','2024-01-01','1970-01-01']")
        );
        for (bad, code) in [
            ("['2024-01-01 00:00:00']", EXPECTED),
            ("[19000]", EXPECTED),
            ("['\\x32024-01-01']", DATE),
        ] {
            assert_eq!(cast("Array(Date)", bad), Err(code), "{bad:?}");
        }
        let dt = "Array(DateTime('UTC'))";
        assert_eq!(
            cast(
                dt,
                "['2024-01-05T10:00:00Z', '1704448800', 1704448800, 01704448800, 1.7e9, -5, 99999999999, 1e]"
            ),
            ok(
                "['2024-01-05 10:00:00','2024-01-05 10:00:00','2024-01-05 10:00:00','2024-01-05 10:00:00','2023-11-14 22:13:20','1970-01-01 00:00:00','2106-02-07 06:28:15','1970-01-01 00:00:01']"
            )
        );
        assert_eq!(cast(dt, "[.]"), Err(DATETIME));
        let dt64 = "Array(DateTime64(3, 'UTC'))";
        assert_eq!(
            cast(dt64, "[1704448800.5, '1704448800.5', 1.7e9, -5, 1.23456]"),
            ok(
                "['2024-01-05 10:00:00.500','2024-01-05 10:00:00.500','2023-11-14 22:13:20.000','1969-12-31 23:59:55.000','1970-01-01 00:00:01.234']"
            )
        );
        assert_eq!(cast(dt64, "[99999999999999999]"), Err(DecimalOverflow));
        assert_eq!(
            cast("Array(Time)", "[1, 4000000, '1:02', 01]"),
            ok("['00:00:01','999:59:59','00:01:02','00:00:01']")
        );
        assert_eq!(cast("Array(Time)", "[1.5]"), Err(ARRAY));
        assert_eq!(cast("Array(Time)", "['10:00:00x']"), Err(EXPECTED));
        assert_eq!(
            cast("Array(Time64(3))", "[1, '1.5', -1]"),
            ok("['00:00:00.001','00:00:01.500','-00:00:00.001']")
        );
        let e = "Array(Enum8('a' = 1, 'b' = 2))";
        assert_eq!(cast(e, "['a', 'b', '1']"), ok("['a','b','a']"));
        assert_eq!(cast(e, "[1]"), Err(QUOTED));
        assert_eq!(
            cast("Array(UUID)", "['61f0c404-5cb3-11e7-907b-a6006ad3dba0']"),
            ok("['61f0c404-5cb3-11e7-907b-a6006ad3dba0']")
        );
        assert_eq!(
            cast("Array(IPv6)", "['1.2.3.4', '::1']"),
            ok("['::ffff:1.2.3.4','::1']")
        );
    }

    #[test]
    fn tuples_maps_and_domains() {
        let t = "Tuple(Int32, String)";
        assert_eq!(cast(t, "( 1 , 'a' )"), ok("(1,'a')"));
        assert_eq!(cast(t, "(NULL, NULL)"), ok("(0,'')"));
        for bad in ["(1, 'a',)", "(1)", "(1, 'a', 2)", "1, 'a'", "(1 'a')"] {
            assert_eq!(cast(t, bad), Err(EXPECTED), "{bad:?}");
        }
        assert_eq!(cast("Tuple(Int32)", "(1,)"), ok("(1)"));
        assert_eq!(
            cast("Tuple(a Int32, b Nullable(String))", "(1, NULL)"),
            ok("(1,NULL)")
        );
        let m = "Map(String, Array(UInt8))";
        assert_eq!(
            cast(m, "{'a': [1, 2], 'b':[] , }"),
            ok("{'a':[1,2],'b':[]}")
        );
        assert_eq!(cast(m, "{}"), ok("{}"));
        assert_eq!(cast(m, "{'a' [1]}"), Err(EXPECTED));
        assert_eq!(cast(m, "{'a': [1]]"), Err(ErrorCode::CannotReadMapFromText));
        assert_eq!(
            cast("Array(Map(String, UInt8))", "[{'a':1}, {}]"),
            ok("[{'a':1},{}]")
        );
        assert_eq!(cast("QBit(Float32, 3)", "[1, 2, 3]"), ok("[1,2,3]"));
        assert_eq!(cast("QBit(Float32, 3)", "[1, 2]"), Err(EXPECTED));
        assert_eq!(cast("Point", "(1.5, 2)"), ok("(1.5,2)"));
        assert_eq!(cast("Ring", "[(0, 0), (1, 0)]"), ok("[(0,0),(1,0)]"));
        assert_eq!(cast("Polygon", "[[(0, 0)], []]"), ok("[[(0,0)],[]]"));
        assert_eq!(cast("SimpleAggregateFunction(sum, UInt64)", "7"), ok("7"));
        assert_eq!(
            read_text(&ty("Array(Dynamic)"), b"[1]")
                .unwrap_err()
                .error_code(),
            ErrorCode::UnsupportedFeature
        );
        assert_eq!(
            cast("JSON", r#"{"a": {"b": [1, 2]}}"#),
            ok(r#"{"a":{"b":[1,2]}}"#)
        );
        assert_eq!(cast("Array(JSON)", r#"['{"a":1}']"#), ok(r#"['{"a":1}']"#));
        assert_eq!(cast("Array(JSON)", r#"[{"a":1}]"#), Err(QUOTED));
        assert_eq!(
            read_text_or_null(&ty("Nullable(JSON)"), b"x")
                .unwrap_err()
                .error_code(),
            ErrorCode::IncorrectData
        );
    }

    /** The member a `Variant` reads `text` as, and the value's text; or the error code. */
    fn variant(name: &str, text: &str) -> std::result::Result<String, ErrorCode> {
        let t = ty(name);
        let DataType::Variant(def) = &t else {
            unreachable!()
        };
        match read_text(&t, text.as_bytes()).map_err(|e| e.error_code())? {
            Value::Null => Ok("NULL".into()),
            Value::Variant(v) => Ok(format!(
                "{} {}",
                def.members[v.0 as usize],
                plain(&def.members[v.0 as usize], &v.1)
            )),
            other => panic!("not a variant value: {other:?}"),
        }
    }

    #[test]
    fn variants_try_members_in_priority_order() {
        assert_eq!(variant("Variant(Bool, Int64)", "1"), ok("Int64 1"));
        assert_eq!(variant("Variant(Bool, Int64)", "true"), ok("Bool true"));
        assert_eq!(variant("Variant(Bool, Int64)", "yes"), Err(IncorrectData));
        assert_eq!(variant("Variant(UInt8, String)", "300"), ok("String 300"));
        assert_eq!(variant("Variant(UInt8, String)", "+1"), ok("UInt8 1"));
        assert_eq!(variant("Variant(UInt8, String)", "01"), ok("UInt8 1"));
        assert_eq!(variant("Variant(UInt8, String)", "-1"), ok("String -1"));
        assert_eq!(variant("Variant(UInt8, String)", "NULL"), ok("NULL"));
        assert_eq!(variant("Variant(UInt8, String)", "null"), ok("NULL"));
        assert_eq!(variant("Variant(UInt8, String)", "\\N"), ok("String \\N"));
        assert_eq!(variant("Variant(Int32, Date)", ""), Err(IncorrectData));
        assert_eq!(
            variant("Variant(Array(Int32), String)", "[01]"),
            ok("Array(Int32) [1]")
        );
        assert_eq!(
            variant("Variant(Array(Int32), String)", "[+1]"),
            ok("Array(Int32) [1]")
        );
        assert_eq!(
            variant("Variant(Array(Int32), String)", "[2147483648]"),
            ok("String [2147483648]")
        );
        assert_eq!(
            variant("Variant(Float64, Int64, String)", "1"),
            ok("Int64 1")
        );
        assert_eq!(
            variant("Variant(Float64, Int64, String)", "1.5"),
            ok("Float64 1.5")
        );
        assert_eq!(
            variant("Variant(Float64, Int64, String)", "9223372036854775808"),
            ok("Float64 9223372036854776000")
        );
        assert_eq!(
            variant("Variant(Date, String)", "2024-01-01 10:00:00"),
            ok("String 2024-01-01 10:00:00")
        );
        assert_eq!(
            variant("Variant(Date, String)", "20240101"),
            ok("Date 2024-01-01")
        );
        assert_eq!(
            variant("Variant(Date, String)", "2024-13-01"),
            ok("Date 1970-01-01")
        );
        assert_eq!(
            variant("Variant(DateTime('UTC'), String)", "1704448800"),
            ok("DateTime('UTC') 2024-01-05 10:00:00")
        );
        assert_eq!(
            variant("Variant(IPv4, IPv6, String, UUID)", "1.2.3.4"),
            ok("IPv4 1.2.3.4")
        );
        assert_eq!(
            variant("Variant(IPv4, IPv6, String, UUID)", "::1"),
            ok("IPv6 ::1")
        );
        assert_eq!(
            variant(
                "Variant(IPv4, IPv6, String, UUID)",
                "61f0c404-5cb3-11e7-907b-a6006ad3dba0"
            ),
            ok("UUID 61f0c404-5cb3-11e7-907b-a6006ad3dba0")
        );
        assert_eq!(
            variant("Variant(Decimal(5, 2), String)", "1234.5"),
            ok("String 1234.5")
        );
        assert_eq!(
            variant("Variant(Decimal(5, 2), String)", "1e"),
            ok("String 1e")
        );
        assert_eq!(
            variant("Variant(Array(Bool), String)", "[1]"),
            ok("Array(Bool) [true]")
        );
        assert_eq!(
            variant("Variant(Array(Bool), String)", "['yes']"),
            ok("String ['yes']")
        );
        assert_eq!(
            variant("Variant(Array(Date), String)", "['2024-01-01 00:00:00']"),
            ok("String ['2024-01-01 00:00:00']")
        );
        // A divergence: the engine's non-throwing reader never reads a decimal in a composite.
        assert_eq!(
            variant("Variant(Array(Decimal(9, 2)), String)", "[1.5]"),
            ok("Array(Decimal(9, 2)) [1.5]")
        );
    }

    #[test]
    fn variants_inside_composites_read_a_field() {
        assert_eq!(
            cast(
                "Array(Variant(Int64, String, Array(Int64)))",
                "['a', 1, NULL, [2]]"
            ),
            ok("['a',1,NULL,[2]]")
        );
        // A field ends at the first quote, so `''` does not continue a string here.
        assert_eq!(
            cast("Array(Variant(Int64, String))", "['x''y']"),
            Err(ARRAY)
        );
        assert_eq!(
            cast("Array(Variant(Int64, String))", "[x]"),
            Err(IncorrectData)
        );
        assert_eq!(cast("Geometry", "(1, 2)"), ok("(1,2)"));
        assert_eq!(
            cast("Array(Geometry)", "[(1, 2), [(1, 2)]]"),
            ok("[(1,2),[(1,2)]]")
        );
    }

    #[test]
    fn text_priority_orders_like_reference() {
        let order = |name: &str| {
            let t = ty(name);
            let DataType::Variant(def) = &t else {
                unreachable!()
            };
            let (order, n) = text_read_order(&def.members);
            order[..n]
                .iter()
                .map(|&i| def.members[i as usize].to_string())
                .collect::<Vec<_>>()
                .join(", ")
        };
        assert_eq!(
            order(
                "Variant(String, Float64, Int8, UInt8, Bool, Date, DateTime, Array(String), UUID, Decimal(9, 2))"
            ),
            "Array(String), UUID, Bool, Int8, UInt8, Decimal(9, 2), Float64, Date, DateTime, String"
        );
        assert_eq!(
            order("Variant(Array(Array(String)), Array(Array(Nullable(String))), Array(Int64))"),
            "Array(Array(Nullable(String))), Array(Array(String)), Array(Int64)"
        );
    }
}
