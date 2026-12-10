/*!
 * The conversion functions, with types and values.
 *
 * - `to_<type>(x)`: `x` converted to `T` as `CAST(x AS T)` converts it, for every `T` with a
 *   function of its own: `to_int8` ... `to_int256`, `to_uint8` ... `to_uint256`, `to_float32`,
 *   `to_float64`, `to_bfloat16`, `to_bool`, `to_date`, `to_date32`, `to_datetime` (and
 *   `to_datetime32`, the same function), `to_datetime64`, `to_time`, `to_time64`,
 *   `to_decimal32` ... `to_decimal256`, `to_string`, `to_fixed_string`, `to_uuid`, `to_ipv4`,
 *   `to_ipv6`, and the intervals `to_interval_nanosecond` ... `to_interval_year` with
 *   `to_interval(x, unit)`. Unlike `CAST`, the result keeps the `Nullable` and
 *   `LowCardinality` of `x`: `to_int8` of a `Nullable(String)` is a `Nullable(Int8)`, NULL
 *   where `x` is. A `Variant` or `Dynamic` `x` converts as `CAST` converts it, its NULL
 *   into `T`'s default.
 * - `to_<type>_or_null(s)` and `to_<type>_or_zero(s)`, for the numbers, the dates and times, the
 *   decimals, `UUID`, and the IP types: the `String` or `FixedString` `s` read as a value
 *   of `T`, NULL (or `T`'s default) where the text is not one.
 * - `to_<type>_or_default(x[, default])`, for the same types but `BFloat16`, `Time`, and
 *   `Time64`: `x` of any type converted exactly, as `checked_cast_or_null(x, 'T')`
 *   converts it, and `default` (or `T`'s default) where that is NULL. `default` must be
 *   of type `T` (a `DateTime` of any zone for a `DateTime` target).
 * - `checked_cast(x, 'T')`, `checked_cast_or_null(x, 'T')`, and
 *   `checked_cast_or_default(x, 'T'[, default])`: the exact conversions of [`CastMode`]
 *   into the type the constant string names, `default` as for `to_<type>_or_default`.
 *
 * A parametric target takes its parameters as constant arguments after `x`:
 *
 * | Target | `to_<type>` | `to_<type>_or_null`, `to_<type>_or_zero` | `to_<type>_or_default` |
 * |---|---|---|---|
 * | `Decimal(P, S)` | `(x, S)` | `(s, S)` | `(x, S[, default])` |
 * | `DateTime` | `(x[, zone])` | `(s[, zone])` | `(x[, zone[, default]])` |
 * | `DateTime64` | `(x, P[, zone])` | `(s[, P[, zone]])`, `P` 3 when not given | `(x, P[, zone[, default]])` |
 * | `Time64` | `(x, P)` | `(s[, P])`, `P` 3 when not given | — |
 * | `Date`, `Date32` | `(x[, zone])` | `(s)` | `(x[, default])` |
 * | `String` | `(x[, zone])` | — | — |
 * | `FixedString(N)` | `(s, N)` | — | — |
 * | an interval | `to_interval(x, unit)` | — | — |
 *
 * A scale, precision, or size is a constant of an unsigned integer type (or `Bool`), a
 * zone or a unit a constant `String`; the zone `''` is the session zone. The zone of
 * `to_datetime` and `to_datetime64` is the result's. The zone of `to_date`, `to_date32`, and
 * `to_string` is the one `x` is read in: a `DateTime` gives its date in that zone
 * (`to_date(to_datetime('2024-01-01 20:00:00', 'UTC'), 'Asia/Tokyo')` is 2024-01-02), a
 * number past the last day number is a timestamp read there, and `to_string` writes a
 * `DateTime` in that zone (it takes a zone for a `DateTime` or a `DateTime64` alone). The
 * unit of `to_interval` is an interval kind's name in any case: `'day'`, `'Second'`.
 *
 * # Errors
 *
 * Planning a call fails with:
 *
 * - `INVALID_ARGUMENT` — a parameter, or the type of the `checked_cast` family, is not a
 *   constant, or a unit names no interval kind;
 * - `ILLEGAL_TYPE_OF_ARGUMENT` — a parameter is not of its kind's type, `default` is not
 *   of the target type, `to_<type>_or_null`, `to_<type>_or_zero`, or `to_fixed_string` gets a value that is
 *   not a string, or the target of an `OrNull` or `OrDefault` conversion cannot be inside
 *   `Nullable` (`checked_cast_or_null(x, 'Array(Int8)')`);
 * - `WRONG_ARGUMENT_COUNT` — `to_string` gets a zone for a value that is neither a
 *   `DateTime` nor a `DateTime64`;
 * - `INVALID_TYPE_DEFINITION` — a parameter is out of its type's range
 *   (`to_decimal32(x, 10)`, `to_fixed_string(s, 0)`, `to_datetime64(x, 10)`), or the type the
 *   `checked_cast` family names is not valid;
 * - `UNKNOWN_TIMEZONE` — a zone does not exist;
 * - `UNKNOWN_TYPE`, `SYNTAX_ERROR`, `SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY` — the type the
 *   `checked_cast` family names does not parse, or cannot be the target of a conversion
 *   ([`DataType::validate_cast_target`]);
 * - `CANNOT_CONVERT_TYPE` — no conversion exists from the type of `x` to `T`.
 *
 * Converting a value fails with the errors of [`Caster::cast`] in the function's mode:
 * `to_int8('x')` is `CANNOT_PARSE_TEXT`, `to_fixed_string('abcd', 3)`
 * `TOO_LARGE_STRING_SIZE`, `checked_cast(300, 'UInt8')` `CANNOT_CONVERT_TYPE`.
 */

use std::borrow::Cow;

use coordinator_types::time::TimeZone;
use coordinator_types::{
    ArgType, CastMode, Caster, DEFAULT_SUBSECOND_PRECISION, DataType, DecimalWidth, Error,
    ErrorCode, FunctionDefaults, IntervalKind, Result, Value,
};

use crate::builtin::{Body, Builtin, Call, body, scalar};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::illegal_argument;

/** Register the conversion functions. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    use Form::{Cast, OrDefault, OrNull, OrZero};
    const ALL: &[Form] = &[Cast, OrNull, OrZero, OrDefault];
    const PARSING: &[Form] = &[Cast, OrNull, OrZero];
    let integers = [
        ("int8", DataType::Int8),
        ("int16", DataType::Int16),
        ("int32", DataType::Int32),
        ("int64", DataType::Int64),
        ("int128", DataType::Int128),
        ("int256", DataType::Int256),
        ("uint8", DataType::UInt8),
        ("uint16", DataType::UInt16),
        ("uint32", DataType::UInt32),
        ("uint64", DataType::UInt64),
        ("uint128", DataType::UInt128),
        ("uint256", DataType::UInt256),
    ];
    for (name, t) in integers {
        add(reg, name, Target::Plain(t), ALL);
    }
    add(reg, "float16", Target::Plain(DataType::Float16), ALL);
    add(reg, "float32", Target::Plain(DataType::Float32), ALL);
    add(reg, "float64", Target::Plain(DataType::Float64), ALL);
    add(reg, "bfloat16", Target::Plain(DataType::BFloat16), PARSING);
    add(reg, "bool", Target::Plain(DataType::Bool), &[Cast]);
    add(reg, "uuid", Target::Plain(DataType::Uuid), ALL);
    add(reg, "ipv4", Target::Plain(DataType::IPv4), ALL);
    add(reg, "ipv6", Target::Plain(DataType::IPv6), ALL);
    add(reg, "date", Target::Date(DataType::Date), ALL);
    add(reg, "date32", Target::Date(DataType::Date32), ALL);
    add(reg, "datetime", Target::DateTime, ALL);
    add(reg, "datetime32", Target::DateTime, &[Cast]);
    add(reg, "datetime64", Target::DateTime64, ALL);
    add(reg, "time", Target::Plain(DataType::Time), PARSING);
    add(reg, "time64", Target::Time64, PARSING);
    let decimals = [
        ("decimal32", DecimalWidth::W32),
        ("decimal64", DecimalWidth::W64),
        ("decimal128", DecimalWidth::W128),
        ("decimal256", DecimalWidth::W256),
    ];
    for (name, width) in decimals {
        add(reg, name, Target::Decimal(width), ALL);
    }
    add(reg, "string", Target::String, &[Cast]);
    add(reg, "fixed_string", Target::FixedString, &[Cast]);
    for kind in IntervalKind::ALL {
        add(
            reg,
            &format!("interval_{}", kind.name().to_ascii_lowercase()),
            Target::Plain(DataType::Interval(kind)),
            &[Cast],
        );
    }
    add(reg, "interval", Target::Interval, &[Cast]);
    reg.add_scalar(
        "checked_cast",
        Arity::Exact(2),
        scalar(AccurateCast {
            mode: CastMode::Accurate,
        }),
    );
    reg.add_scalar(
        "checked_cast_or_null",
        Arity::Exact(2),
        scalar(AccurateCast {
            mode: CastMode::AccurateOrNull,
        }),
    );
    reg.add_scalar(
        "checked_cast_or_default",
        Arity::Range(2, 3),
        scalar(AccurateCast {
            mode: CastMode::AccurateOrDefault,
        }),
    );
}

/** Register each supported conversion and fallback for the target type. */
fn add(reg: &mut FunctionRegistry, name: &str, target: Target, forms: &[Form]) {
    for &form in forms {
        let (params, required) = target.params(form);
        let least = 1 + required;
        let most = 1 + params.len() + usize::from(form == Form::OrDefault);
        let arity = if least == most {
            Arity::Exact(least)
        } else {
            Arity::Range(least, most)
        };
        reg.add_scalar(
            &format!("to_{name}{}", form.suffix()),
            arity,
            scalar(Conversion {
                target: target.clone(),
                form,
            }),
        );
    }
}

/** The four forms of a `to_<type>` function. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Form {
    /** `to_<type>(x)`: as `CAST`. */
    Cast,
    /** `to_<type>_or_null(s)`: the text read as `T`, NULL where it is not a value. */
    OrNull,
    /** `to_<type>_or_zero(s)`: the text read as `T`, `T`'s default where it is not a value. */
    OrZero,
    /** `to_<type>_or_default(x[, default])`: the exact conversion, `default` where it gives NULL. */
    OrDefault,
}

impl Form {
    /** The suffix of the form's name. */
    fn suffix(self) -> &'static str {
        match self {
            Form::Cast => "",
            Form::OrNull => "_or_null",
            Form::OrZero => "_or_zero",
            Form::OrDefault => "_or_default",
        }
    }

    /** The mode the form's [`Caster`] converts in. */
    fn mode(self) -> CastMode {
        match self {
            Form::Cast => CastMode::Cast,
            Form::OrNull => CastMode::OrNull,
            Form::OrZero => CastMode::OrZero,
            Form::OrDefault => CastMode::AccurateOrNull,
        }
    }
}

/** The family of a `to_<type>` function's target type. */
#[derive(Debug, Clone)]
enum Target {
    /** A type without parameters: `Int8`, `UUID`, `Time`, `IntervalDay`, .... */
    Plain(DataType),
    /** `Date` or `Date32`, with the zone `x` is read in. */
    Date(DataType),
    /** `DateTime`, in the zone given. */
    DateTime,
    /** `DateTime64(P)`, in the zone given. */
    DateTime64,
    /** `Time64(P)`. */
    Time64,
    /** The `Decimal` of this width and the scale given. */
    Decimal(DecimalWidth),
    /** `String`, a `DateTime` written in the zone given. */
    String,
    /** `FixedString(N)`. */
    FixedString,
    /** The interval of the unit given (`to_interval`). */
    Interval,
}

/** The kind of a constant parameter argument. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Param {
    /** A zone name, a `String`. */
    Zone,
    /** The precision of `DateTime64` or `Time64`, an unsigned integer. */
    Precision,
    /** The scale of a `Decimal`, an unsigned integer. */
    Scale,
    /** The size of a `FixedString`, an unsigned integer. */
    Size,
    /** The name of an interval kind, a `String`. */
    Unit,
}

impl Target {
    /**
     * The parameters `form` takes after `x`, in order, and how many of them a call must
     * give; an `OrDefault` form takes its `default` after them.
     */
    fn params(&self, form: Form) -> (&'static [Param], usize) {
        match (self, form) {
            (Target::Decimal(_), _) => (&[Param::Scale], 1),
            (Target::DateTime, _) => (&[Param::Zone], 0),
            (Target::DateTime64, Form::Cast | Form::OrDefault) => {
                (&[Param::Precision, Param::Zone], 1)
            }
            (Target::DateTime64, _) => (&[Param::Precision, Param::Zone], 0),
            (Target::Time64, Form::Cast) => (&[Param::Precision], 1),
            (Target::Time64, _) => (&[Param::Precision], 0),
            (Target::Date(_), Form::Cast) | (Target::String, _) => (&[Param::Zone], 0),
            (Target::FixedString, _) => (&[Param::Size], 1),
            (Target::Interval, _) => (&[Param::Unit], 1),
            _ => (&[], 0),
        }
    }
}

/** The parameters a call gave, read from its constant arguments. */
#[derive(Default)]
struct Params {
    /** The zone given, `Some(None)` for `''` (the session zone); `None` when not given. */
    zone: Option<Option<TimeZone>>,
    precision: Option<u64>,
    scale: Option<u64>,
    size: Option<u64>,
    unit: Option<IntervalKind>,
}

/** A `to_<type>` function: its target family and its form. */
struct Conversion {
    target: Target,
    form: Form,
}

impl Builtin for Conversion {
    /**
     * `to_<type>` keeps the `Nullable` and `LowCardinality` of `x` and converts a `Variant` or
     * `Dynamic` whole; `to_<type>_or_null` and `to_<type>_or_zero` follow every default (they take only
     * strings, so a `Dynamic` value is converted by the type it holds); `to_<type>_or_default`
     * converts a NULL, a `Variant`, and a `Dynamic` itself, keeping `LowCardinality`.
     */
    fn defaults(&self, _: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
        match self.form {
            Form::Cast => FunctionDefaults {
                dynamic: None,
                ..FunctionDefaults::standard()
            },
            Form::OrNull | Form::OrZero => FunctionDefaults::standard(),
            Form::OrDefault => OR_DEFAULT,
        }
    }

    fn build(&self, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        let (kinds, _) = self.target.params(self.form);
        let mut params = Params::default();
        for (i, kind) in kinds.iter().enumerate().take(args.len() - 1) {
            let (position, t) = (i + 1, &args[i + 1]);
            match kind {
                Param::Zone => params.zone = Some(zone_param(call, position, t)?),
                Param::Precision => params.precision = Some(unsigned_param(call, position, t)?),
                Param::Scale => params.scale = Some(unsigned_param(call, position, t)?),
                Param::Size => params.size = Some(unsigned_param(call, position, t)?),
                Param::Unit => params.unit = Some(unit_param(call, position, t)?),
            }
        }
        let zone = || params.zone.clone().flatten();
        let to = match &self.target {
            Target::Plain(t) | Target::Date(t) => t.clone(),
            Target::DateTime => DataType::DateTime(zone()),
            Target::DateTime64 => DataType::date_time64(
                params
                    .precision
                    .unwrap_or(DEFAULT_SUBSECOND_PRECISION.into()),
                zone(),
            )?,
            Target::Time64 => DataType::time64(
                params
                    .precision
                    .unwrap_or(DEFAULT_SUBSECOND_PRECISION.into()),
            )?,
            Target::Decimal(width) => DataType::decimal(
                width.max_precision().into(),
                params.scale.unwrap_or_default(),
            )?,
            Target::String => DataType::String,
            Target::FixedString => DataType::fixed_string(params.size.unwrap_or_default())?,
            Target::Interval => DataType::Interval(params.unit.unwrap_or(IntervalKind::Second)),
        };
        let from = &args[0];
        if matches!(self.target, Target::FixedString) && !from.is_string_or_fixed_string() {
            return Err(illegal_argument(&call.name, 0, from));
        }
        let caster = match (&self.target, &params.zone) {
            // The zone `x` is read in: a DateTime's own zone is replaced by it, and a
            // number taken as a timestamp is read in it.
            (Target::Date(_), Some(source_zone)) => {
                let from = in_zone(from, source_zone.as_ref()).unwrap_or_else(|| from.clone());
                Caster::new_in_zone(
                    &from,
                    &to,
                    self.form.mode(),
                    TimeZone::or_session(source_zone.as_ref()),
                )?
            }
            (Target::String, Some(source_zone)) => {
                let Some(from) = in_zone(from, source_zone.as_ref()) else {
                    return Err(Error::new(
                        ErrorCode::WrongArgumentCount,
                        format!(
                            "function {} takes a time zone only for a DateTime or DateTime64 value, not {from}",
                            call.name
                        ),
                    ));
                };
                Caster::new(&from, &to, self.form.mode())?
            }
            _ => Caster::new(from, &to, self.form.mode())?,
        };
        if self.form == Form::OrDefault {
            let default = default_param(call, args, 1 + kinds.len(), &to)?;
            return Ok((or_default(caster, &to, default), to));
        }
        let result = caster.result_type().clone();
        Ok((body(move |v| caster.cast(v[0].clone())), result))
    }
}

/**
 * The defaults of the `OrDefault` conversions: they take NULL, `Nothing`, `Variant`, and
 * `Dynamic` values themselves and keep the `LowCardinality` of `x`.
 */
const OR_DEFAULT: FunctionDefaults = FunctionDefaults {
    nulls: false,
    nothing: false,
    low_cardinality: true,
    dynamic: None,
};

/** `checked_cast(x, 'T')`, `checked_cast_or_null(x, 'T')`, or `checked_cast_or_default(x, 'T'[, default])`. */
struct AccurateCast {
    /** `Accurate`, `AccurateOrNull`, or `AccurateOrDefault`. */
    mode: CastMode,
}

impl Builtin for AccurateCast {
    /**
     * `checked_cast` and `checked_cast_or_null` see every argument type as it is, as `CAST`
     * does; `checked_cast_or_default` keeps the `LowCardinality` of `x`.
     */
    fn defaults(&self, _: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
        if self.mode == CastMode::AccurateOrDefault {
            OR_DEFAULT
        } else {
            FunctionDefaults::none()
        }
    }

    fn build(&self, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        let to = DataType::from_name(&string_param(call, 1, &args[1])?)?;
        to.validate_cast_target()?;
        if self.mode == CastMode::AccurateOrDefault {
            let caster = Caster::new(&args[0], &to, CastMode::AccurateOrNull)?;
            let default = default_param(call, args, 2, &to)?;
            return Ok((or_default(caster, &to, default), to));
        }
        let caster = Caster::new(&args[0], &to, self.mode)?;
        let result = caster.result_type().clone();
        Ok((body(move |v| caster.cast(v[0].clone())), result))
    }
}

/**
 * The body of the `OrDefault` conversions: the first argument converted by `caster`, an
 * `AccurateOrNull` caster into `to`, and where that gives NULL, the argument at `default`
 * (or `to`'s default when there is none).
 */
fn or_default(caster: Caster, to: &DataType, default: Option<usize>) -> Body {
    let fallback = to.default_value();
    body(move |v| {
        let value = caster.cast(v[0].clone())?;
        if !value.is_null() {
            return Ok(value);
        }
        Ok(match default {
            Some(i) => v[i].clone(),
            None => fallback.clone(),
        })
    })
}

/**
 * The position of the `default` argument of an `OrDefault` call, `position` when the
 * call gives one there.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when its type is not `to` (a `DateTime` or `DateTime64` of
 * another zone is accepted: the zone does not change a value).
 */
fn default_param(
    call: &Call,
    args: &[DataType],
    position: usize,
    to: &DataType,
) -> Result<Option<usize>> {
    let Some(t) = args.get(position) else {
        return Ok(None);
    };
    let without_zone = |t: &DataType| match t {
        DataType::DateTime(_) => DataType::DateTime(None),
        DataType::DateTime64(p, _) => DataType::DateTime64(*p, None),
        t => t.clone(),
    };
    if without_zone(t) != without_zone(to) {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "The default value of function {} must be of the type {to}, not {t}",
                call.name
            ),
        ));
    }
    Ok(Some(position))
}

/**
 * The type `t`, a `DateTime` or a `DateTime64`, read in `zone` (the session zone when
 * `None`); `None` for another type.
 */
fn in_zone(t: &DataType, zone: Option<&TimeZone>) -> Option<DataType> {
    match t {
        DataType::DateTime(_) => Some(DataType::DateTime(zone.cloned())),
        DataType::DateTime64(p, _) => Some(DataType::DateTime64(*p, zone.cloned())),
        _ => None,
    }
}

/**
 * The text of the constant `String` argument at `position`.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when its type is not `String`, `INVALID_ARGUMENT` when it
 * is not a constant.
 */
fn string_param<'a>(call: &'a Call, position: usize, t: &DataType) -> Result<Cow<'a, str>> {
    if *t != DataType::String {
        return Err(illegal_argument(&call.name, position, t));
    }
    match call.constant(position) {
        Some(Value::String(bytes)) => Ok(String::from_utf8_lossy(bytes)),
        _ => Err(not_constant(call, position)),
    }
}

/**
 * The zone the constant `String` argument at `position` names: `None` for `''`, the
 * session zone.
 *
 * # Errors
 *
 * The errors of [`string_param`], and `UNKNOWN_TIMEZONE` for a zone that does not exist.
 */
fn zone_param(call: &Call, position: usize, t: &DataType) -> Result<Option<TimeZone>> {
    let name = string_param(call, position, t)?;
    if name.is_empty() {
        Ok(None)
    } else {
        TimeZone::get(&name).map(Some)
    }
}

/**
 * The interval kind the constant `String` argument at `position` names, in any case.
 *
 * # Errors
 *
 * The errors of [`string_param`], and `INVALID_ARGUMENT` for a name of no kind.
 */
fn unit_param(call: &Call, position: usize, t: &DataType) -> Result<IntervalKind> {
    let name = string_param(call, position, t)?;
    IntervalKind::ALL
        .into_iter()
        .find(|kind| kind.name().eq_ignore_ascii_case(&name))
        .ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("'{name}' is not an interval unit in function {}", call.name),
            )
        })
}

/**
 * The value of the constant unsigned integer (or `Bool`) argument at `position`.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when its type is not `UInt8` ... `UInt64` or `Bool`,
 * `INVALID_ARGUMENT` when it is not a constant.
 */
fn unsigned_param(call: &Call, position: usize, t: &DataType) -> Result<u64> {
    if !matches!(
        t,
        DataType::Bool | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
    ) {
        return Err(illegal_argument(&call.name, position, t));
    }
    match call.constant(position) {
        Some(Value::UInt64(n)) => Ok(*n),
        _ => Err(not_constant(call, position)),
    }
}

/** The `INVALID_ARGUMENT` error of a parameter argument that is not a constant. */
fn not_constant(call: &Call, position: usize) -> Error {
    Error::new(
        ErrorCode::InvalidArgument,
        format!(
            "argument {} of function {} must be a constant",
            position + 1,
            call.name
        ),
    )
}

#[cfg(test)]
mod tests;
