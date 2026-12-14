/*!
 * Conversions between data types with rules: `CAST(x AS T)`,
 * `checked_cast`, `checked_cast_or_null`, `checked_cast_or_default`, the `toTOrNull` and
 * `toTOrZero` parsers, and the conversion of a value written to a column.
 *
 * A [`Caster`] is planned once per pair of types, when a statement is planned. Every
 * decision that depends only on the types is taken then: which conversion applies,
 * whether a value can fail it, and the error of a pair that has no conversion. Converting
 * a value runs the prebuilt chain of steps with no type matching left.
 *
 * The planner resolves the conversion layer by layer:
 *
 * 1. `Dynamic` and `Variant` on either side get their own conversions, which see the
 *    types whole (a `Variant` member may be `LowCardinality`).
 * 2. `LowCardinality` is dropped from both sides: its values are its dictionary type's.
 * 3. `Nullable` is dropped from both sides. A NULL stays NULL into a `Nullable` target,
 *    and a value the inner conversion cannot convert becomes NULL there; a NULL into a
 *    non-`Nullable` target is an error.
 * 4. The conversion of the base types, chosen by the target's family (see the
 *    submodules).
 *
 * - `number` — conversions into the numbers, `Bool`, `Decimal`, `Enum`, the `Interval`
 *   types, `UUID`, and the IP types.
 * - `temporal` — conversions into the dates and times.
 * - `composite` — conversions into strings, composites, `Variant`, and `Dynamic`.
 */

mod composite;
mod number;
mod temporal;
#[cfg(test)]
mod tests;

use std::fmt;
use std::sync::Arc;

use crate::text::read_text_checked;
use crate::time::TimeZone;
use crate::{DataType, Error, ErrorCode, GeoKind, Result, Value};

/**
 * The conversion a [`Caster`] performs. The modes agree on how a value converts and
 * differ in how exact a number must be and in what a value that does not convert
 * becomes.
 *
 * | Mode | SQL form | A number out of range | A value that does not convert | Result type |
 * |---|---|---|---|---|
 * | `Cast` | `CAST(x AS T)`, `toT(x)` | wraps or saturates | an error | `T` |
 * | `Accurate` | `checked_cast(x, 'T')` | an error | an error | `T` |
 * | `AccurateOrNull` | `checked_cast_or_null(x, 'T')` | NULL | NULL | `Nullable(T)` |
 * | `AccurateOrDefault` | `checked_cast_or_default(x, 'T')` | `T`'s default | `T`'s default | `T` |
 * | `OrNull` | `toTOrNull(s)` | NULL | NULL | `Nullable(T)` |
 * | `OrZero` | `toTOrZero(s)` | `T`'s default | `T`'s default | `T` |
 * | `InsertNullAsDefault` | `INSERT` into a `T` column | wraps or saturates | from a source that can hold NULL: `T`'s default; otherwise an error | `T` |
 * | `KeepNullable` | `CAST(x AS T)` with `cast_keep_nullable = 1` | wraps or saturates | an error | `Nullable(T)` from a source that can hold NULL, else `T` |
 *
 * "Does not convert" covers the errors a value can cause: text that is not a value of
 * `T`, a string longer than a `FixedString`, a NULL into a non-`Nullable` type. Errors
 * that the types cause (a pair with no conversion) are errors of [`Caster::new`] in
 * every mode, and a few value errors stay errors in every mode: a
 * `Decimal` out of its range, a number that is no element of an `Enum`.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CastMode {
    /** `CAST(x AS T)`, `x::T`, and `toT(x)`: integers wrap, floats truncate, text must parse. */
    Cast,
    /** `checked_cast(x, 'T')`: as `Cast`, but a number must be exactly a value of `T`. */
    Accurate,
    /** `checked_cast_or_null(x, 'T')`: as `Accurate`, with NULL for a value that does not convert. */
    AccurateOrNull,
    /** `checked_cast_or_default(x, 'T')`: as `AccurateOrNull`, with `T`'s default instead of NULL. */
    AccurateOrDefault,
    /** `toTOrNull(s)`: a string or `FixedString` parsed as `T`, NULL when it is not a value. */
    OrNull,
    /** `toTOrZero(s)`: a string or `FixedString` parsed as `T`, `T`'s default when it is not a value. */
    OrZero,
    /**
     * The conversion of a value written to a column of `T` (`insert_null_as_default`): as
     * `Cast`, but from a source that can hold NULL into a `T` that cannot, a NULL and a
     * value that does not convert become `T`'s default.
     */
    InsertNullAsDefault,
    /**
     * `CAST(x AS T)` with the engine's `cast_keep_nullable = 1`: as `Cast`, but from a
     * source that can hold NULL into a `T` that cannot, NULL stays NULL in the result
     * `Nullable(T)`, while a value that does not convert stays an error rather than
     * becoming NULL. This preserves a nullable input while converting every non-NULL value. A `T` that cannot be inside
     * `Nullable` (an array, a map) converts as `Cast`.
     */
    KeepNullable,
}

/** The fixed conversion policy for INSERT, corresponding to the engine's `insert_null_as_default`. */
pub const INSERT_NULL_DEFAULT: CastMode = CastMode::InsertNullAsDefault;

/**
 * A planned conversion from one data type to another; see [`CastMode`] for the modes.
 *
 * Plan a caster with [`Caster::new`] once, then [`Caster::cast`] every value. A caster is
 * `Send` and `Sync` and cheap to clone, so one plan serves every thread that executes the
 * statement.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{CastMode, Caster, DataType, Value, ErrorCode};
 *
 * let ty = |name: &str| DataType::from_name(name).unwrap();
 *
 * // CAST wraps an integer that does not fit; checked_cast refuses it.
 * let cast = Caster::new(&ty("Int16"), &ty("UInt8"), CastMode::Cast).unwrap();
 * assert_eq!(cast.cast(Value::Int64(300)).unwrap(), Value::UInt64(44));
 * let accurate = Caster::new(&ty("Int16"), &ty("UInt8"), CastMode::Accurate).unwrap();
 * assert_eq!(accurate.cast(Value::Int64(300)).unwrap_err().error_code(), ErrorCode::CannotConvertType);
 *
 * // checked_cast_or_null makes it NULL, and its result type is Nullable.
 * let or_null = Caster::new(&ty("Int16"), &ty("UInt8"), CastMode::AccurateOrNull).unwrap();
 * assert_eq!(or_null.result_type().to_string(), "Nullable(UInt8)");
 * assert_eq!(or_null.cast(Value::Int64(300)).unwrap(), Value::Null);
 *
 * // A pair with no conversion fails when it is planned.
 * let err = Caster::new(&ty("UInt8"), &ty("Array(String)"), CastMode::Cast).unwrap_err();
 * assert_eq!(err.error_code(), ErrorCode::CannotConvertType);
 * ```
 */
#[derive(Clone)]
pub struct Caster {
    from: DataType,
    result: DataType,
    mode: CastMode,
    kernel: Kernel,
    /** What a value that does not convert becomes: NULL, or the target's default. */
    fallback: Value,
    /** Whether a NULL result becomes `fallback` too (`AccurateOrDefault`). */
    null_is_fallback: bool,
}

impl Caster {
    /**
     * Plan the conversion of values of `from` into `to` in `mode`.
     *
     * # Returns
     *
     * The caster; its [`result_type`](Caster::result_type) is `to`, or `Nullable(to)` for
     * the `OrNull` modes and for `KeepNullable` from a source that holds NULL.
     *
     * # Errors
     *
     * - `CANNOT_CONVERT_TYPE` — no conversion exists from `from` to `to` (`UInt8` to
     *   `Array(String)`, `UUID` to `Int32`, a `Variant` to a `Variant` that lacks one of
     *   its members, `Enum`s whose common names have different numbers), or a `NULL`
     *   literal's type is converted to a non-`Nullable` type in a mode without NULL.
     * - `ILLEGAL_TYPE_OF_ARGUMENT` — the `AccurateOrNull` or `AccurateOrDefault` target
     *   cannot be inside `Nullable` (an `Array`, a `Map`), or the `OrNull` or `OrZero`
     *   source is not a string.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{CastMode, Caster, DataType, Value, ErrorCode};
     *
     * let ty = |name: &str| DataType::from_name(name).unwrap();
     * let caster = Caster::new(&DataType::String, &ty("Int32"), CastMode::OrZero).unwrap();
     * assert_eq!(caster.cast(Value::string("12")).unwrap(), Value::Int64(12));
     * assert_eq!(caster.cast(Value::string("x")).unwrap(), Value::Int64(0));
     *
     * let err = Caster::new(&DataType::UInt8, &ty("Int32"), CastMode::OrZero).unwrap_err();
     * assert_eq!(err.error_code(), ErrorCode::IllegalTypeOfArgument);
     * ```
     */
    pub fn new(from: &DataType, to: &DataType, mode: CastMode) -> Result<Caster> {
        Caster::plan(from, to, mode, None)
    }

    /**
     * Plan the conversion of values of `from` into `to` in `mode`, with a number taken as
     * a timestamp read in `zone` instead of the session zone: the conversion of
     * The engine's `to_date(x, zone)` and `to_date32(x, zone)` from a number, where a value
     * beyond the last day number is a timestamp whose day in `zone` is the date.
     *
     * # Returns
     *
     * The caster, as [`Caster::new`] returns it.
     *
     * # Errors
     *
     * The errors of [`Caster::new`].
     *
     * # Examples
     *
     * ```
     * use coordinator_types::time::TimeZone;
     * use coordinator_types::{CastMode, Caster, DataType, Value};
     *
     * // 2024-01-01 20:00:00 UTC is already 2024-01-02 in Tokyo.
     * let tokyo = TimeZone::get("Asia/Tokyo").unwrap();
     * let caster = Caster::new_in_zone(&DataType::UInt32, &DataType::Date, CastMode::Cast, &tokyo).unwrap();
     * assert_eq!(caster.cast(Value::UInt64(1_704_139_200)).unwrap(), Value::UInt64(19_724));
     * // A day number is a day in every zone.
     * assert_eq!(caster.cast(Value::UInt64(19_723)).unwrap(), Value::UInt64(19_723));
     * ```
     */
    pub fn new_in_zone(
        from: &DataType,
        to: &DataType,
        mode: CastMode,
        zone: &TimeZone,
    ) -> Result<Caster> {
        Caster::plan(from, to, mode, Some(zone.clone()))
    }

    /** [`Caster::new`] with the zone of a number taken as a timestamp, the session's when `None`. */
    fn plan(
        from: &DataType,
        to: &DataType,
        mode: CastMode,
        zone: Option<TimeZone>,
    ) -> Result<Caster> {
        let caster =
            |result: DataType, kernel: Kernel, fallback: Value, null_is_fallback: bool| Caster {
                from: from.clone(),
                result,
                mode,
                kernel,
                fallback,
                null_is_fallback,
            };
        match mode {
            CastMode::Cast | CastMode::Accurate => {
                let kind = if mode == CastMode::Cast {
                    Kind::Cast
                } else {
                    Kind::Accurate
                };
                let kernel = Planner { kind, zone }.plan(from, to)?;
                Ok(caster(to.clone(), kernel, Value::Null, false))
            }
            CastMode::AccurateOrNull | CastMode::AccurateOrDefault => {
                if !holds_or_null_result(to) {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        format!(
                            "Type {to} is not supported for checked_cast_or_null because it cannot be inside Nullable"
                        ),
                    ));
                }
                // Both plan into the Nullable target, whose NULL absorbs every value that
                // does not convert; OrDefault then swaps NULL for the target's default.
                let nullable = to.make_nullable();
                let kernel = Planner {
                    kind: Kind::OrNull,
                    zone,
                }
                .plan(from, &nullable)?;
                if mode == CastMode::AccurateOrNull {
                    Ok(caster(nullable, kernel, Value::Null, false))
                } else {
                    Ok(caster(to.clone(), kernel, to.default_value(), true))
                }
            }
            CastMode::OrNull | CastMode::OrZero => {
                if !from.base().is_string_or_fixed_string() {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        format!(
                            "Illegal type {from} of the argument of a toTOrNull or toTOrZero conversion: it must be a string"
                        ),
                    ));
                }
                let kernel = parse_kernel(from.base(), to);
                let (result, fallback) = if mode == CastMode::OrNull {
                    (to.make_nullable(), Value::Null)
                } else if from.is_nullable_or_lc_nullable() {
                    (to.make_nullable(), to.default_value())
                } else {
                    (to.clone(), to.default_value())
                };
                Ok(caster(result, kernel, fallback, false))
            }
            CastMode::InsertNullAsDefault => {
                let planner = Planner {
                    kind: Kind::Cast,
                    zone,
                };
                if to.holds_null() || !from.holds_null() {
                    return Ok(caster(
                        to.clone(),
                        planner.plan(from, to)?,
                        Value::Null,
                        false,
                    ));
                }
                let default = to.default_value();
                let nullable = to.make_nullable();
                if nullable.holds_null() {
                    // As the engine's `insert_null_as_default`: the value converts into the
                    // Nullable target, whose NULL absorbs every value that does not convert
                    // (text that is not a value, a string too long for a FixedString), and
                    // NULL then becomes the default. Errors no NULL absorbs (NaN into an
                    // integer, a number that is no Enum element) stay errors.
                    return Ok(caster(
                        to.clone(),
                        planner.plan(from, &nullable)?,
                        default,
                        true,
                    ));
                }
                // A target that cannot be inside Nullable (an array, a map) takes the
                // default for a NULL alone, as a column's default fills a NULL in VALUES.
                // A NULL literal's type has no non-NULL values to convert.
                let inner = without_null(from);
                let kernel = if inner == DataType::Nothing {
                    Kernel::IDENTITY
                } else {
                    planner.plan(&inner, to)?
                };
                let value_default = default.clone();
                let kernel = Kernel::new(move |v| {
                    if v.is_null() {
                        Ok(Some(value_default.clone()))
                    } else {
                        kernel.run(v)
                    }
                });
                Ok(caster(to.clone(), kernel, default, false))
            }
            CastMode::KeepNullable => {
                let planner = Planner {
                    kind: Kind::Cast,
                    zone,
                };
                if to.holds_null() || !from.holds_null() || !to.can_be_inside_nullable() {
                    return Ok(caster(
                        to.clone(),
                        planner.plan(from, to)?,
                        Value::Null,
                        false,
                    ));
                }
                // The non-NULL values convert into `to` itself, not into the Nullable result,
                // so that a value that does not convert is an error instead of the NULL that
                // a Nullable target would absorb it into.
                let inner = without_null(from);
                // A NULL literal's type has no non-NULL values to convert.
                let kernel = if inner == DataType::Nothing {
                    Kernel::IDENTITY
                } else {
                    planner.plan(&inner, to)?
                };
                // An identity passes NULL through as it is.
                let kernel = if kernel.is_identity() {
                    kernel
                } else {
                    Kernel::new(move |v| {
                        if v.is_null() {
                            Ok(Some(Value::Null))
                        } else {
                            kernel.run(v)
                        }
                    })
                };
                Ok(caster(to.make_nullable(), kernel, Value::Null, false))
            }
        }
    }

    /** The type the values are converted from. */
    pub fn from_type(&self) -> &DataType {
        &self.from
    }

    /**
     * Whether every value of the source type converts to itself: the two types store
     * their values alike (`Int64` into `Nullable(Int64)`, `LowCardinality(String)` into
     * `String`), so a planner can type the value anew and skip the conversion.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{CastMode, Caster, DataType};
     *
     * let ty = |name: &str| DataType::from_name(name).unwrap();
     * let into = |from: &str, to: &str| Caster::new(&ty(from), &ty(to), CastMode::InsertNullAsDefault).unwrap();
     * assert!(into("Int64", "Nullable(Int64)").is_identity());
     * // A NULL becomes the default 0, so the conversion is no identity.
     * assert!(!into("Nullable(Int64)", "Int64").is_identity());
     * ```
     */
    pub fn is_identity(&self) -> bool {
        self.kernel.is_identity() && !(self.null_is_fallback && !self.fallback.is_null())
    }

    /**
     * The type of the converted values: the target, made `Nullable` by the `OrNull` modes
     * and by `KeepNullable` from a source that holds NULL.
     */
    pub fn result_type(&self) -> &DataType {
        &self.result
    }

    /** The mode the caster was planned in. */
    pub fn mode(&self) -> CastMode {
        self.mode
    }

    /**
     * Convert `value`, a value of the source type.
     *
     * # Returns
     *
     * The value of the result type.
     *
     * # Errors
     *
     * The value errors of the mode (see [`CastMode`]):
     *
     * - `CANNOT_CONVERT_TYPE` — an `Accurate` number is not exactly a value of the
     *   target, a float NaN or infinity converts to an integer, a NULL converts to a
     *   non-`Nullable` type, a `Dynamic` value's type has no conversion, or the key and
     *   value arrays converted to a `Map` differ in length.
     * - `CANNOT_PARSE_TEXT` — a string is not a value of the target type.
     * - `DECIMAL_OVERFLOW` — a `Decimal`, `DateTime64`, or `Time64` result, or the whole
     *   part of one converted to an integer, is out of the type's range.
     * - `TOO_LARGE_STRING_SIZE` — a string is longer than the target `FixedString`.
     * - `UNKNOWN_ELEMENT_OF_ENUM` — a string or a number is no element of the target
     *   `Enum`.
     * - `SIZES_OF_ARRAYS_DONT_MATCH` — an array converted to a `QBit` is not as long as
     *   its dimension.
     * - `UNSUPPORTED_FEATURE` — the conversion reads or builds a `JSON` value.
     */
    pub fn cast(&self, value: Value) -> Result<Value> {
        match self.kernel.run(value)? {
            Some(Value::Null) if self.null_is_fallback => Ok(self.fallback.clone()),
            Some(v) => Ok(v),
            None => Ok(self.fallback.clone()),
        }
    }
}

impl fmt::Debug for Caster {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Caster")
            .field("from", &self.from)
            .field("result", &self.result)
            .field("mode", &self.mode)
            .finish_non_exhaustive()
    }
}

/**
 * The type of the values of `from` that are not NULL: a `Nullable(T)` as `T`, a
 * `LowCardinality(Nullable(T))` as `LowCardinality(T)`, any other type as itself.
 */
fn without_null(from: &DataType) -> DataType {
    match from {
        DataType::Nullable(inner) => (**inner).clone(),
        DataType::LowCardinality(inner) => {
            DataType::LowCardinality(Arc::new(inner.remove_nullable().clone()))
        }
        _ => from.clone(),
    }
}

/**
 * True when `to` is a valid target of `checked_cast_or_null`, whose result must hold NULL:
 * a type that holds NULL already, a type that can be inside `Nullable`, or a tuple of
 * such types (whose elements absorb the failures of their own conversions).
 */
fn holds_or_null_result(to: &DataType) -> bool {
    match to {
        DataType::Variant(_) | DataType::Dynamic { .. } | DataType::Geo(GeoKind::Geometry) => true,
        DataType::Tuple(def) => def.elements.iter().all(holds_or_null_result),
        t if t.is_nullable_or_lc_nullable() => true,
        t => t.can_be_inside_nullable(),
    }
}

/**
 * The kernel of `toTOrNull` and `toTOrZero` over `from`, a string type: the text read as
 * `to` with checked integers, `None` when it is not a value. A `FixedString`'s padding is
 * not part of its text.
 */
fn parse_kernel(from: &DataType, to: &DataType) -> Kernel {
    let to = to.clone();
    let fixed = matches!(from, DataType::FixedString(_));
    Kernel::new(move |v| {
        let Value::String(bytes) = &v else {
            return Ok(Some(Value::Null));
        };
        let text = if fixed { trim_padding(bytes) } else { bytes };
        if to == DataType::UInt64 {
            return Ok(crate::checked_unsigned(text).map(Value::UInt64));
        }
        match read_text_checked(&to, text) {
            Ok(value) => Ok(Some(value)),
            Err(e) if e.error_code() == ErrorCode::UnsupportedFeature => Err(e),
            Err(_) => Ok(None),
        }
    })
}

/** The bytes of a `FixedString` without the zero bytes that pad it. */
fn trim_padding(bytes: &[u8]) -> &[u8] {
    let end = bytes.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
    &bytes[..end]
}

/** The signature of a conversion step. */
type KernelFn = dyn Fn(Value) -> Result<Option<Value>> + Send + Sync;

/**
 * One planned conversion step: a value of the step's source type in, the converted value
 * out. `Ok(None)` is a value that does not convert, which the nearest enclosing
 * `Nullable` target (or the caster) turns into NULL or a default; steps return it only
 * when the planner asked for it (the `OrNull` kind, or a `Nullable` result).
 *
 * The identity step holds no closure, so a composite whose elements need no conversion
 * keeps its value as it is.
 */
#[derive(Clone)]
struct Kernel(Option<Arc<KernelFn>>);

impl Kernel {
    /** The step that keeps the value. */
    const IDENTITY: Kernel = Kernel(None);

    /** A step from a closure. */
    fn new(f: impl Fn(Value) -> Result<Option<Value>> + Send + Sync + 'static) -> Kernel {
        Kernel(Some(Arc::new(f)))
    }

    /** A step that always converts. */
    fn map(f: impl Fn(Value) -> Value + Send + Sync + 'static) -> Kernel {
        Kernel::new(move |v| Ok(Some(f(v))))
    }

    /** A step that converts or fails with an error. */
    fn try_map(f: impl Fn(Value) -> Result<Value> + Send + Sync + 'static) -> Kernel {
        Kernel::new(move |v| f(v).map(Some))
    }

    /** A step whose result is `value` whatever the input. */
    fn constant(value: Value) -> Kernel {
        Kernel::map(move |_| value.clone())
    }

    /** A step that converts no value: every value becomes NULL in its `Nullable` target. */
    fn fail() -> Kernel {
        Kernel::new(|_| Ok(None))
    }

    fn is_identity(&self) -> bool {
        self.0.is_none()
    }

    fn run(&self, v: Value) -> Result<Option<Value>> {
        match &self.0 {
            None => Ok(Some(v)),
            Some(f) => f(v),
        }
    }
}

/** The engine's cast types, which the planner's steps differ by. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /** `CAST`: numbers wrap and saturate, and a value that does not convert is an error. */
    Cast,
    /** `checked_cast`: numbers must be exact, and a value that does not convert is an error. */
    Accurate,
    /** `checked_cast_or_null`: numbers must be exact, and a value that does not convert is `None`. */
    OrNull,
}

impl Kind {
    /** Whether a number must be exactly a value of its target. */
    fn accurate(self) -> bool {
        self != Kind::Cast
    }

    /** Whether a value that does not convert is `None` rather than an error. */
    fn or_null(self) -> bool {
        self == Kind::OrNull
    }
}

/**
 * The failure of a value: `None` when `null` (the value becomes NULL in its `Nullable`
 * target), the error otherwise.
 */
fn failure(null: bool, error: impl FnOnce() -> Error) -> Result<Option<Value>> {
    if null { Ok(None) } else { Err(error()) }
}

/** The `CANNOT_CONVERT_TYPE` error of a pair of types with no conversion. */
fn no_conversion(from: &DataType, to: &DataType) -> Error {
    Error::new(
        ErrorCode::CannotConvertType,
        format!("Conversion from {from} to {to} is not supported"),
    )
}

/** The `CANNOT_CONVERT_TYPE` error of a value that is not exactly a value of `to`. */
fn inexact(value: impl fmt::Display, to: &DataType) -> Error {
    Error::new(
        ErrorCode::CannotConvertType,
        format!("Value {value} cannot be safely converted into type {to}"),
    )
}

/**
 * The planner of one [`Caster`]: the cast type every step of it is planned for, and the
 * zone a number taken as a timestamp is read in.
 */
#[derive(Debug, Clone)]
struct Planner {
    kind: Kind,
    /** The zone of a number taken as a timestamp; the session zone when `None`. */
    zone: Option<TimeZone>,
}

impl Planner {
    /** The zone a number taken as a timestamp is read in. */
    fn timestamp_zone(&self) -> &TimeZone {
        TimeZone::or_session(self.zone.as_ref())
    }

    /**
     * The conversion from `from` to `to`, whole: `Dynamic` and `Variant` (`Geometry` among them) get
     * their own conversions, the other domains convert as the types they are views of,
     * and `LowCardinality` is dropped from both sides.
     *
     * # Errors
     *
     * `CANNOT_CONVERT_TYPE` (and the other plan errors of [`Caster::new`]) for a pair
     * with no conversion.
     */
    fn plan(&self, from: &DataType, to: &DataType) -> Result<Kernel> {
        if matches!(from, DataType::Dynamic { .. }) || matches!(to, DataType::Dynamic { .. }) {
            return composite::dynamic(self, from, to);
        }
        if is_variant(from) || is_variant(to) {
            return composite::variant(self, from, to);
        }
        if is_domain(from) || is_domain(to) {
            return self.plan(&from.storage_type(), &to.storage_type());
        }
        let (from, to) = (from.remove_low_cardinality(), to.remove_low_cardinality());
        if let DataType::Nullable(inner) = from
            && **inner == DataType::Nothing
        {
            // The type of a NULL literal: every value is NULL.
            if !to.is_nullable() {
                if self.kind.or_null() {
                    return Ok(Kernel::fail());
                }
                return Err(Error::new(
                    ErrorCode::CannotConvertType,
                    format!("Cannot convert NULL to the non-Nullable type {to}"),
                ));
            }
            return Ok(Kernel::constant(Value::Null));
        }
        self.remove_nullable(from, to)
    }

    /**
     * The conversion from `from` to `to` with `Nullable` dropped from both sides. Into a `Nullable` target, NULL stays NULL
     * and a value the base conversion cannot convert becomes NULL; from a `Nullable`
     * source into a non-`Nullable` target, NULL does not convert.
     */
    fn remove_nullable(&self, from: &DataType, to: &DataType) -> Result<Kernel> {
        let base = self.plan_base(
            from.remove_nullable(),
            to.remove_nullable(),
            to.is_nullable(),
        )?;
        if to.is_nullable() {
            if base.is_identity() {
                return Ok(Kernel::IDENTITY);
            }
            return Ok(Kernel::new(move |v| {
                if v.is_null() {
                    return Ok(Some(Value::Null));
                }
                Ok(Some(base.run(v)?.unwrap_or(Value::Null)))
            }));
        }
        if from.is_nullable() {
            let null = self.kind.or_null();
            let to = to.clone();
            return Ok(Kernel::new(move |v| {
                if v.is_null() {
                    return failure(null, || {
                        Error::new(
                            ErrorCode::CannotConvertType,
                            format!("Cannot convert NULL value to the non-Nullable type {to}"),
                        )
                    });
                }
                base.run(v)
            }));
        }
        Ok(base)
    }

    /**
     * The conversion between two base types, neither `Nullable` nor `LowCardinality` at
     * the top. `nullable_result` tells that the target is
     * the inside of a `Nullable`: a few conversions (text into a number, a date, an IP
     * address) then make a value that does not convert NULL in every mode.
     */
    fn plan_base(&self, from: &DataType, to: &DataType, nullable_result: bool) -> Result<Kernel> {
        if *from == DataType::UInt8 && *to == DataType::Bool {
            return Ok(Kernel::map(|v| {
                Value::UInt64((v.as_u64() != Some(0)) as u64)
            }));
        }
        if from == to {
            return Ok(Kernel::IDENTITY);
        }
        if *from == DataType::Nothing {
            // `Nothing` has no values; the step is never run.
            return Ok(Kernel::constant(to.default_value()));
        }
        if is_domain(from) || is_domain(to) {
            return self.plan(&from.storage_type(), &to.storage_type());
        }
        if let Some(kernel) = number::special_pair(self, from, to, nullable_result)? {
            return Ok(kernel);
        }
        match to {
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
            | DataType::Int256
            | DataType::Float16
            | DataType::BFloat16
            | DataType::Float32
            | DataType::Float64
            | DataType::Bool
            | DataType::Uuid
            | DataType::IPv4
            | DataType::IPv6
            | DataType::Date
            | DataType::Date32
            | DataType::DateTime(_)
            | DataType::Time => number::scalar(self, from, to, nullable_result),
            DataType::Decimal { .. } | DataType::DateTime64(..) | DataType::Time64(_) => {
                number::decimal(self, from, to, nullable_result)
            }
            DataType::Enum8(_) | DataType::Enum16(_) => number::enumeration(self, from, to),
            DataType::Interval(_) => number::interval(from, to),
            DataType::String => composite::to_string(from),
            DataType::FixedString(n) => composite::to_fixed_string(self, from, *n, nullable_result),
            DataType::Array(_) => composite::array(self, from, to),
            DataType::Tuple(_) => composite::tuple(self, from, to),
            DataType::Map(_) => composite::map(self, from, to),
            DataType::QBit(_) => composite::qbit(self, from, to),
            DataType::Json(_) => composite::json(from, to),
            DataType::AggregateFunction(_) => composite::aggregate_function(self, from, to),
            DataType::Bitmap => composite::bitmap(self, from, to),
            _ if self.kind.or_null() => Ok(Kernel::fail()),
            _ => Err(no_conversion(from, to)),
        }
    }
}

/** True for `Variant` and `Geometry`, the domain over one. */
fn is_variant(t: &DataType) -> bool {
    matches!(t, DataType::Variant(_) | DataType::Geo(GeoKind::Geometry))
}

/**
 * True for the domains, the types that are views of another type's values (see
 * [`DataType::storage_type`]): the geo types, `SimpleAggregateFunction`, and `Nested`.
 */
fn is_domain(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Geo(_) | DataType::SimpleAggregateFunction(_) | DataType::Nested(_)
    )
}
