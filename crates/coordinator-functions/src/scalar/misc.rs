/*! Native NULL predicates, type utilities, and byte conversion functions. */
use crate::builtin::{Body, Call, body, scalar_with};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{check_args, is_native_number, is_string};
use coordinator_types::{ArgType, DataType, Error, ErrorCode, FunctionDefaults, Result, Value};

pub(crate) fn register(reg: &mut FunctionRegistry) {
    for name in ["current_database", "current_schema", "database"] {
        reg.add_scalar(
            name,
            Arity::Exact(0),
            crate::builtin::scalar(CurrentDatabase),
        );
    }
    reg.add_scalar(
        "current_user",
        Arity::Exact(0),
        crate::builtin::scalar(CurrentUser),
    );
    reg.add_scalar(
        "current_roles",
        Arity::Exact(0),
        crate::builtin::scalar(CurrentRoles),
    );
    reg.add_scalar("version", Arity::Exact(0), crate::builtin::scalar(Version));
    reg.add_scalar("uptime", Arity::Exact(0), crate::builtin::scalar(Uptime));
    reg.add_scalar(
        "host_name",
        Arity::Exact(0),
        crate::builtin::scalar(HostName),
    );
    reg.add_scalar(
        "connection_id",
        Arity::Exact(0),
        crate::builtin::scalar(ConnectionId),
    );
    reg.add_scalar(
        "is_null",
        Arity::Exact(1),
        scalar_with(sees_null, build_is_null),
    );
    reg.add_scalar(
        "is_not_null",
        Arity::Exact(1),
        scalar_with(sees_null, build_is_not_null),
    );
    reg.add_scalar(
        "identity",
        Arity::Exact(1),
        crate::builtin::scalar(Identity),
    );
    reg.add_scalar(
        "materialize",
        Arity::Exact(1),
        crate::builtin::scalar(Materialize),
    );
    reg.add_scalar("ignore", Arity::Any, crate::builtin::scalar(Ignore));
    reg.add_scalar(
        "throw_if",
        Arity::Range(1, 2),
        crate::builtin::scalar(ThrowIf),
    );
    reg.add_scalar(
        "is_constant",
        Arity::Exact(1),
        crate::builtin::scalar(IsConstant),
    );
    reg.add_scalar(
        "default_value_for_type",
        Arity::Exact(1),
        scalar_with(sees_null, default_value_of_type_name),
    );
    reg.add_scalar(
        "string_before_zero_byte",
        Arity::Exact(1),
        scalar_with(string_defaults, to_string_cut_to_zero),
    );
    reg.add_scalar(
        "assume_not_null",
        Arity::Exact(1),
        scalar_with(sees_null, assume_not_null),
    );
    reg.add_scalar(
        "to_nullable",
        Arity::Exact(1),
        scalar_with(sees_null, to_nullable),
    );
    reg.add_scalar(
        "is_nullable",
        Arity::Exact(1),
        crate::builtin::scalar(IsNullable),
    );
    reg.add_scalar(
        "is_zero_or_null",
        Arity::Exact(1),
        scalar_with(sees_null, is_zero_or_null),
    );
    reg.add_scalar(
        "is_finite",
        Arity::Exact(1),
        scalar_with(uint8_defaults, |c, a| {
            numeric_predicate(c, a, NumericPredicate::Finite)
        }),
    );
    reg.add_scalar(
        "is_infinite",
        Arity::Exact(1),
        scalar_with(uint8_defaults, |c, a| {
            numeric_predicate(c, a, NumericPredicate::Infinite)
        }),
    );
    reg.add_scalar(
        "is_nan",
        Arity::Exact(1),
        scalar_with(uint8_defaults, |c, a| {
            numeric_predicate(c, a, NumericPredicate::NaN)
        }),
    );
    reg.add_scalar(
        "hex_encode",
        Arity::Exact(1),
        scalar_with(string_defaults, hex),
    );
    reg.add_scalar(
        "hex_decode",
        Arity::Exact(1),
        scalar_with(string_defaults, unhex),
    );
    reg.add_scalar(
        "char",
        Arity::AtLeast(1),
        scalar_with(string_defaults, char),
    );
}

/** NULL predicates inspect the original value instead of propagating its NULL. */
fn sees_null(_: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
    FunctionDefaults::none()
}

/** Build `is_null`. */
fn build_is_null(_: &Call, _: &[DataType]) -> Result<(Body, DataType)> {
    Ok(null_predicate(false))
}

/** Build `is_not_null`. */
fn build_is_not_null(_: &Call, _: &[DataType]) -> Result<(Body, DataType)> {
    Ok(null_predicate(true))
}

/** The non-nullable `UInt8` result of `is_null` or its negation, `is_not_null`. */
fn null_predicate(negated: bool) -> (Body, DataType) {
    (
        body(move |v| Ok(Value::UInt64(u64::from(v[0].is_null() != negated)))),
        DataType::UInt8,
    )
}

fn string_defaults(_: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
    FunctionDefaults::fixed(DataType::String)
}
/** Append the uppercase hex of `bytes` to `out`. */
pub(crate) fn push_hex(out: &mut Vec<u8>, bytes: &[u8]) {
    out.reserve(bytes.len() * 2);
    for &b in bytes {
        out.extend_from_slice(&coordinator_types::hex_pair(b));
    }
}

/**
 * True for the types `hex_encode` takes: numbers of every kind,
 * `Bool`, `Decimal`, strings, `Date`, `DateTime`, `DateTime64`, `UUID`, the IP types,
 * and `AggregateFunction` states. Not `Date32`, `Time`, `Enum`, or composite types.
 */
fn takes_hex(t: &DataType) -> bool {
    t.is_number()
        || t.is_decimal()
        || t.is_string_or_fixed_string()
        || matches!(
            t,
            DataType::Bool
                | DataType::Date
                | DataType::DateTime(_)
                | DataType::DateTime64(..)
                | DataType::Uuid
                | DataType::IPv4
                | DataType::IPv6
                | DataType::AggregateFunction(_)
                | DataType::Bitmap
        )
}

/**
 * `hex_encode(X)`: the uppercase hex of `X`'s bytes. A string is
 * its bytes; an integer (and `Bool`, `Date`, `DateTime`, `IPv4`) is its big-endian
 * two's complement in its own width without leading zero bytes, at least one byte; a
 * float or a `Decimal` is its value's little-endian bytes in full; `UUID` and `IPv6`
 * are their 16 bytes in the order their text shows; an aggregate state is its bytes
 * (`hex_encode(sumState(to_uint64(5)))` is `0500000000000000`).
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for a type [`takes_hex`] refuses; for `DateTime64`, whose
 * type the engine accepts, when the call runs over a value.
 */
fn hex(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| takes_hex(t))?;
    let t = args[0].clone();
    if matches!(t, DataType::DateTime64(..)) {
        let message = format!("Illegal column {t} of argument of function {}", call.name);
        return Ok((
            body(move |_| {
                Err(Error::new(
                    ErrorCode::IllegalTypeOfArgument,
                    message.clone(),
                ))
            }),
            DataType::String,
        ));
    }
    let body = body(move |v| {
        let mut out = Vec::new();
        push_hex(&mut out, &hex_bytes(&t, &v[0]));
        Ok(Value::String(out.into()))
    });
    Ok((body, DataType::String))
}

/** The bytes `hex_encode` writes for `v`, a value of `t`; see [`hex`]. */
fn hex_bytes(t: &DataType, v: &Value) -> Vec<u8> {
    let le = |bytes: &[u8]| bytes.to_vec();
    match (t, v) {
        (DataType::Float16, Value::Float64(x)) => {
            le(&coordinator_types::f16_from_f64(*x).to_le_bytes())
        }
        (DataType::BFloat16, Value::Float64(x)) => {
            le(&coordinator_types::bf16_from_f64(*x).to_le_bytes())
        }
        (DataType::Float32, Value::Float64(x)) => le(&(*x as f32).to_le_bytes()),
        (DataType::Float64, Value::Float64(x)) => le(&x.to_le_bytes()),
        (DataType::Decimal { .. }, _) => {
            let full = le_bytes(v.as_i256().unwrap_or_default().0);
            let width = match t.decimal_width() {
                Some(coordinator_types::DecimalWidth::W32) => 4,
                Some(coordinator_types::DecimalWidth::W64) => 8,
                Some(coordinator_types::DecimalWidth::W128) => 16,
                _ => 32,
            };
            full[..width].to_vec()
        }
        (DataType::Uuid | DataType::IPv6, _) => {
            v.as_u128().unwrap_or_default().to_be_bytes().to_vec()
        }
        (DataType::String | DataType::FixedString(_), Value::String(bytes)) => bytes.to_vec(),
        (DataType::AggregateFunction(_), Value::AggState(bytes)) => bytes.to_vec(),
        (DataType::Bitmap, Value::Bitmap(bm)) => {
            let mut out = Vec::with_capacity(bm.encoded_len());
            bm.to_bytes(&mut out);
            out
        }
        _ => {
            // An integer: its two's complement in its width, big-endian, leading zero
            // bytes dropped.
            let (bits, be) = integer_be_bytes(t, v);
            let start = 32 - bits / 8;
            let digits = &be[start..];
            let first = digits
                .iter()
                .position(|b| *b != 0)
                .unwrap_or(digits.len() - 1);
            digits[first..].to_vec()
        }
    }
}

/** The width in bits of the integer type `t` (a domain over an integer included) and `v`'s 32 big-endian bytes in it. */
fn integer_be_bytes(t: &DataType, v: &Value) -> (usize, [u8; 32]) {
    let bits = match t {
        DataType::UInt8 | DataType::Int8 | DataType::Bool => 8,
        DataType::UInt16 | DataType::Int16 | DataType::Date => 16,
        DataType::UInt32 | DataType::Int32 | DataType::DateTime(_) | DataType::IPv4 => 32,
        DataType::UInt64 | DataType::Int64 => 64,
        DataType::UInt128 | DataType::Int128 => 128,
        _ => 256,
    };
    let n = match v {
        Value::UInt64(_) | Value::UInt128(_) | Value::UInt256(_) => {
            v.as_u256().unwrap_or_default().as_i256()
        }
        _ => v.as_i256().unwrap_or_default(),
    };
    let mut be = le_bytes(n.0);
    be.reverse();
    (bits, be)
}

/** The 32 little-endian bytes of a 256-bit integer's limbs, least significant first. */
fn le_bytes(limbs: [u64; 4]) -> [u8; 32] {
    let mut out = [0u8; 32];
    for (chunk, limb) in out.as_chunks_mut::<8>().0.iter_mut().zip(limbs) {
        *chunk = limb.to_le_bytes();
    }
    out
}

/**
 * `hex_decode(X)`: the bytes whose hex `X` is, the engine's way: each pair of characters is
 * one byte, the first character alone when their count is odd. A character that is not
 * a hex digit counts as 255, and a pair is `16 * high + low` cut to a byte, so text
 * that is not hex decodes without an error.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when `X` or `Y` is not a string.
 */
fn unhex(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| is_string(t))?;
    let body = body(|v| {
        let text = bytes(&v[0]);
        let digit = |c: u8| hex_nibble(c).map_or(0xFF, u32::from);
        let mut out = Vec::with_capacity(text.len().div_ceil(2));
        let (head, pairs) = text.split_at(text.len() % 2);
        if let [c] = head {
            out.push(digit(*c) as u8);
        }
        for [high, low] in pairs.as_chunks::<2>().0 {
            out.push((digit(*high) * 16 + digit(*low)) as u8);
        }
        Ok(Value::String(out.into()))
    });
    Ok((body, DataType::String))
}

/** The bytes of `v`, a value of a string type: its own bytes, empty for any other value. */
fn bytes(v: &Value) -> &[u8] {
    v.as_bytes().unwrap_or_default()
}

/** The value of one hex digit, or `None` if `b` is not `[0-9A-Fa-f]`. */
fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/**
 * `char(X, ...)`: one byte per argument, the argument's integer value cut to its low
 * byte (a float truncated toward zero and clamped to `Int64` first, NaN as 0), so
 * `char(65, 66)` is `AB` and `char(321)` is `A`. With no arguments, the empty string.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` for an argument that is not an integer, a float, or `Bool`.
 */
fn char(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| {
        t.is_number() || *t == DataType::Bool
    })?;
    let body = body(|v| {
        let byte = |v: &Value| match v {
            Value::UInt64(n) => *n as u8,
            Value::Int64(n) => *n as u8,
            // `as` truncates toward zero, clamps to the range, and maps NaN to 0.
            Value::Float64(x) => *x as i64 as u8,
            Value::UInt128(_) | Value::UInt256(_) => {
                v.as_u256().unwrap_or_default().low_u64() as u8
            }
            _ => v.as_i256().unwrap_or_default().low_i64() as u8,
        };
        Ok(Value::String(v.iter().map(byte).collect()))
    });
    Ok((body, DataType::String))
}

/** The defaults of a function whose result is always a `UInt8` for accepted inputs. */
fn uint8_defaults(_: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
    FunctionDefaults::fixed(DataType::UInt8)
}

struct Identity;
impl crate::builtin::Builtin for Identity {
    fn build(&self, _: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        Ok((body(|v| Ok(v[0].clone())), args[0].clone()))
    }

    fn allow_constant_folding(&self) -> bool {
        false
    }
}

struct Materialize;
impl crate::builtin::Builtin for Materialize {
    fn defaults(&self, _: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
        FunctionDefaults::none()
    }

    fn build(&self, _: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        Ok((body(|v| Ok(v[0].clone())), args[0].clone()))
    }

    fn allow_constant_folding(&self) -> bool {
        false
    }
}

struct Ignore;
impl crate::builtin::Builtin for Ignore {
    fn defaults(&self, _: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
        FunctionDefaults::none()
    }

    fn build(&self, _: &Call, _: &[DataType]) -> Result<(Body, DataType)> {
        Ok((body(|_| Ok(Value::UInt64(0))), DataType::UInt8))
    }

    fn allow_constant_folding(&self) -> bool {
        false
    }
}

struct ThrowIf;
impl crate::builtin::Builtin for ThrowIf {
    fn defaults(&self, _: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
        FunctionDefaults::fixed(DataType::UInt8)
    }

    fn build(&self, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        check_args(&call.name, args, |i, ty| {
            (i == 0 && is_native_number(ty)) || (i == 1 && *ty == DataType::String)
        })?;
        let dynamic_message = args.len() == 2 && !call.is_constant(1);
        Ok((
            body(move |v| {
                if dynamic_message {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        "Second argument for function throw_if must be constant String",
                    ));
                }
                if nonzero(&v[0]) {
                    let message = if let Some(Value::String(text)) = v.get(1) {
                        String::from_utf8_lossy(text).into_owned()
                    } else {
                        "Value passed to 'throw_if' function is non-zero".to_string()
                    };
                    Err(Error::new(
                        ErrorCode::FunctionThrowIfValueIsNonZero,
                        message,
                    ))
                } else {
                    Ok(Value::UInt64(0))
                }
            }),
            DataType::UInt8,
        ))
    }

    fn allow_constant_folding(&self) -> bool {
        false
    }
}

/** Whether a native numeric value has any nonzero bit, including `-0.0` and NaNs. */
fn nonzero(v: &Value) -> bool {
    match v {
        Value::UInt64(n) => *n != 0,
        Value::Int64(n) => *n != 0,
        Value::Float64(x) => x.to_bits() != 0,
        Value::UInt128(limbs) | Value::Int128(limbs) => *limbs != [0, 0],
        Value::UInt256(n) => !n.is_zero(),
        Value::Int256(n) => !n.is_zero(),
        _ => false,
    }
}

struct IsConstant;
impl crate::builtin::Builtin for IsConstant {
    fn defaults(&self, _: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
        FunctionDefaults::none()
    }

    fn build(&self, call: &Call, _: &[DataType]) -> Result<(Body, DataType)> {
        let constant = call.is_constant(0);
        Ok((
            body(move |_| Ok(Value::UInt64(u64::from(constant)))),
            DataType::UInt8,
        ))
    }

    fn deterministic(&self) -> bool {
        false
    }

    fn allow_constant_folding(&self) -> bool {
        false
    }
}

struct IsNullable;
impl crate::builtin::Builtin for IsNullable {
    fn defaults(&self, _: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
        FunctionDefaults::none()
    }

    fn build(&self, _: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        let nullable = nullable_type(&args[0]);
        Ok((
            body(move |_| Ok(Value::UInt64(u64::from(nullable)))),
            DataType::UInt8,
        ))
    }

    fn constant_value(&self, args: &[ArgType<'_>]) -> Option<Value> {
        Some(Value::UInt64(u64::from(nullable_type(args[0].ty))))
    }
}

/** Whether the type's top-level representation accepts NULL. */
fn nullable_type(ty: &DataType) -> bool {
    match ty {
        DataType::Nullable(_) => true,
        DataType::LowCardinality(inner) => nullable_type(inner),
        _ => false,
    }
}

fn default_value_of_type_name(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, ty| *ty == DataType::String)?;
    let Some(Value::String(name)) = call.constant(0) else {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "The argument of function default_value_for_type must be a constant String",
        ));
    };
    let ty = DataType::from_name(&String::from_utf8_lossy(name))?;
    let value = ty.default_value();
    Ok((body(move |_| Ok(value.clone())), ty))
}

fn to_string_cut_to_zero(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, ty| is_string(ty))?;
    Ok((
        body(|v| {
            let text = bytes(&v[0]);
            let end = text.iter().position(|&b| b == 0).unwrap_or(text.len());
            Ok(Value::string(&text[..end]))
        }),
        DataType::String,
    ))
}

/** Remove only the outer nullable representation, preserving nested and LowCardinality types. */
fn not_nullable_type(ty: &DataType) -> DataType {
    match ty {
        DataType::Nullable(inner) => inner.as_ref().clone(),
        DataType::LowCardinality(inner) => {
            DataType::LowCardinality(Box::new(not_nullable_type(inner)).into())
        }
        _ => ty.clone(),
    }
}

fn assume_not_null(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let only_null = args[0].is_only_null() && !matches!(args[0], DataType::Nothing);
    let result = not_nullable_type(&args[0]);
    let default = result.default_value();
    let error = crate::signature::illegal_argument(&call.name, 0, &args[0]);
    Ok((
        body(move |v| {
            if only_null {
                Err(error.clone())
            } else if v[0].is_null() {
                Ok(default.clone())
            } else {
                Ok(v[0].clone())
            }
        }),
        result,
    ))
}

fn to_nullable(_: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    Ok((body(|v| Ok(v[0].clone())), args[0].make_nullable()))
}

fn is_zero_or_null(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let plain = args[0].remove_nullable();
    if !is_native_number(plain) && !matches!(plain, DataType::Nothing) {
        return Err(crate::signature::illegal_argument(&call.name, 0, plain));
    }
    Ok((
        body(|v| {
            let zero = match &v[0] {
                Value::Null => true,
                Value::UInt64(n) => *n == 0,
                Value::Int64(n) => *n == 0,
                Value::Float64(x) => *x == 0.0,
                _ => false,
            };
            Ok(Value::UInt64(u64::from(zero)))
        }),
        DataType::UInt8,
    ))
}

#[derive(Clone, Copy)]
enum NumericPredicate {
    Finite,
    Infinite,
    NaN,
}

fn numeric_predicate(
    call: &Call,
    args: &[DataType],
    predicate: NumericPredicate,
) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, ty| {
        ty.is_number() || ty.is_decimal() || *ty == DataType::Bool
    })?;
    Ok((
        body(move |v| {
            let answer = match (&v[0], predicate) {
                (Value::Float64(x), NumericPredicate::Finite) => x.is_finite(),
                (Value::Float64(x), NumericPredicate::Infinite) => x.is_infinite(),
                (Value::Float64(x), NumericPredicate::NaN) => x.is_nan(),
                (_, NumericPredicate::Finite) => true,
                _ => false,
            };
            Ok(Value::UInt64(u64::from(answer)))
        }),
        DataType::UInt8,
    ))
}

#[cfg(test)]
mod tests;

struct CurrentDatabase;
impl crate::builtin::Builtin for CurrentDatabase {
    fn build(&self, _: &Call, _: &[DataType]) -> Result<(Body, DataType)> {
        Ok((
            Box::new(|_, context| Ok(Value::string(context.current_database()))),
            DataType::String,
        ))
    }
    fn deterministic(&self) -> bool {
        false
    }
    fn statement_constant(&self) -> bool {
        true
    }
}

struct CurrentUser;
impl crate::builtin::Builtin for CurrentUser {
    fn build(&self, _: &Call, _: &[DataType]) -> Result<(Body, DataType)> {
        Ok((
            Box::new(|_, context| Ok(Value::string(context.current_user()))),
            DataType::String,
        ))
    }
    fn deterministic(&self) -> bool {
        false
    }
    fn statement_constant(&self) -> bool {
        true
    }
}

struct CurrentRoles;
impl crate::builtin::Builtin for CurrentRoles {
    fn build(&self, _: &Call, _: &[DataType]) -> Result<(Body, DataType)> {
        Ok((
            Box::new(|_, context| {
                let roles = context
                    .current_roles()
                    .iter()
                    .map(|role| Value::string(role.as_str()))
                    .collect();
                Ok(Value::Array(roles))
            }),
            DataType::Array(std::sync::Arc::new(DataType::String)),
        ))
    }
    fn deterministic(&self) -> bool {
        false
    }
    fn statement_constant(&self) -> bool {
        true
    }
}

struct Version;
impl crate::builtin::Builtin for Version {
    fn build(&self, _: &Call, _: &[DataType]) -> Result<(Body, DataType)> {
        Ok((
            Box::new(|_, context| Ok(Value::string(context.server_version()))),
            DataType::String,
        ))
    }
    fn deterministic(&self) -> bool {
        false
    }
    fn statement_constant(&self) -> bool {
        true
    }
}

struct Uptime;
impl crate::builtin::Builtin for Uptime {
    fn build(&self, _: &Call, _: &[DataType]) -> Result<(Body, DataType)> {
        Ok((
            Box::new(|_, context| Ok(Value::UInt64(context.uptime_seconds()))),
            DataType::UInt64,
        ))
    }
    fn deterministic(&self) -> bool {
        false
    }
    fn statement_constant(&self) -> bool {
        true
    }
}

struct HostName;
impl crate::builtin::Builtin for HostName {
    fn build(&self, _: &Call, _: &[DataType]) -> Result<(Body, DataType)> {
        Ok((
            Box::new(|_, context| Ok(Value::string(context.host_name()))),
            DataType::String,
        ))
    }
    fn deterministic(&self) -> bool {
        false
    }
    fn statement_constant(&self) -> bool {
        true
    }
}

struct ConnectionId;
impl crate::builtin::Builtin for ConnectionId {
    fn build(&self, _: &Call, _: &[DataType]) -> Result<(Body, DataType)> {
        Ok((
            Box::new(|_, context| Ok(Value::from_u128(context.connection_id()))),
            DataType::Uuid,
        ))
    }
    fn deterministic(&self) -> bool {
        false
    }
    fn statement_constant(&self) -> bool {
        true
    }
}
