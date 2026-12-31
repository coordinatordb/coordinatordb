/*! Native scalar hash functions and their typed binary input encoding. */

use std::num::Wrapping as W;

use coordinator_types::{ArgType, DataType, FunctionDefaults, Result, Value};
use md5::{Digest, Md5};
use sha1::Sha1;
use sha2::{Sha256, Sha512};
use twox_hash::XxHash64;

use crate::builtin::{Body, Call, scalar_with};
use crate::registry::{Arity, FunctionRegistry};
use crate::scalar::cityhash::{city_hash64, hash128to64};
use crate::signature::{check_args, is_string};

pub(crate) fn register(reg: &mut FunctionRegistry) {
    for name in ["cityhash64", "siphash64", "xxhash64"] {
        reg.add_scalar(name, Arity::Any, scalar_with(hash_defaults, hash_any));
    }
    for name in ["md5", "sha1", "sha256", "sha512"] {
        reg.add_scalar(name, Arity::Exact(1), scalar_with(hash_defaults, digest));
    }
}

#[derive(Clone, Copy)]
enum HashKind {
    City,
    Sip,
    Xx,
    Md5,
    Sha1,
    Sha256,
    Sha512,
}

fn hash_defaults(_: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
    FunctionDefaults {
        dynamic: None,
        ..FunctionDefaults::standard()
    }
}

fn kind_of(name: &str) -> HashKind {
    match name {
        "cityhash64" => HashKind::City,
        "siphash64" => HashKind::Sip,
        "xxhash64" => HashKind::Xx,
        "md5" => HashKind::Md5,
        "sha1" => HashKind::Sha1,
        "sha256" => HashKind::Sha256,
        "sha512" => HashKind::Sha512,
        _ => unreachable!(),
    }
}

fn hash_any(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let kind = kind_of(&call.name);
    let types = args.to_vec();
    Ok((
        Box::new(move |values, _| {
            let mut combined: Option<Vec<u8>> = None;
            for (ty, value) in types.iter().zip(values) {
                let base = ty.base();
                let bytes = if matches!(kind, HashKind::City) && is_integer_input(base) {
                    scalar_integer_hash(base, value).to_le_bytes().to_vec()
                } else {
                    hash_bytes(kind, &native_bytes(base, value)?)
                };
                combined = Some(match combined {
                    None => bytes,
                    Some(previous) => combine_hash(kind, &previous, &bytes),
                });
            }
            let value = combined.unwrap_or_else(|| vec![0; 8]);
            let bytes: [u8; 8] = value
                .get(..8)
                .and_then(|s| s.try_into().ok())
                .unwrap_or([0; 8]);
            Ok(Value::UInt64(u64::from_le_bytes(bytes)))
        }),
        DataType::UInt64,
    ))
}

fn digest(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, ty| {
        is_string(ty) || matches!(ty, DataType::IPv6)
    })?;
    let kind = kind_of(&call.name);
    let ty = args[0].clone();
    let result = match kind {
        HashKind::Md5 => DataType::FixedString(16),
        HashKind::Sha1 => DataType::FixedString(20),
        HashKind::Sha256 => DataType::FixedString(32),
        HashKind::Sha512 => DataType::FixedString(64),
        _ => unreachable!(),
    };
    Ok((
        Box::new(move |values, _| {
            let bytes = native_bytes(&ty, &values[0])?;
            Ok(Value::String(hash_bytes(kind, &bytes).into()))
        }),
        result,
    ))
}

pub(crate) fn is_integer_input(ty: &DataType) -> bool {
    ty.is_number()
        || ty.is_decimal()
        || ty.is_enum()
        || matches!(
            ty,
            DataType::Bool
                | DataType::Date
                | DataType::Date32
                | DataType::DateTime(_)
                | DataType::DateTime64(..)
                | DataType::Time
                | DataType::Time64(_)
                | DataType::Interval(_)
        )
}

fn scalar_integer_hash(ty: &DataType, value: &Value) -> u64 {
    integer_hash(ty, value, 0x4cf2_d2ba_ae6d_a887)
}

pub(crate) fn city_integer_hash(ty: &DataType, value: &Value) -> u64 {
    integer_hash(ty, value, 0)
}

fn integer_hash(ty: &DataType, value: &Value, salt: u64) -> u64 {
    match ty {
        DataType::Float16 => {
            let bits = coordinator_types::f16_from_f64(value.as_f64().unwrap_or_default()) as u64;
            int_hash64(bits ^ salt)
        }
        DataType::BFloat16 => {
            let bits = coordinator_types::bf16_from_f64(value.as_f64().unwrap_or_default()) as u64;
            int_hash64(bits ^ salt)
        }
        DataType::Float32 => {
            let bits = (value.as_f64().unwrap_or_default() as f32).to_bits() as u64;
            int_hash64(bits ^ salt)
        }
        DataType::Float64 => int_hash64(value.as_f64().unwrap_or_default().to_bits() ^ salt),
        _ => match value {
            Value::UInt64(n) => int_hash64(*n ^ salt),
            Value::Int64(n) => int_hash64((*n as u64) ^ salt),
            Value::UInt128(limbs) | Value::Int128(limbs) => {
                hash128to64(
                    W(int_hash64(limbs[1] ^ salt)),
                    W(int_hash64(limbs[0] ^ salt)),
                )
                .0
            }
            Value::UInt256(n) => {
                let low = hash128to64(W(int_hash64(n.0[1] ^ salt)), W(int_hash64(n.0[0] ^ salt))).0;
                let high =
                    hash128to64(W(int_hash64(n.0[3] ^ salt)), W(int_hash64(n.0[2] ^ salt))).0;
                hash128to64(W(high), W(low)).0
            }
            Value::Int256(n) => {
                let low = hash128to64(W(int_hash64(n.0[1] ^ salt)), W(int_hash64(n.0[0] ^ salt))).0;
                let high =
                    hash128to64(W(int_hash64(n.0[3] ^ salt)), W(int_hash64(n.0[2] ^ salt))).0;
                hash128to64(W(high), W(low)).0
            }
            _ => int_hash64(salt),
        },
    }
}

/** The engine's MurmurHash finalizer used for integer CityHash inputs. */
pub(crate) fn int_hash64(mut value: u64) -> u64 {
    value ^= value >> 33;
    value = value.wrapping_mul(0xff51afd7ed558ccd);
    value ^= value >> 33;
    value = value.wrapping_mul(0xc4ceb9fe1a85ec53);
    value ^ (value >> 33)
}

fn hash_bytes(kind: HashKind, bytes: &[u8]) -> Vec<u8> {
    match kind {
        HashKind::City => city_hash64(bytes).to_le_bytes().to_vec(),
        HashKind::Sip => coordinator_sql::sip_hash64(bytes).to_le_bytes().to_vec(),
        HashKind::Xx => XxHash64::oneshot(0, bytes).to_le_bytes().to_vec(),
        HashKind::Md5 => Md5::digest(bytes).to_vec(),
        HashKind::Sha1 => Sha1::digest(bytes).to_vec(),
        HashKind::Sha256 => Sha256::digest(bytes).to_vec(),
        HashKind::Sha512 => Sha512::digest(bytes).to_vec(),
    }
}

/** SipHash-2-4 shared with normalized-query hashing. */
pub(crate) fn sip_hash64(bytes: &[u8]) -> u64 {
    coordinator_sql::sip_hash64(bytes)
}

fn combine_hash(kind: HashKind, left: &[u8], right: &[u8]) -> Vec<u8> {
    if matches!(kind, HashKind::City | HashKind::Xx) {
        let left = u64::from_le_bytes([
            left[0], left[1], left[2], left[3], left[4], left[5], left[6], left[7],
        ]);
        let right = u64::from_le_bytes([
            right[0], right[1], right[2], right[3], right[4], right[5], right[6], right[7],
        ]);
        return hash128to64(W(left), W(right)).0.to_le_bytes().to_vec();
    }
    hash_bytes(kind, &[left, right].concat())
}

pub(crate) fn native_bytes(ty: &DataType, value: &Value) -> Result<Vec<u8>> {
    match ty {
        DataType::Nullable(inner) => {
            if value.is_null() {
                return Ok(vec![1]);
            }
            return native_bytes(inner, value);
        }
        DataType::LowCardinality(inner) => return native_bytes(inner, value),
        DataType::SimpleAggregateFunction(sig) => return native_bytes(&sig.args[0], value),
        _ => {}
    }
    if matches!(ty, DataType::String | DataType::FixedString(_)) {
        return Ok(value.as_bytes().unwrap_or_default().to_vec());
    }
    let mut out = Vec::new();
    match ty {
        DataType::Float16 => out.extend_from_slice(
            &coordinator_types::f16_from_f64(value.as_f64().unwrap_or_default()).to_le_bytes(),
        ),
        DataType::BFloat16 => out.extend_from_slice(
            &coordinator_types::bf16_from_f64(value.as_f64().unwrap_or_default()).to_le_bytes(),
        ),
        DataType::Float32 => {
            out.extend_from_slice(&(value.as_f64().unwrap_or_default() as f32).to_le_bytes())
        }
        DataType::Float64 => {
            out.extend_from_slice(&value.as_f64().unwrap_or_default().to_le_bytes())
        }
        DataType::Uuid | DataType::IPv6 => {
            out.extend_from_slice(&value.as_u128().unwrap_or_default().to_le_bytes())
        }
        DataType::Array(_)
        | DataType::Nested(_)
        | DataType::QBit(_)
        | DataType::Tuple(_)
        | DataType::Map(_)
        | DataType::Geo(_)
        | DataType::Variant(_)
        | DataType::Dynamic { .. }
        | DataType::Json(_)
        | DataType::AggregateFunction(_)
        | DataType::Bitmap => {
            coordinator_fileformat::value_codec::write_value(ty, value, &mut out)?;
        }
        _ => {
            let signed = matches!(
                ty,
                DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Int128
                    | DataType::Int256
                    | DataType::Date32
                    | DataType::DateTime64(..)
                    | DataType::Time
                    | DataType::Time64(_)
                    | DataType::Interval(_)
                    | DataType::Decimal { .. }
                    | DataType::Enum8(_)
                    | DataType::Enum16(_)
            );
            let limbs = if signed {
                value.as_i256().unwrap_or_default().0
            } else {
                value.as_u256().unwrap_or_default().0
            };
            let width = match ty {
                DataType::Bool | DataType::UInt8 | DataType::Int8 | DataType::Enum8(_) => 1,
                DataType::UInt16 | DataType::Int16 | DataType::Date | DataType::Enum16(_) => 2,
                DataType::UInt32
                | DataType::Int32
                | DataType::Date32
                | DataType::DateTime(_)
                | DataType::Time
                | DataType::IPv4 => 4,
                DataType::UInt64
                | DataType::Int64
                | DataType::DateTime64(..)
                | DataType::Time64(_)
                | DataType::Interval(_) => 8,
                DataType::UInt128 | DataType::Int128 => 16,
                DataType::UInt256 | DataType::Int256 => 32,
                DataType::Decimal { .. } => match ty.decimal_width() {
                    Some(coordinator_types::DecimalWidth::W32) => 4,
                    Some(coordinator_types::DecimalWidth::W64) => 8,
                    Some(coordinator_types::DecimalWidth::W128) => 16,
                    Some(coordinator_types::DecimalWidth::W256) => 32,
                    None => 0,
                },
                _ => 0,
            };
            let bytes: Vec<u8> = limbs.iter().flat_map(|limb| limb.to_le_bytes()).collect();
            out.extend_from_slice(&bytes[..width]);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use coordinator_types::{DataType, Value};

    use super::native_bytes;
    use crate::testing::{call, column, s, text, value};

    fn hex_of(_name: &str, value: Value) -> String {
        match value {
            Value::String(bytes) => bytes.iter().map(|b| format!("{b:02X}")).collect(),
            other => panic!("expected digest bytes, got {other:?}"),
        }
    }

    #[test]
    fn scalar_hashes_match_reference_values_and_types() {
        assert_eq!(
            value("cityhash64", &[s("Moscow")]),
            Value::UInt64(12507901496292878638)
        );
        assert_eq!(
            value("siphash64", &[s("x")]),
            Value::UInt64(6982149393400456965)
        );
        assert_eq!(
            value("xxhash64", &[s("x")]),
            Value::UInt64(6665539201184043299)
        );
        let (v, ty) = call("md5", &[s("x")]).unwrap();
        assert_eq!(ty, DataType::FixedString(16));
        assert_eq!(hex_of("md5", v), "9DD4E461268C8034F5C8564E155C67A6");
        let (v, ty) = call("sha1", &[s("x")]).unwrap();
        assert_eq!(ty, DataType::FixedString(20));
        assert_eq!(
            hex_of("sha1", v),
            "11F6AD8EC52A2984ABAAFD7C3B516503785C2072"
        );
        let (v, ty) = call("sha256", &[s("x")]).unwrap();
        assert_eq!(ty, DataType::FixedString(32));
        assert_eq!(
            hex_of("sha256", v),
            "2D711642B726B04401627CA9FBAC32F5C8530FB1903CC4DB02258717921A4881"
        );
        let (_, ty) = call("sha512", &[s("x")]).unwrap();
        assert_eq!(ty, DataType::FixedString(64));
    }

    #[test]
    fn city_hash_combines_arguments_and_integer_inputs_natively() {
        let (v, ty) = call("cityhash64", &[column("UInt8", Value::UInt64(1))]).unwrap();
        assert_eq!(ty, DataType::UInt64);
        let expected = value("cityhash64", &[s("1")]);
        assert_ne!(v, expected);
        let combined = value("cityhash64", &[s("a"), s("b")]);
        assert_ne!(combined, value("cityhash64", &[s("ab")]));
        assert_eq!(text("upper", &[s("hash")]), "HASH");

        // Negative signed integers must not collide with their bitwise complement, and
        // signed domains (Decimal, Date32, DateTime64) must hash their actual values.
        assert_ne!(
            value("cityhash64", &[column("Int64", Value::Int64(-1))]),
            value("cityhash64", &[column("Int64", Value::Int64(0))])
        );
        assert_ne!(
            value("cityhash64", &[column("Decimal(9, 2)", Value::Int64(100))]),
            value("cityhash64", &[column("Decimal(9, 2)", Value::Int64(200))])
        );
        assert_ne!(
            value("cityhash64", &[column("Date32", Value::Int64(10))]),
            value("cityhash64", &[column("Date32", Value::Int64(-10))])
        );

        // Negative Time values must not collapse with 00:00:00 in native_bytes/siphash64.
        assert_ne!(
            value("siphash64", &[column("Time", Value::Int64(-3600))]),
            value("siphash64", &[column("Time", Value::Int64(0))])
        );
        assert_ne!(
            value("siphash64", &[column("Time", Value::Int64(-3600))]),
            value("siphash64", &[column("Time", Value::Int64(-7200))])
        );

        // Geo and wrapped types must hash their actual payload instead of empty bytes.
        let p1 = Value::Tuple(Box::new([Value::Float64(1.0), Value::Float64(2.0)]));
        let p2 = Value::Tuple(Box::new([Value::Float64(3.0), Value::Float64(4.0)]));
        assert_ne!(
            value("cityhash64", &[column("Point", p1)]),
            value("cityhash64", &[column("Point", p2)])
        );
    }

    #[test]
    fn native_bytes_distinguishes_time_qbit_nested_and_geo_values() {
        let time_pos = column("Time", Value::Int64(3600));
        let time_neg = column("Time", Value::Int64(-3600));
        assert_eq!(
            native_bytes(&time_pos.ty, &time_pos.value).unwrap().len(),
            4
        );
        assert_ne!(
            value("siphash64", &[time_pos]),
            value("siphash64", &[time_neg])
        );

        let qbit_a = column(
            "QBit(Float32, 2)",
            Value::Array(Box::new([Value::Float64(1.0), Value::Float64(2.0)])),
        );
        let qbit_b = column(
            "QBit(Float32, 2)",
            Value::Array(Box::new([Value::Float64(3.0), Value::Float64(4.0)])),
        );
        assert_ne!(
            value("cityhash64", &[qbit_a]),
            value("cityhash64", &[qbit_b])
        );

        let nested_a = column(
            "Nested(k UInt32)",
            Value::Array(Box::new([Value::Tuple(Box::new([Value::UInt64(1)]))])),
        );
        let nested_b = column(
            "Nested(k UInt32)",
            Value::Array(Box::new([Value::Tuple(Box::new([Value::UInt64(2)]))])),
        );
        assert_ne!(
            value("xxhash64", &[nested_a]),
            value("xxhash64", &[nested_b])
        );
    }
}
