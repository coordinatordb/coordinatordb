/*! Native bit operations over integers and byte strings. */

use coordinator_types::{DataType, Error, ErrorCode, Result, Value};

use crate::builtin::{Body, Call, body, standard_scalar};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{check_args, illegal_argument};

pub(crate) fn register(reg: &mut FunctionRegistry) {
    for name in ["bit_and", "bit_or", "bit_xor", "xor"] {
        reg.add_scalar(name, Arity::Exact(2), standard_scalar(binary_bits));
    }
    reg.add_scalar("bit_not", Arity::Exact(1), standard_scalar(bit_not));
    reg.add_scalar("bit_count", Arity::Exact(1), standard_scalar(bit_count));
    reg.add_scalar(
        "bit_shift_left",
        Arity::Exact(2),
        standard_scalar(|call, args| shift(call, args, true)),
    );
    reg.add_scalar(
        "bit_shift_right",
        Arity::Exact(2),
        standard_scalar(|call, args| shift(call, args, false)),
    );
}

#[derive(Clone, Copy)]
enum BitOperation {
    And,
    Or,
    Xor,
}

/** The width and signedness of an integer type accepted by bit functions. */
fn integer_type(ty: &DataType) -> Option<(u32, bool)> {
    Some(match ty {
        DataType::Bool | DataType::UInt8 => (8, false),
        DataType::UInt16 => (16, false),
        DataType::UInt32 => (32, false),
        DataType::UInt64 => (64, false),
        DataType::UInt128 => (128, false),
        DataType::UInt256 => (256, false),
        DataType::Int8 => (8, true),
        DataType::Int16 => (16, true),
        DataType::Int32 => (32, true),
        DataType::Int64 => (64, true),
        DataType::Int128 => (128, true),
        DataType::Int256 => (256, true),
        _ => return None,
    })
}

fn integer_type_of(width: u32, signed: bool) -> DataType {
    match (width, signed) {
        (8, false) => DataType::UInt8,
        (16, false) => DataType::UInt16,
        (32, false) => DataType::UInt32,
        (64, false) => DataType::UInt64,
        (128, false) => DataType::UInt128,
        (256, false) => DataType::UInt256,
        (8, true) => DataType::Int8,
        (16, true) => DataType::Int16,
        (32, true) => DataType::Int32,
        (64, true) => DataType::Int64,
        (128, true) => DataType::Int128,
        _ => DataType::Int256,
    }
}

/** The value as four little-endian limbs, sign-extended for signed input types. */
fn limbs(value: &Value, signed: bool) -> [u64; 4] {
    if signed {
        value.as_i256().unwrap_or_default().0
    } else {
        value.as_u256().unwrap_or_default().0
    }
}

/** Convert four limbs back to the bound result type without narrowing intermediate work. */
fn value_of(ty: &DataType, limbs: [u64; 4]) -> Value {
    let Some((width, _)) = integer_type(ty) else {
        return Value::UInt64(limbs[0]);
    };
    let mask = if width >= 64 {
        u64::MAX
    } else {
        (1u64 << width) - 1
    };
    let narrow = limbs[0] & mask;
    match ty {
        DataType::Bool
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Value::UInt64(narrow),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            Value::Int64(if width < 64 && narrow >> (width - 1) != 0 {
                (narrow | !mask) as i64
            } else {
                narrow as i64
            })
        }
        DataType::UInt128 => Value::UInt128([limbs[0], limbs[1]]),
        DataType::Int128 => Value::Int128([limbs[0], limbs[1]]),
        DataType::UInt256 => Value::UInt256(Box::new(coordinator_types::U256(limbs))),
        DataType::Int256 => Value::Int256(Box::new(coordinator_types::I256(limbs))),
        _ => unreachable!("bit functions bind only integer result types"),
    }
}

fn check_integer(name: &str, index: usize, ty: &DataType) -> Result<(u32, bool)> {
    integer_type(ty).ok_or_else(|| illegal_argument(name, index, ty))
}

fn binary_bits(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let (left_width, left_signed) = check_integer(&call.name, 0, &args[0])?;
    let (right_width, right_signed) = check_integer(&call.name, 1, &args[1])?;
    let operation = match call.name.as_ref() {
        "bit_and" => BitOperation::And,
        "bit_or" => BitOperation::Or,
        _ => BitOperation::Xor,
    };
    let result = integer_type_of(left_width.max(right_width), left_signed || right_signed);
    let value_type = result.clone();
    Ok((
        body(move |values| {
            let a = limbs(&values[0], left_signed);
            let b = limbs(&values[1], right_signed);
            let mut out = [0u64; 4];
            for i in 0..4 {
                out[i] = match operation {
                    BitOperation::And => a[i] & b[i],
                    BitOperation::Or => a[i] | b[i],
                    BitOperation::Xor => a[i] ^ b[i],
                };
            }
            Ok(value_of(&value_type, out))
        }),
        result,
    ))
}

fn bit_not(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let (width, signed) = check_integer(&call.name, 0, &args[0])?;
    let result = integer_type_of(width, signed);
    let value_type = result.clone();
    Ok((
        body(move |values| {
            let input = limbs(&values[0], signed);
            Ok(value_of(&value_type, input.map(|limb| !limb)))
        }),
        result,
    ))
}

fn bit_count(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let (width, signed) = check_integer(&call.name, 0, &args[0])?;
    Ok((
        body(move |values| {
            let mut input = limbs(&values[0], signed);
            for (index, limb) in input.iter_mut().enumerate() {
                let keep = (width as usize).saturating_sub(index * 64).min(64);
                *limb &= if keep == 64 {
                    u64::MAX
                } else {
                    (1u64 << keep) - 1
                };
            }
            let count = input.iter().map(|limb| limb.count_ones() as u64).sum();
            Ok(Value::UInt64(count))
        }),
        if width > 128 {
            DataType::UInt16
        } else {
            DataType::UInt8
        },
    ))
}

/** Read a nonnegative shift count, rejecting wide counts. */
fn shift_count(name: &str, value: &Value) -> Result<u64> {
    match value {
        Value::UInt64(n) => Ok(*n),
        Value::Int64(n) if *n >= 0 => Ok(*n as u64),
        Value::Int64(_) => Err(Error::new(
            ErrorCode::ArgumentOutOfBound,
            "The number of shift positions needs to be a non-negative value",
        )),
        _ => Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "{} is not implemented for big integers as second argument",
                name
            ),
        )),
    }
}

fn limbs_shl(input: [u64; 4], shift: u32) -> [u64; 4] {
    if shift >= 256 {
        return [0; 4];
    }
    let whole = (shift / 64) as usize;
    let bits = shift % 64;
    let mut out = [0u64; 4];
    for i in (whole..4).rev() {
        let source = i - whole;
        out[i] = input[source] << bits;
        if bits != 0 && source > 0 {
            out[i] |= input[source - 1] >> (64 - bits);
        }
    }
    out
}

fn limbs_shr(input: [u64; 4], shift: u32, signed: bool) -> [u64; 4] {
    let fill = if signed && input[3] >> 63 != 0 {
        u64::MAX
    } else {
        0
    };
    if shift >= 256 {
        return [fill; 4];
    }
    let whole = (shift / 64) as usize;
    let bits = shift % 64;
    let mut out = [fill; 4];
    for (i, limb) in out.iter_mut().enumerate().take(4 - whole) {
        let source = i + whole;
        let high = if source + 1 < 4 {
            input[source + 1]
        } else {
            fill
        };
        *limb = if bits == 0 {
            input[source]
        } else {
            (input[source] >> bits) | (high << (64 - bits))
        };
    }
    out
}

/** Shift the big-endian bit string, growing on the left only for a variable String. */
fn shift_string(input: &[u8], shift: u64, left: bool, fixed: Option<usize>) -> Result<Vec<u8>> {
    let total = 8u128 * input.len() as u128;
    if u128::from(shift) >= total {
        return Ok(match fixed {
            Some(n) => vec![0u8; n],
            None => Vec::new(),
        });
    }
    let whole = (shift / 8) as usize;
    let bits = (shift % 8) as u32;
    let out = match (left, fixed) {
        (true, None) => {
            let length = input
                .len()
                .checked_add(whole + usize::from(bits != 0))
                .ok_or_else(|| {
                    Error::new(ErrorCode::TooLargeStringSize, "shifted string is too large")
                })?;
            if length > 1 << 30 {
                return Err(Error::new(
                    ErrorCode::TooLargeStringSize,
                    "shifted string is too large",
                ));
            }
            let mut out = Vec::with_capacity(length);
            if bits == 0 {
                out.extend_from_slice(input);
            } else {
                let mut previous = 0u8;
                for &byte in input {
                    out.push((byte >> (8 - bits)) | previous);
                    previous = byte << bits;
                }
                out.push(previous);
            }
            out.resize(out.len() + whole, 0);
            out
        }
        (true, Some(n)) => {
            let mut out = vec![0u8; n];
            let kept = &input[whole..];
            for (i, &byte) in kept.iter().enumerate().take(n) {
                let next = kept
                    .get(i + 1)
                    .map_or(0, |&next| if bits == 0 { 0 } else { next >> (8 - bits) });
                out[i] = (byte << bits) | next;
            }
            out
        }
        (false, fixed) => {
            let kept = &input[..input.len() - whole];
            let mut out = Vec::with_capacity(fixed.unwrap_or(kept.len()));
            if fixed.is_some() {
                out.resize(whole, 0);
            }
            for (i, &byte) in kept.iter().enumerate() {
                let carry = if i == 0 || bits == 0 {
                    0
                } else {
                    kept[i - 1] << (8 - bits)
                };
                out.push((byte >> bits) | carry);
            }
            if let Some(n) = fixed {
                out.truncate(n);
                out.resize(n, 0);
            }
            out
        }
    };
    Ok(out)
}

fn shift(call: &Call, args: &[DataType], left: bool) -> Result<(Body, DataType)> {
    check_args(&call.name, &args[1..], |_, ty| {
        matches!(
            ty,
            DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt128
                | DataType::Int128
                | DataType::UInt256
                | DataType::Int256
        )
    })?;
    let name = call.name.clone();
    if let Some((width, signed)) = integer_type(&args[0]) {
        let result = integer_type_of(width, signed);
        let value_type = result.clone();
        return Ok((
            body(move |values| {
                let count = shift_count(&name, &values[1])?;
                if count >= u64::from(width) {
                    return Ok(value_of(&value_type, [0; 4]));
                }
                let input = limbs(&values[0], signed);
                let output = if left {
                    limbs_shl(input, count as u32)
                } else {
                    limbs_shr(input, count as u32, signed)
                };
                Ok(value_of(&value_type, output))
            }),
            result,
        ));
    }
    let result = args[0].clone();
    let fixed = match &args[0] {
        DataType::FixedString(n) => Some(*n as usize),
        DataType::String => None,
        ty => return Err(illegal_argument(&call.name, 0, ty)),
    };
    Ok((
        body(move |values| {
            let count = shift_count(&name, &values[1])?;
            let input = values[0].as_bytes().unwrap_or_default();
            Ok(Value::String(
                shift_string(input, count, left, fixed)?.into(),
            ))
        }),
        result,
    ))
}

#[cfg(test)]
mod tests {
    use coordinator_types::{DataType, ErrorCode, Value};

    use crate::testing::{Arg, call, column, s};

    fn int(n: i64) -> Arg {
        column("Int64", Value::Int64(n))
    }

    #[test]
    fn binary_and_unary_bit_operations_keep_native_types() {
        let (v, ty) = call(
            "bit_and",
            &[
                column("UInt8", Value::UInt64(3)),
                column("UInt16", Value::UInt64(2)),
            ],
        )
        .unwrap();
        assert_eq!((v, ty), (Value::UInt64(2), DataType::UInt16));
        let (v, ty) = call("bit_or", &[int(1), int(2)]).unwrap();
        assert_eq!((v, ty), (Value::Int64(3), DataType::Int64));
        let (v, ty) = call("bit_xor", &[int(7), int(3)]).unwrap();
        assert_eq!((v, ty), (Value::Int64(4), DataType::Int64));
        let (v, ty) = call("bit_not", &[column("Int8", Value::Int64(-1))]).unwrap();
        assert_eq!((v, ty), (Value::Int64(0), DataType::Int8));
        assert_eq!(call("bit_count", &[int(255)]).unwrap().0, Value::UInt64(8));
        // Bool widens to UInt8 so bitwise inversion/shifts never emit non-boolean Bool values.
        assert_eq!(
            call("bit_not", &[column("Bool", Value::UInt64(1))]).unwrap(),
            (Value::UInt64(254), DataType::UInt8)
        );
        assert_eq!(
            call(
                "bit_shift_left",
                &[column("Bool", Value::UInt64(1)), int(1)]
            )
            .unwrap(),
            (Value::UInt64(2), DataType::UInt8)
        );
        assert_eq!(
            call(
                "bit_shift_right",
                &[column("Bool", Value::UInt64(1)), int(0)]
            )
            .unwrap(),
            (Value::UInt64(1), DataType::UInt8)
        );
    }

    #[test]
    fn shifts_cover_signed_values_strings_and_bounds() {
        assert_eq!(
            call("bit_shift_left", &[column("Int8", Value::Int64(2)), int(3)])
                .unwrap()
                .0,
            Value::Int64(16)
        );
        assert_eq!(
            call(
                "bit_shift_right",
                &[column("Int8", Value::Int64(-8)), int(2)]
            )
            .unwrap()
            .0,
            Value::Int64(-2)
        );
        assert_eq!(
            call("bit_shift_left", &[s("abc"), int(4)]).unwrap().0,
            Value::string([0x06, 0x16, 0x26, 0x30])
        );
        assert_eq!(
            call("bit_shift_left", &[s("abc"), int(9)]).unwrap().0,
            Value::string([0x00, 0xC2, 0xC4, 0xC6, 0x00])
        );
        assert_eq!(
            call("bit_shift_left", &[s("abc"), int(24)]).unwrap().0,
            Value::string([])
        );
        assert_eq!(
            call(
                "bit_shift_left",
                &[column("FixedString(3)", Value::string("abc")), int(4)]
            )
            .unwrap()
            .0,
            Value::string([0x16, 0x26, 0x30])
        );
        assert_eq!(
            call(
                "bit_shift_left",
                &[column("FixedString(3)", Value::string("abc")), int(9)]
            )
            .unwrap()
            .0,
            Value::string([0xC4, 0xC6, 0x00])
        );
        assert_eq!(
            call("bit_shift_right", &[s("abc"), int(12)]).unwrap().0,
            Value::string([0x06, 0x16])
        );
        assert_eq!(
            call(
                "bit_shift_right",
                &[column("FixedString(3)", Value::string("abc")), int(12)]
            )
            .unwrap()
            .0,
            Value::string([0x00, 0x06, 0x16])
        );
        assert_eq!(
            call(
                "bit_shift_right",
                &[column("Int8", Value::Int64(-8)), int(8)]
            )
            .unwrap()
            .0,
            Value::Int64(0)
        );
        assert_eq!(
            call("bit_shift_left", &[int(1), int(-1)])
                .unwrap_err()
                .error_code(),
            ErrorCode::ArgumentOutOfBound
        );
    }
}
