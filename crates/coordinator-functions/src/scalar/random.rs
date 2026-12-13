/*! Native nondeterministic values backed by the statement's random context. */

use coordinator_types::{ArgType, DataType, Error, ErrorCode, FunctionDefaults, Result, Value};

use crate::builtin::{Body, Call, scalar};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{check_args, is_native_number};

pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_scalar(
        "random_uint32",
        Arity::Range(0, 1),
        scalar(RandomKind::Rand),
    );
    reg.add_scalar(
        "random_uint64",
        Arity::Range(0, 1),
        scalar(RandomKind::Rand64),
    );
    reg.add_scalar(
        "random_string",
        Arity::Range(1, 2),
        scalar(RandomKind::String),
    );
    reg.add_scalar(
        "random_fixed_string",
        Arity::Exact(1),
        scalar(RandomKind::FixedString),
    );
    reg.add_scalar(
        "random_printable_ascii",
        Arity::Range(1, 2),
        scalar(RandomKind::Printable),
    );
    reg.add_scalar(
        "generate_uuid_v4",
        Arity::Range(0, 1),
        scalar(RandomKind::Uuid),
    );
}

#[derive(Clone, Copy)]
enum RandomKind {
    Rand,
    Rand64,
    String,
    FixedString,
    Printable,
    Uuid,
}

impl crate::builtin::Builtin for RandomKind {
    fn defaults(&self, _: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
        match self {
            RandomKind::String | RandomKind::Printable => FunctionDefaults::fixed(DataType::String),
            _ => FunctionDefaults::none(),
        }
    }

    fn build(&self, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        match self {
            RandomKind::Rand | RandomKind::Rand64 => {
                let wide = matches!(self, RandomKind::Rand64);
                Ok((
                    Box::new(move |_, context| {
                        let value = context.random_i64();
                        Ok(Value::UInt64(if wide {
                            value as u64
                        } else {
                            value as u32 as u64
                        }))
                    }),
                    if wide {
                        DataType::UInt64
                    } else {
                        DataType::UInt32
                    },
                ))
            }
            RandomKind::Uuid => Ok((
                Box::new(|_, context| {
                    let mut bytes = [0u8; 16];
                    context.fill_random(&mut bytes);
                    bytes[6] = (bytes[6] & 0x0F) | 0x40;
                    bytes[8] = (bytes[8] & 0x3F) | 0x80;
                    Ok(Value::from_u128(u128::from_be_bytes(bytes)))
                }),
                DataType::Uuid,
            )),
            RandomKind::FixedString => {
                check_args(&call.name, args, |_, ty| {
                    matches!(
                        ty,
                        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
                    )
                })?;
                if !call.is_constant(0) {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        "First argument for function random_fixed_string must be constant",
                    ));
                }
                let Some(Value::UInt64(n)) = call.constant(0) else {
                    return Err(Error::new(
                        ErrorCode::IllegalTypeOfArgument,
                        "First argument for function random_fixed_string must be constant unsigned integer",
                    ));
                };
                let ty = DataType::fixed_string(*n)?;
                let n = *n as usize;
                Ok((
                    Box::new(move |_, context| {
                        let mut out = vec![0; n];
                        context.fill_random(&mut out);
                        Ok(Value::String(out.into()))
                    }),
                    ty,
                ))
            }
            RandomKind::String | RandomKind::Printable => {
                check_args(&call.name, &args[..1], |_, ty| is_native_number(ty))?;
                let printable = matches!(self, RandomKind::Printable);
                Ok((
                    Box::new(move |values, context| {
                        let n = length(&values[0]);
                        if n > 1 << 30 {
                            return Err(Error::new(
                                ErrorCode::TooLargeStringSize,
                                "Too large string size in random string function",
                            ));
                        }
                        let out = if printable {
                            let mut out = Vec::with_capacity(n);
                            let mut buf = [0u8; 1024];
                            while out.len() < n {
                                let take = (n - out.len()).min(buf.len() / 2);
                                let slice = &mut buf[..take * 2];
                                context.fill_random(slice);
                                for pair in slice.as_chunks::<2>().0 {
                                    let x = u16::from_le_bytes([pair[0], pair[1]]);
                                    out.push(32 + ((u32::from(x) * 95) >> 16) as u8);
                                }
                            }
                            out
                        } else {
                            let mut out = vec![0; n];
                            context.fill_random(&mut out);
                            out
                        };
                        Ok(Value::String(out.into()))
                    }),
                    DataType::String,
                ))
            }
        }
    }

    fn deterministic(&self) -> bool {
        false
    }
}

/** A native length as `getUInt` reads it: negative and huge values are rejected by the size cap. */
fn length(value: &Value) -> usize {
    match value {
        Value::UInt64(n) => *n as usize,
        Value::Int64(n) => *n as usize,
        Value::Float64(x) => *x as usize,
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use coordinator_types::{DataType, Value};

    use crate::testing::{Arg, call, column, constant};

    fn int(n: i64) -> Arg {
        crate::testing::column("Int64", Value::Int64(n))
    }

    #[test]
    fn random_numbers_and_strings_use_the_bound_context() {
        let (v, ty) = call("random_uint32", &[]).unwrap();
        assert_eq!((v, ty), (Value::UInt64(1), DataType::UInt32));
        let (v, ty) = call("random_uint64", &[]).unwrap();
        assert_eq!((v, ty), (Value::UInt64(1), DataType::UInt64));
        let (v, ty) = call("random_string", &[int(3)]).unwrap();
        assert_eq!((v, ty), (Value::string([0xAB; 3]), DataType::String));
        let (v, ty) = call(
            "random_fixed_string",
            &[constant("UInt8", Value::UInt64(2))],
        )
        .unwrap();
        assert_eq!(
            (v, ty),
            (Value::string([0xAB; 2]), DataType::FixedString(2))
        );
        let (v, ty) = call("random_printable_ascii", &[int(3)]).unwrap();
        assert_eq!((v, ty), (Value::string("___"), DataType::String));
    }

    #[test]
    fn uuid_has_version_four_and_rfc_variant_bits() {
        let (v, ty) = call("generate_uuid_v4", &[]).unwrap();
        assert_eq!(ty, DataType::Uuid);
        let bytes = v.as_u128().unwrap().to_be_bytes();
        assert_eq!(bytes[6] >> 4, 4);
        assert_eq!(bytes[8] >> 6, 0b10);
        assert!(
            call(
                "generate_uuid_v4",
                &[column("Nullable(Nothing)", Value::Null)]
            )
            .is_ok()
        );
    }

    #[test]
    fn random_printable_ascii_uses_independent_bytes_and_fixed_string_validates_size() {
        use coordinator_expr::FnContext;
        use coordinator_types::{ArgType, Collation, ErrorCode};

        struct Ramp(u8);
        impl FnContext for Ramp {
            fn now_unix_millis(&self) -> i64 {
                0
            }
            fn random_i64(&mut self) -> i64 {
                0
            }
            fn fill_random(&mut self, buf: &mut [u8]) {
                for b in buf {
                    *b = self.0;
                    self.0 = self.0.wrapping_add(17);
                }
            }
        }

        let reg = crate::FunctionRegistry::builtins();
        let func = reg.resolve_scalar("random_printable_ascii", 1).unwrap();
        let bound = func
            .bind(
                "random_printable_ascii",
                &[ArgType::column(&DataType::Int64)],
                Collation::Binary,
            )
            .unwrap();
        let mut ctx = Ramp(0);
        let value = bound.kernel.call(&[Value::Int64(8)], &mut ctx).unwrap();
        let bytes = value.as_bytes().unwrap();
        assert_eq!(bytes.len(), 8);
        assert!(bytes.iter().all(|b| (32..=126).contains(b)));
        assert_ne!(bytes[0], bytes[1]);
        assert_ne!(bytes[2], bytes[3]);

        assert_eq!(
            call(
                "random_fixed_string",
                &[constant("UInt8", Value::UInt64(0))]
            )
            .unwrap_err()
            .error_code(),
            ErrorCode::InvalidTypeDefinition
        );
    }
}
