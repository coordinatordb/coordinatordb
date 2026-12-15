/*! Native nondeterministic values backed by the statement's random context. */

mod distributions;

use coordinator_types::{
    ArgType, CastMode, Caster, DataType, Error, ErrorCode, FunctionDefaults, Result, Value,
};

use crate::builtin::{Body, Call, scalar};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{check_args, is_native_number, is_numeric};
use distributions::{
    BernoulliParams, BinomialParams, ExponentialParams, NormalParams, PoissonParams, UniformParams,
    ZipfParams, next_unit_f64,
};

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
        "random_float64",
        Arity::Range(0, 1),
        scalar(RandomKind::Float64),
    );
    reg.add_scalar(
        "random_uniform",
        Arity::Range(2, 3),
        scalar(RandomKind::Uniform),
    );
    reg.add_scalar("random_normal", Arity::Exact(0), scalar(RandomKind::Normal));
    reg.add_scalar(
        "random_normal",
        Arity::Range(2, 3),
        scalar(RandomKind::Normal),
    );
    reg.add_scalar(
        "random_exponential",
        Arity::Range(1, 2),
        scalar(RandomKind::Exponential),
    );
    reg.add_scalar(
        "random_poisson",
        Arity::Range(1, 2),
        scalar(RandomKind::Poisson),
    );
    reg.add_scalar(
        "random_bernoulli",
        Arity::Range(1, 2),
        scalar(RandomKind::Bernoulli),
    );
    reg.add_scalar(
        "random_binomial",
        Arity::Range(2, 3),
        scalar(RandomKind::Binomial),
    );
    reg.add_scalar("random_zipf", Arity::Range(2, 3), scalar(RandomKind::Zipf));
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
    Float64,
    Uniform,
    Normal,
    Exponential,
    Poisson,
    Bernoulli,
    Binomial,
    Zipf,
    String,
    FixedString,
    Printable,
    Uuid,
}

impl crate::builtin::Builtin for RandomKind {
    fn defaults(&self, _: &Call, _: &[ArgType<'_>]) -> FunctionDefaults {
        match self {
            RandomKind::String | RandomKind::Printable => FunctionDefaults::fixed(DataType::String),
            RandomKind::Uniform | RandomKind::Normal | RandomKind::Exponential => {
                FunctionDefaults::fixed(DataType::Float64)
            }
            RandomKind::Poisson | RandomKind::Binomial | RandomKind::Zipf => {
                FunctionDefaults::fixed(DataType::UInt64)
            }
            RandomKind::Bernoulli => FunctionDefaults::fixed(DataType::UInt8),
            RandomKind::Rand
            | RandomKind::Rand64
            | RandomKind::Float64
            | RandomKind::FixedString
            | RandomKind::Uuid => FunctionDefaults::none(),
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
            RandomKind::Float64 => Ok((
                Box::new(|_, context| Ok(Value::Float64(next_unit_f64(context)))),
                DataType::Float64,
            )),
            RandomKind::Uniform => {
                check_args(&call.name, &args[..2], |_, ty| is_numeric(ty))?;
                let min_cast = float_caster(&args[0])?;
                let max_cast = float_caster(&args[1])?;
                if let (Some(min), Some(max)) = (
                    constant_f64(call, 0, &min_cast),
                    constant_f64(call, 1, &max_cast),
                ) && let Ok(params) = UniformParams::new(min, max)
                {
                    return Ok((
                        Box::new(move |_, context| Ok(Value::Float64(params.sample(context)))),
                        DataType::Float64,
                    ));
                }
                Ok((
                    Box::new(move |values, context| {
                        let min = as_f64(&min_cast.cast(values[0].clone())?);
                        let max = as_f64(&max_cast.cast(values[1].clone())?);
                        let params = UniformParams::new(min, max)?;
                        Ok(Value::Float64(params.sample(context)))
                    }),
                    DataType::Float64,
                ))
            }
            RandomKind::Normal => {
                if args.is_empty() {
                    return Ok((
                        Box::new(|_, context| {
                            Ok(Value::Float64(NormalParams::STANDARD.sample(context)))
                        }),
                        DataType::Float64,
                    ));
                }
                check_args(&call.name, &args[..2], |_, ty| is_numeric(ty))?;
                let mean_cast = float_caster(&args[0])?;
                let std_cast = float_caster(&args[1])?;
                if let (Some(mean), Some(stddev)) = (
                    constant_f64(call, 0, &mean_cast),
                    constant_f64(call, 1, &std_cast),
                ) && let Ok(params) = NormalParams::new(mean, stddev)
                {
                    return Ok((
                        Box::new(move |_, context| Ok(Value::Float64(params.sample(context)))),
                        DataType::Float64,
                    ));
                }
                Ok((
                    Box::new(move |values, context| {
                        let mean = as_f64(&mean_cast.cast(values[0].clone())?);
                        let stddev = as_f64(&std_cast.cast(values[1].clone())?);
                        let params = NormalParams::new(mean, stddev)?;
                        Ok(Value::Float64(params.sample(context)))
                    }),
                    DataType::Float64,
                ))
            }
            RandomKind::Exponential => {
                check_args(&call.name, &args[..1], |_, ty| is_numeric(ty))?;
                let lambda_cast = float_caster(&args[0])?;
                if let Some(lambda) = constant_f64(call, 0, &lambda_cast)
                    && let Ok(params) = ExponentialParams::new(lambda)
                {
                    return Ok((
                        Box::new(move |_, context| Ok(Value::Float64(params.sample(context)))),
                        DataType::Float64,
                    ));
                }
                Ok((
                    Box::new(move |values, context| {
                        let lambda = as_f64(&lambda_cast.cast(values[0].clone())?);
                        let params = ExponentialParams::new(lambda)?;
                        Ok(Value::Float64(params.sample(context)))
                    }),
                    DataType::Float64,
                ))
            }
            RandomKind::Poisson => {
                check_args(&call.name, &args[..1], |_, ty| is_numeric(ty))?;
                let lambda_cast = float_caster(&args[0])?;
                if let Some(lambda) = constant_f64(call, 0, &lambda_cast)
                    && let Ok(params) = PoissonParams::new(lambda)
                {
                    return Ok((
                        Box::new(move |_, context| Ok(Value::UInt64(params.sample(context)))),
                        DataType::UInt64,
                    ));
                }
                Ok((
                    Box::new(move |values, context| {
                        let lambda = as_f64(&lambda_cast.cast(values[0].clone())?);
                        let params = PoissonParams::new(lambda)?;
                        Ok(Value::UInt64(params.sample(context)))
                    }),
                    DataType::UInt64,
                ))
            }
            RandomKind::Bernoulli => {
                check_args(&call.name, &args[..1], |_, ty| is_numeric(ty))?;
                let p_cast = float_caster(&args[0])?;
                if let Some(p) = constant_f64(call, 0, &p_cast)
                    && let Ok(params) = BernoulliParams::new(p)
                {
                    return Ok((
                        Box::new(move |_, context| {
                            Ok(Value::UInt64(u64::from(params.sample(context))))
                        }),
                        DataType::UInt8,
                    ));
                }
                Ok((
                    Box::new(move |values, context| {
                        let p = as_f64(&p_cast.cast(values[0].clone())?);
                        let params = BernoulliParams::new(p)?;
                        Ok(Value::UInt64(u64::from(params.sample(context))))
                    }),
                    DataType::UInt8,
                ))
            }
            RandomKind::Binomial => {
                check_args(&call.name, &args[..1], |_, ty| is_int64_like(ty))?;
                check_args(&call.name, &args[1..2], |_, ty| is_numeric(ty))?;
                let p_cast = float_caster(&args[1])?;
                if let (Some(n), Some(p)) = (
                    constant_non_negative_u64(call, 0),
                    constant_f64(call, 1, &p_cast),
                ) && let Ok(params) = BinomialParams::new(n, p)
                {
                    return Ok((
                        Box::new(move |_, context| Ok(Value::UInt64(params.sample(context)))),
                        DataType::UInt64,
                    ));
                }
                Ok((
                    Box::new(move |values, context| {
                        let n = as_non_negative_u64(&values[0], "random_binomial")?;
                        let p = as_f64(&p_cast.cast(values[1].clone())?);
                        let params = BinomialParams::new(n, p)?;
                        Ok(Value::UInt64(params.sample(context)))
                    }),
                    DataType::UInt64,
                ))
            }
            RandomKind::Zipf => {
                check_args(&call.name, &args[..1], |_, ty| is_numeric(ty))?;
                check_args(&call.name, &args[1..2], |_, ty| is_int64_like(ty))?;
                let s_cast = float_caster(&args[0])?;
                if let (Some(s), Some(n)) = (
                    constant_f64(call, 0, &s_cast),
                    constant_non_negative_u64(call, 1),
                ) && let Ok(params) = ZipfParams::new(s, n)
                {
                    return Ok((
                        Box::new(move |_, context| Ok(Value::UInt64(params.sample(context)))),
                        DataType::UInt64,
                    ));
                }
                Ok((
                    Box::new(move |values, context| {
                        let s = as_f64(&s_cast.cast(values[0].clone())?);
                        let n = as_non_negative_u64(&values[1], "random_zipf")?;
                        let params = ZipfParams::new(s, n)?;
                        Ok(Value::UInt64(params.sample(context)))
                    }),
                    DataType::UInt64,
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

fn float_caster(ty: &DataType) -> Result<Caster> {
    Caster::new(ty, &DataType::Float64, CastMode::Cast)
}

fn as_f64(value: &Value) -> f64 {
    match value {
        Value::Float64(x) => *x,
        _ => 0.0,
    }
}

fn constant_f64(call: &Call, index: usize, caster: &Caster) -> Option<f64> {
    let value = call.constant(index)?;
    match value {
        Value::UInt64(_)
        | Value::Int64(_)
        | Value::Float64(_)
        | Value::UInt128(_)
        | Value::Int128(_)
        | Value::UInt256(_)
        | Value::Int256(_) => match caster.cast(value.clone()).ok()? {
            Value::Float64(x) => Some(x),
            _ => None,
        },
        _ => None,
    }
}

fn is_int64_like(ty: &DataType) -> bool {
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
    )
}

fn as_non_negative_u64(value: &Value, name: &str) -> Result<u64> {
    match value {
        Value::UInt64(n) => Ok(*n),
        Value::Int64(n) if *n >= 0 => Ok(*n as u64),
        _ => Err(Error::new(
            ErrorCode::ArgumentOutOfBound,
            format!("{name} requires a non-negative integer count"),
        )),
    }
}

fn constant_non_negative_u64(call: &Call, index: usize) -> Option<u64> {
    match call.constant(index)? {
        Value::UInt64(n) => Some(*n),
        Value::Int64(n) if *n >= 0 => Some(*n as u64),
        _ => None,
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

    struct PcgCtx(rand_pcg::Pcg64Mcg);

    impl PcgCtx {
        fn seeded(seed: u128) -> Self {
            Self(rand_pcg::Pcg64Mcg::new(seed))
        }

        fn next_u64(&mut self) -> u64 {
            use rand_pcg::rand_core::Rng;
            self.0.next_u64()
        }
    }

    impl coordinator_expr::FnContext for PcgCtx {
        fn now_unix_millis(&self) -> i64 {
            0
        }

        fn random_i64(&mut self) -> i64 {
            self.next_u64() as i64
        }

        fn fill_random(&mut self, buf: &mut [u8]) {
            for chunk in buf.chunks_mut(8) {
                let bytes = self.next_u64().to_le_bytes();
                chunk.copy_from_slice(&bytes[..chunk.len()]);
            }
        }
    }

    #[test]
    fn ln_gamma_matches_exact_values() {
        let cases = [
            (0.5, 0.5 * std::f64::consts::PI.ln()),
            (1.0, 0.0),
            (2.0, 0.0),
            (6.0, 120.0_f64.ln()),
            (10.0, 362_880.0_f64.ln()),
        ];
        for (x, want) in cases {
            let got = super::distributions::ln_gamma(x);
            assert!(
                (got - want).abs() < 1e-12,
                "ln_gamma({x}) = {got}, want {want}"
            );
        }
    }

    #[test]
    fn random_distributions_validate_bounds_and_edge_cases() {
        use coordinator_types::ErrorCode;

        let f = |x: f64| constant("Float64", Value::Float64(x));
        let u = |n: u64| constant("UInt64", Value::UInt64(n));

        // random_float64 ignores dummy arg including NULL.
        let (v, ty) = call(
            "random_float64",
            &[column("Nullable(Nothing)", Value::Null)],
        )
        .unwrap();
        assert_eq!(ty, DataType::Float64);
        assert!(matches!(v, Value::Float64(x) if (0.0..1.0).contains(&x)));

        // random_uniform edge cases & errors.
        assert_eq!(
            call("random_uniform", &[f(5.0), f(5.0)]).unwrap(),
            (Value::Float64(5.0), DataType::Float64)
        );
        assert_eq!(
            call("random_uniform", &[f(10.0), f(5.0)])
                .unwrap_err()
                .error_code(),
            ErrorCode::ArgumentOutOfBound
        );
        assert_eq!(
            call("random_uniform", &[f(f64::NAN), f(1.0)])
                .unwrap_err()
                .error_code(),
            ErrorCode::ArgumentOutOfBound
        );
        assert_eq!(
            call("random_uniform", &[f(f64::NEG_INFINITY), f(1.0)])
                .unwrap_err()
                .error_code(),
            ErrorCode::ArgumentOutOfBound
        );
        // Very wide finite range should not produce NaN/Inf.
        let (wide, _) = call("random_uniform", &[f(-1e308), f(1e308)]).unwrap();
        assert!(matches!(wide, Value::Float64(x) if x.is_finite()));

        // random_normal edge cases & errors.
        assert_eq!(
            call("random_normal", &[f(42.0), f(0.0)]).unwrap(),
            (Value::Float64(42.0), DataType::Float64)
        );
        assert_eq!(
            call("random_normal", &[f(0.0), f(-1.0)])
                .unwrap_err()
                .error_code(),
            ErrorCode::ArgumentOutOfBound
        );

        // random_exponential errors.
        for bad in [0.0, -2.0, f64::NAN, f64::INFINITY] {
            assert_eq!(
                call("random_exponential", &[f(bad)])
                    .unwrap_err()
                    .error_code(),
                ErrorCode::ArgumentOutOfBound
            );
        }

        // random_poisson edge cases & errors.
        assert_eq!(
            call("random_poisson", &[f(0.0)]).unwrap(),
            (Value::UInt64(0), DataType::UInt64)
        );
        for bad in [-1.0, f64::NAN, f64::INFINITY, 1e16] {
            assert_eq!(
                call("random_poisson", &[f(bad)]).unwrap_err().error_code(),
                ErrorCode::ArgumentOutOfBound
            );
        }

        // random_bernoulli edge cases & errors.
        assert_eq!(
            call("random_bernoulli", &[f(0.0)]).unwrap(),
            (Value::UInt64(0), DataType::UInt8)
        );
        assert_eq!(
            call("random_bernoulli", &[f(1.0)]).unwrap(),
            (Value::UInt64(1), DataType::UInt8)
        );
        for bad in [-0.1, 1.1, f64::NAN] {
            assert_eq!(
                call("random_bernoulli", &[f(bad)])
                    .unwrap_err()
                    .error_code(),
                ErrorCode::ArgumentOutOfBound
            );
        }

        // random_binomial edge cases & errors.
        assert_eq!(
            call("random_binomial", &[u(0), f(0.5)]).unwrap(),
            (Value::UInt64(0), DataType::UInt64)
        );
        assert_eq!(
            call("random_binomial", &[u(10), f(0.0)]).unwrap(),
            (Value::UInt64(0), DataType::UInt64)
        );
        assert_eq!(
            call("random_binomial", &[u(10), f(1.0)]).unwrap(),
            (Value::UInt64(10), DataType::UInt64)
        );
        assert_eq!(
            call("random_binomial", &[int(-1), f(0.5)])
                .unwrap_err()
                .error_code(),
            ErrorCode::ArgumentOutOfBound
        );
        assert_eq!(
            call("random_binomial", &[u(10), f(1.5)])
                .unwrap_err()
                .error_code(),
            ErrorCode::ArgumentOutOfBound
        );

        // random_zipf edge cases & errors.
        assert_eq!(
            call("random_zipf", &[f(1.2), u(1)]).unwrap(),
            (Value::UInt64(1), DataType::UInt64)
        );
        for (s, n) in [
            (0.0, u(10)),
            (-1.0, u(10)),
            (f64::NAN, u(10)),
            (1.0, u(0)),
            (1.0, int(-5)),
        ] {
            assert_eq!(
                call("random_zipf", &[f(s), n]).unwrap_err().error_code(),
                ErrorCode::ArgumentOutOfBound
            );
        }
    }

    #[test]
    fn random_distributions_match_theoretical_moments() {
        use super::distributions::*;

        let mut ctx = PcgCtx::seeded(0xC00D_1EA7_5EED_CAFE);
        const SAMPLES: usize = 50_000;

        let mean_var = |vals: &[f64]| -> (f64, f64) {
            let n = vals.len() as f64;
            let mean = vals.iter().sum::<f64>() / n;
            let var = vals.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n;
            (mean, var)
        };

        // 1. random_float64 ~ Uniform[0, 1): mean = 0.5, var = 1/12
        let vals: Vec<f64> = (0..SAMPLES).map(|_| next_unit_f64(&mut ctx)).collect();
        assert!(vals.iter().all(|&x| (0.0..1.0).contains(&x)));
        let (m, v) = mean_var(&vals);
        assert!((m - 0.5).abs() < 0.01, "float64 mean={m}");
        assert!((v - 1.0 / 12.0).abs() < 0.005, "float64 var={v}");

        // 2. random_uniform(10, 20): mean = 15, var = 100/12
        let up = UniformParams::new(10.0, 20.0).unwrap();
        let vals: Vec<f64> = (0..SAMPLES).map(|_| up.sample(&mut ctx)).collect();
        assert!(vals.iter().all(|&x| (10.0..20.0).contains(&x)));
        let (m, v) = mean_var(&vals);
        assert!((m - 15.0).abs() < 0.1, "uniform mean={m}");
        assert!((v - 100.0 / 12.0).abs() < 0.2, "uniform var={v}");

        // 3. random_normal(100, 15): mean = 100, var = 225
        let np = NormalParams::new(100.0, 15.0).unwrap();
        let vals: Vec<f64> = (0..SAMPLES).map(|_| np.sample(&mut ctx)).collect();
        let (m, v) = mean_var(&vals);
        assert!((m - 100.0).abs() < 0.4, "normal mean={m}");
        assert!((v - 225.0).abs() < 6.0, "normal var={v}");

        // 4. random_exponential(2.5): mean = 0.4, var = 0.16
        let ep = ExponentialParams::new(2.5).unwrap();
        let vals: Vec<f64> = (0..SAMPLES).map(|_| ep.sample(&mut ctx)).collect();
        assert!(vals.iter().all(|&x| x >= 0.0));
        let (m, v) = mean_var(&vals);
        assert!((m - 0.4).abs() < 0.015, "exp mean={m}");
        assert!((v - 0.16).abs() < 0.015, "exp var={v}");

        // 5. random_bernoulli(0.3): mean = 0.3, var = 0.21
        let bp = BernoulliParams::new(0.3).unwrap();
        let vals: Vec<f64> = (0..SAMPLES)
            .map(|_| {
                let b = bp.sample(&mut ctx);
                assert!(b <= 1);
                f64::from(b)
            })
            .collect();
        let (m, v) = mean_var(&vals);
        assert!((m - 0.3).abs() < 0.01, "bernoulli mean={m}");
        assert!((v - 0.21).abs() < 0.01, "bernoulli var={v}");

        // 6. random_poisson: Knuth (4.5) and PTRS (100.0, 10000.0)
        for lambda in [4.5, 100.0, 10_000.0] {
            let pp = PoissonParams::new(lambda).unwrap();
            let vals: Vec<f64> = (0..SAMPLES).map(|_| pp.sample(&mut ctx) as f64).collect();
            let (m, v) = mean_var(&vals);
            let mean_tol = 4.0 * (lambda / SAMPLES as f64).sqrt();
            assert!(
                (m - lambda).abs() < mean_tol,
                "poisson({lambda}) mean={m}, tol={mean_tol}"
            );
            assert!(
                ((v - lambda) / lambda).abs() < 0.04,
                "poisson({lambda}) var={v}"
            );
        }

        // 7. random_binomial: BINV (20, 0.25), BTPE boundary (20, 0.5), BTPE (100, 0.3),
        // BTPE flipped (100, 0.7), and large skewed n (1_000_000, 0.0001 / 0.9999)
        for (n, p) in [
            (20u64, 0.25),
            (20, 0.5),
            (100, 0.3),
            (100, 0.7),
            (1_000_000, 0.0001),
            (1_000_000, 0.9999),
        ] {
            let bp = BinomialParams::new(n, p).unwrap();
            let vals: Vec<f64> = (0..SAMPLES)
                .map(|_| {
                    let k = bp.sample(&mut ctx);
                    assert!(k <= n);
                    k as f64
                })
                .collect();
            let want_m = n as f64 * p;
            let want_v = want_m * (1.0 - p);
            let (m, v) = mean_var(&vals);
            let mean_tol = 4.0 * (want_v / SAMPLES as f64).sqrt();
            assert!(
                (m - want_m).abs() < mean_tol,
                "binomial({n}, {p}) mean={m}, want={want_m}"
            );
            assert!(
                ((v - want_v) / want_v).abs() < 0.04,
                "binomial({n}, {p}) var={v}, want={want_v}"
            );
        }

        // 8. random_zipf: s = 0.5 (sub-harmonic), s = 1.0 (harmonic), s = 1.5 (super-harmonic)
        for (s, n) in [(0.5, 50u64), (1.0, 100), (1.5, 1000)] {
            let zp = ZipfParams::new(s, n).unwrap();
            let mut c1 = 0usize;
            let mut c2 = 0usize;
            for _ in 0..SAMPLES {
                let k = zp.sample(&mut ctx);
                assert!((1..=n).contains(&k), "zipf({s}, {n}) out of range: {k}");
                if k == 1 {
                    c1 += 1;
                } else if k == 2 {
                    c2 += 1;
                }
            }
            let h_ns: f64 = (1..=n).map(|k| (k as f64).powf(-s)).sum();
            let p1_want = 1.0 / h_ns;
            let p1_got = c1 as f64 / SAMPLES as f64;
            assert!(
                (p1_got - p1_want).abs() < 0.01,
                "zipf({s}, {n}) P(1)={p1_got}, want={p1_want}"
            );
            let ratio_got = c1 as f64 / c2 as f64;
            let ratio_want = 2.0_f64.powf(s);
            assert!(
                ((ratio_got - ratio_want) / ratio_want).abs() < 0.08,
                "zipf({s}, {n}) P(1)/P(2)={ratio_got}, want={ratio_want}"
            );
        }
    }
}
