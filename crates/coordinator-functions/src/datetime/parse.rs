/*! Best-effort date/time parsing with strict, NULL, and zero fallbacks. */

use coordinator_types::time::parse_best_effort;
use coordinator_types::{DataType, Result, Value};

use super::optional_zone;
use crate::builtin::{Body, Builtin, Call};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{check_args, is_string};

#[derive(Debug, Clone, Copy)]
enum Fallback {
    Error,
    Null,
    Zero,
}

#[derive(Debug)]
struct Parse {
    us: bool,
    fallback: Fallback,
}

impl Builtin for Parse {
    fn build(&self, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        check_args(&call.name, &args[..1], |_, ty| is_string(ty))?;
        let zone = optional_zone(call, args, 1)?;
        let us = self.us;
        let fallback = self.fallback;
        let output = DataType::DateTime(if args.len() > 1 {
            Some(zone.clone())
        } else {
            None
        });
        let output = if matches!(fallback, Fallback::Null) {
            output.make_nullable()
        } else {
            output
        };
        Ok((
            Box::new(move |values, ctx| {
                let parsed = parse_best_effort(
                    values[0].as_bytes().unwrap_or_default(),
                    &zone,
                    us,
                    (ctx.now_unix_nanos() / 1_000_000_000) as i64,
                );
                match (parsed, fallback) {
                    (Ok(seconds), _) => Ok(Value::UInt64(seconds as u64)),
                    (Err(_), Fallback::Null) => Ok(Value::Null),
                    (Err(_), Fallback::Zero) => Ok(Value::UInt64(0)),
                    (Err(error), Fallback::Error) => Err(error),
                }
            }),
            output,
        ))
    }
}

pub(super) fn register(reg: &mut FunctionRegistry) {
    for (name, us, fallback) in [
        ("parse_datetime_auto", false, Fallback::Error),
        ("parse_datetime_auto_or_null", false, Fallback::Null),
        ("parse_datetime_auto_or_zero", false, Fallback::Zero),
        ("parse_datetime_auto_us", true, Fallback::Error),
        ("parse_datetime_auto_us_or_null", true, Fallback::Null),
        ("parse_datetime_auto_us_or_zero", true, Fallback::Zero),
    ] {
        reg.add_scalar(
            name,
            Arity::Range(1, 2),
            crate::builtin::scalar(Parse { us, fallback }),
        );
    }
}
