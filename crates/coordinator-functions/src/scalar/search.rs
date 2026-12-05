/*! Full-text ranking markers and reciprocal-rank fusion over ranked relations. */

use coordinator_types::{DataType, Error, ErrorCode, Result, Value, reciprocal_rank};

use crate::builtin::{Body, Builtin, Call, body, scalar};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{illegal_argument, is_native_integer};

struct Bm25;
struct ReciprocalRank;

/** Register full-text and result-fusion functions. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_scalar("bm25", Arity::Exact(2), scalar(Bm25));
    reg.add_scalar("rrf_score", Arity::Range(1, 2), scalar(ReciprocalRank));
}

impl Builtin for Bm25 {
    fn build(&self, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        for (position, ty) in args.iter().enumerate() {
            if *ty != DataType::String {
                return Err(illegal_argument(&call.name, position, ty));
            }
        }
        if !call.is_constant(1) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "bm25 query must be constant within the statement",
            ));
        }
        let name = call.name.to_string();
        Ok((
            body(move |_| {
                Err(Error::new(
                    ErrorCode::FunctionMisuse,
                    format!(
                        "{name} requires a full_text index and ORDER BY {name}(column, query) DESC LIMIT N"
                    ),
                ))
            }),
            DataType::Float64,
        ))
    }

    fn allow_constant_folding(&self) -> bool {
        false
    }
}

impl Builtin for ReciprocalRank {
    fn build(&self, call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
        if !is_native_integer(&args[0]) {
            return Err(illegal_argument(&call.name, 0, &args[0]));
        }
        if args.len() == 2 && !is_native_integer(&args[1]) {
            return Err(illegal_argument(&call.name, 1, &args[1]));
        }
        Ok((
            body(|args| {
                let rank = unsigned(&args[0]).ok_or_else(|| {
                    Error::new(
                        ErrorCode::InvalidArgument,
                        "rrf_score rank must be positive",
                    )
                })?;
                let rank_constant = if args.len() == 2 {
                    unsigned(&args[1]).ok_or_else(|| {
                        Error::new(
                            ErrorCode::InvalidArgument,
                            "rrf_score rank constant must be nonnegative",
                        )
                    })?
                } else {
                    60
                };
                reciprocal_rank(rank, rank_constant)
                    .map(Value::Float64)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::InvalidArgument,
                            "rrf_score rank must be positive and rank + rank_constant must not overflow",
                        )
                    })
            }),
            DataType::Float64,
        ))
    }
}

fn unsigned(value: &Value) -> Option<u64> {
    match value {
        Value::UInt64(value) => Some(*value),
        Value::Int64(value) => u64::try_from(*value).ok(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(name: &str) -> Call {
        Call {
            name: name.into(),
            collation: coordinator_types::Collation::Binary,
            constants: vec![None, None].into(),
            constant: vec![false, true].into(),
        }
    }

    #[test]
    fn rrf_combines_one_based_ranks() {
        let (body, _) = ReciprocalRank
            .build(&call("rrf_score"), &[DataType::UInt64, DataType::UInt64])
            .unwrap();
        assert_eq!(
            body(
                &[Value::UInt64(1), Value::UInt64(60)],
                &mut unreachable_context()
            )
            .unwrap(),
            Value::Float64(1.0 / 61.0)
        );
    }

    fn unreachable_context() -> impl coordinator_expr::FnContext {
        struct Context;
        impl coordinator_expr::FnContext for Context {
            fn now_unix_millis(&self) -> i64 {
                0
            }

            fn random_i64(&mut self) -> i64 {
                0
            }

            fn fill_random(&mut self, _buf: &mut [u8]) {}
        }
        Context
    }
}
