/*!
 * What the unit tests of the function families share: a context with a fixed clock,
 * and calls of a built-in scalar or aggregate by name through the real registry, so a
 * test drives the path a statement takes (name, arity, binding over argument types, the
 * bound kernel).
 */

use coordinator_expr::{BoundAggregate, FnContext};
use coordinator_types::{ArgType, Collation, DataType, Result, Value};

use crate::FunctionRegistry;

/** A context with a fixed clock (the epoch by default), a counting RNG, and fixed counters. */
#[derive(Default)]
pub(crate) struct Ctx {
    now: i64,
    next_random: i64,
}

impl FnContext for Ctx {
    fn now_unix_millis(&self) -> i64 {
        self.now
    }

    fn random_i64(&mut self) -> i64 {
        self.next_random += 1;
        self.next_random
    }

    fn fill_random(&mut self, buf: &mut [u8]) {
        buf.fill(0xAB);
    }
}

/** The type named `name`. */
pub(crate) fn ty(name: &str) -> DataType {
    DataType::from_name(name).unwrap_or_else(|e| panic!("{name}: {}", e.message()))
}

/** One argument of a test call: its type, its value, and whether it is a constant. */
pub(crate) struct Arg {
    pub ty: DataType,
    pub value: Value,
    pub constant: bool,
}

/** A non-constant argument of the type named `name`. */
pub(crate) fn column(name: &str, value: Value) -> Arg {
    Arg {
        ty: ty(name),
        value,
        constant: false,
    }
}

/** A constant argument of the type named `name`, whose value the planner knows. */
pub(crate) fn constant(name: &str, value: Value) -> Arg {
    Arg {
        ty: ty(name),
        value,
        constant: true,
    }
}

/** A `String` column holding `s`. */
pub(crate) fn s(text: &str) -> Arg {
    column("String", Value::string(text))
}

/**
 * The result of `name(args)` and its type: the function resolved and bound over the
 * argument types under the binary collation, then run once over the values.
 *
 * # Errors
 *
 * The error of resolving, binding, or running the call.
 */
pub(crate) fn call(name: &str, args: &[Arg]) -> Result<(Value, DataType)> {
    call_at(0, name, args)
}

/** [`call`] with the clock at `now`, Unix milliseconds. */
pub(crate) fn call_at(now: i64, name: &str, args: &[Arg]) -> Result<(Value, DataType)> {
    let registry = FunctionRegistry::builtins();
    let types: Vec<ArgType<'_>> = args
        .iter()
        .map(|a| {
            if a.constant {
                ArgType::known(&a.ty, &a.value)
            } else {
                ArgType::column(&a.ty)
            }
        })
        .collect();
    let bound = registry
        .resolve_scalar(name, args.len())?
        .bind(name, &types, Collation::Binary)?;
    let values: Vec<Value> = args.iter().map(|a| a.value.clone()).collect();
    Ok((
        bound.kernel.call(
            &values,
            &mut Ctx {
                now,
                next_random: 0,
            },
        )?,
        bound.return_type,
    ))
}

/** The value of `name(args)`; panics on an error. */
pub(crate) fn value(name: &str, args: &[Arg]) -> Value {
    call(name, args)
        .unwrap_or_else(|e| panic!("{name}: {}", e.message()))
        .0
}

/** The bytes of the `String` value of `name(args)`, as text; panics on an error or another value. */
pub(crate) fn text(name: &str, args: &[Arg]) -> String {
    match value(name, args) {
        Value::String(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        other => panic!("{name}: expected a String, got {other:?}"),
    }
}

/**
 * The aggregate `name` bound over the argument types named `types` under `collation`;
 * panics when it does not resolve or bind.
 */
pub(crate) fn bind_aggregate(name: &str, collation: Collation, types: &[&str]) -> BoundAggregate {
    let types: Vec<DataType> = types.iter().map(|t| ty(t)).collect();
    let registry = FunctionRegistry::builtins();
    let f = registry
        .resolve_aggregate(name, types.len())
        .unwrap_or_else(|e| panic!("{name}: {}", e.message()));
    f.bind(name, &types, collation)
        .unwrap_or_else(|e| panic!("{name}: {}", e.message()))
}

/**
 * The result of the aggregate `name` and its type: the aggregate bound over the argument
 * types named `types` under the binary collation, stepped once per row of `rows` (each
 * row the call's argument values), and finalized.
 *
 * # Errors
 *
 * The error of binding, of a step, or of finalizing.
 */
pub(crate) fn aggregate(
    name: &str,
    types: &[&str],
    rows: &[Vec<Value>],
) -> Result<(Value, DataType)> {
    aggregate_collated(name, Collation::Binary, types, rows)
}

/** [`aggregate`] under `collation`. */
pub(crate) fn aggregate_collated(
    name: &str,
    collation: Collation,
    types: &[&str],
    rows: &[Vec<Value>],
) -> Result<(Value, DataType)> {
    let types: Vec<DataType> = types.iter().map(|t| ty(t)).collect();
    let registry = FunctionRegistry::builtins();
    let bound = registry
        .resolve_aggregate(name, types.len())?
        .bind(name, &types, collation)?;
    let mut ctx = Ctx::default();
    let mut acc = bound.kernel.new_accumulator();
    for row in rows {
        acc.step(row, &mut ctx)?;
    }
    Ok((acc.finalize(&mut ctx)?, bound.return_type))
}
