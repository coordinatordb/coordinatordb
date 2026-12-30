/*!
 * Sequence scalar functions: `nextval(name)`, `currval(name)`, `lastval()`, and
 * `setval(name, value[, is_called])`.
 *
 * All four functions are nondeterministic and disable constant folding so they execute
 * per row against the live [`FnContext`] and never get cached or pushed down.
 */

use std::sync::Arc;

use coordinator_columns::{Column, ColumnBuffer};
use coordinator_expr::{BoundScalar, FnContext, ScalarFunction, ScalarKernel};
use coordinator_types::{ArgType, Collation, DataType, Error, ErrorCode, Result, Value};

use crate::registry::{Arity, FunctionRegistry};

pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_scalar(
        "nextval",
        Arity::Exact(1),
        Arc::new(NextVal { u64_out: false }),
    );
    reg.add_scalar(
        "currval",
        Arity::Exact(1),
        Arc::new(CurrVal { u64_out: false }),
    );
    reg.add_scalar("lastval", Arity::Exact(0), Arc::new(LastVal));
    reg.add_scalar(
        "setval",
        Arity::Range(2, 3),
        Arc::new(SetVal { u64_out: false }),
    );
}

/**
 * Bind `nextval`, `currval`, or `setval` with `UInt64` output when the planner statically
 * resolves a constant sequence name whose declared type is `UInt64`.
 *
 * # Errors
 *
 * `ILLEGAL_TYPE_OF_ARGUMENT` when arguments do not match the sequence function's signature.
 */
pub fn bind_sequence_u64(
    name: &str,
    args: &[ArgType<'_>],
) -> Result<(Arc<dyn ScalarFunction>, BoundScalar)> {
    let func: Arc<dyn ScalarFunction> = match name.to_ascii_lowercase().as_str() {
        "nextval" => Arc::new(NextVal { u64_out: true }),
        "currval" => Arc::new(CurrVal { u64_out: true }),
        "setval" => Arc::new(SetVal { u64_out: true }),
        _ => {
            return Err(Error::new(
                ErrorCode::UnknownFunction,
                format!("Unknown sequence function {name}"),
            ));
        }
    };
    let bound = func.bind(name, args, Collation::Binary)?;
    Ok((func, bound))
}

fn require_string_arg(fn_name: &str, arg: &ArgType<'_>, index: usize) -> Result<bool> {
    let nullable = arg.ty.is_nullable_or_lc_nullable() || arg.ty.is_only_null();
    if arg.ty.is_only_null() {
        return Ok(true);
    }
    let base = arg.ty.remove_low_cardinality().remove_nullable();
    if !base.is_string_or_fixed_string() {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "Illegal type {} of argument {} of function {fn_name}: expected String",
                arg.ty,
                index + 1
            ),
        ));
    }
    Ok(nullable)
}

fn require_int_arg(fn_name: &str, arg: &ArgType<'_>, index: usize) -> Result<bool> {
    let nullable = arg.ty.is_nullable_or_lc_nullable() || arg.ty.is_only_null();
    if arg.ty.is_only_null() {
        return Ok(true);
    }
    let base = arg.ty.remove_low_cardinality().remove_nullable();
    if !base.is_integer() {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "Illegal type {} of argument {} of function {fn_name}: expected integer",
                arg.ty,
                index + 1
            ),
        ));
    }
    Ok(nullable)
}

fn require_bool_arg(fn_name: &str, arg: &ArgType<'_>, index: usize) -> Result<bool> {
    let nullable = arg.ty.is_nullable_or_lc_nullable() || arg.ty.is_only_null();
    if arg.ty.is_only_null() {
        return Ok(true);
    }
    let base = arg.ty.remove_low_cardinality().remove_nullable();
    if *base != DataType::Bool && !base.is_integer() {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "Illegal type {} of argument {} of function {fn_name}: expected Bool or integer",
                arg.ty,
                index + 1
            ),
        ));
    }
    Ok(nullable)
}

fn coerce_sequence_result(val: Value, u64_out: bool) -> Result<Value> {
    if val.is_null() {
        return Ok(Value::Null);
    }
    if u64_out {
        match val {
            Value::UInt64(u) => Ok(Value::UInt64(u)),
            Value::Int64(i) => u64::try_from(i).map(Value::UInt64).map_err(|_| {
                Error::new(
                    ErrorCode::CannotConvertType,
                    format!("cannot convert sequence value {i} to UInt64"),
                )
            }),
            other => Err(Error::new(
                ErrorCode::CannotConvertType,
                format!("unexpected sequence value {other:?}"),
            )),
        }
    } else {
        match val {
            Value::Int64(i) => Ok(Value::Int64(i)),
            Value::UInt64(u) => i64::try_from(u).map(Value::Int64).map_err(|_| {
                Error::new(
                    ErrorCode::CannotConvertType,
                    format!("sequence value {u} exceeds Int64 range"),
                )
            }),
            other => Err(Error::new(
                ErrorCode::CannotConvertType,
                format!("unexpected sequence value {other:?}"),
            )),
        }
    }
}

fn extract_name(val: &Value) -> Result<Option<&str>> {
    if val.is_null() {
        return Ok(None);
    }
    let Some(bytes) = val.as_bytes() else {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "sequence name must be a String",
        ));
    };
    let text = std::str::from_utf8(bytes).map_err(|_| {
        Error::new(
            ErrorCode::InvalidArgument,
            "sequence name must be valid UTF-8",
        )
    })?;
    Ok(Some(text))
}

fn extract_i128(val: &Value) -> Result<Option<i128>> {
    if val.is_null() {
        return Ok(None);
    }
    match val {
        Value::Int64(i) => Ok(Some(i128::from(*i))),
        Value::UInt64(u) => Ok(Some(i128::from(*u))),
        Value::Int128(_) => Ok(val.as_i128()),
        Value::UInt128(_) => {
            let u = val.as_u128().unwrap_or(0);
            i128::try_from(u).map(Some).map_err(|_| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    "setval value is out of supported integer range",
                )
            })
        }
        Value::Int256(n) => n.to_i128().map(Some).ok_or_else(|| {
            Error::new(
                ErrorCode::InvalidArgument,
                "setval value is out of supported integer range",
            )
        }),
        Value::UInt256(n) => n
            .to_u128()
            .and_then(|u| i128::try_from(u).ok())
            .map(Some)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    "setval value is out of supported integer range",
                )
            }),
        _ => Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "setval value must be an integer",
        )),
    }
}

fn extract_bool(val: &Value) -> Result<Option<bool>> {
    if val.is_null() {
        return Ok(None);
    }
    match val {
        Value::Int64(i) => Ok(Some(*i != 0)),
        Value::UInt64(u) => Ok(Some(*u != 0)),
        Value::Int128(_) => Ok(Some(val.as_i128().unwrap_or(0) != 0)),
        Value::UInt128(_) => Ok(Some(val.as_u128().unwrap_or(0) != 0)),
        Value::Int256(n) => Ok(Some(!n.is_zero())),
        Value::UInt256(n) => Ok(Some(!n.is_zero())),
        _ => Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "setval is_called flag must be Bool or integer",
        )),
    }
}

fn return_type_for(u64_out: bool, nullable: bool) -> DataType {
    let base = if u64_out {
        DataType::UInt64
    } else {
        DataType::Int64
    };
    if nullable { base.make_nullable() } else { base }
}

// --- nextval ----------------------------------------------------------------

#[derive(Debug)]
struct NextVal {
    u64_out: bool,
}

#[derive(Debug)]
struct NextValKernel {
    u64_out: bool,
}

impl ScalarKernel for NextValKernel {
    fn call(&self, args: &[Value], ctx: &mut dyn FnContext) -> Result<Value> {
        let Some(name) = extract_name(&args[0])? else {
            return Ok(Value::Null);
        };
        let raw = ctx.sequence_nextval(name)?;
        coerce_sequence_result(raw, self.u64_out)
    }

    fn call_block(
        &self,
        args: &[Column],
        rows: usize,
        ty: &DataType,
        ctx: &mut dyn FnContext,
    ) -> Result<Column> {
        let mut output = ColumnBuffer::new(ty);
        output.reserve(rows);
        for row in 0..rows {
            let val = args[0].value(row)?;
            output.push(self.call(&[val], ctx)?)?;
        }
        Ok(Column::new(Arc::new(output)))
    }
}

impl ScalarFunction for NextVal {
    fn bind(&self, name: &str, args: &[ArgType<'_>], _collation: Collation) -> Result<BoundScalar> {
        let nullable = require_string_arg(name, &args[0], 0)?;
        Ok(BoundScalar {
            return_type: return_type_for(self.u64_out, nullable),
            kernel: Arc::new(NextValKernel {
                u64_out: self.u64_out,
            }),
        })
    }

    fn deterministic(&self) -> bool {
        false
    }

    fn allow_constant_folding(&self) -> bool {
        false
    }
}

// --- currval ----------------------------------------------------------------

#[derive(Debug)]
struct CurrVal {
    u64_out: bool,
}

#[derive(Debug)]
struct CurrValKernel {
    u64_out: bool,
}

impl ScalarKernel for CurrValKernel {
    fn call(&self, args: &[Value], ctx: &mut dyn FnContext) -> Result<Value> {
        let Some(name) = extract_name(&args[0])? else {
            return Ok(Value::Null);
        };
        let raw = ctx.sequence_currval(name)?;
        coerce_sequence_result(raw, self.u64_out)
    }

    fn call_block(
        &self,
        args: &[Column],
        rows: usize,
        ty: &DataType,
        ctx: &mut dyn FnContext,
    ) -> Result<Column> {
        let mut output = ColumnBuffer::new(ty);
        output.reserve(rows);
        for row in 0..rows {
            let val = args[0].value(row)?;
            output.push(self.call(&[val], ctx)?)?;
        }
        Ok(Column::new(Arc::new(output)))
    }
}

impl ScalarFunction for CurrVal {
    fn bind(&self, name: &str, args: &[ArgType<'_>], _collation: Collation) -> Result<BoundScalar> {
        let nullable = require_string_arg(name, &args[0], 0)?;
        Ok(BoundScalar {
            return_type: return_type_for(self.u64_out, nullable),
            kernel: Arc::new(CurrValKernel {
                u64_out: self.u64_out,
            }),
        })
    }

    fn deterministic(&self) -> bool {
        false
    }

    fn allow_constant_folding(&self) -> bool {
        false
    }
}

// --- lastval ----------------------------------------------------------------

#[derive(Debug)]
struct LastVal;

#[derive(Debug)]
struct LastValKernel;

impl ScalarKernel for LastValKernel {
    fn call(&self, _args: &[Value], ctx: &mut dyn FnContext) -> Result<Value> {
        let raw = ctx.sequence_lastval()?;
        coerce_sequence_result(raw, false)
    }

    fn call_block(
        &self,
        _args: &[Column],
        rows: usize,
        ty: &DataType,
        ctx: &mut dyn FnContext,
    ) -> Result<Column> {
        let mut output = ColumnBuffer::new(ty);
        output.reserve(rows);
        for _ in 0..rows {
            output.push(self.call(&[], ctx)?)?;
        }
        Ok(Column::new(Arc::new(output)))
    }
}

impl ScalarFunction for LastVal {
    fn bind(
        &self,
        _name: &str,
        _args: &[ArgType<'_>],
        _collation: Collation,
    ) -> Result<BoundScalar> {
        Ok(BoundScalar {
            return_type: DataType::Int64,
            kernel: Arc::new(LastValKernel),
        })
    }

    fn deterministic(&self) -> bool {
        false
    }

    fn allow_constant_folding(&self) -> bool {
        false
    }
}

// --- setval -----------------------------------------------------------------

#[derive(Debug)]
struct SetVal {
    u64_out: bool,
}

#[derive(Debug)]
struct SetValKernel {
    u64_out: bool,
    has_is_called: bool,
}

impl ScalarKernel for SetValKernel {
    fn call(&self, args: &[Value], ctx: &mut dyn FnContext) -> Result<Value> {
        let Some(name) = extract_name(&args[0])? else {
            return Ok(Value::Null);
        };
        let Some(value) = extract_i128(&args[1])? else {
            return Ok(Value::Null);
        };
        let is_called = if self.has_is_called {
            let Some(flag) = extract_bool(&args[2])? else {
                return Ok(Value::Null);
            };
            flag
        } else {
            true
        };
        let raw = ctx.sequence_setval(name, value, is_called)?;
        coerce_sequence_result(raw, self.u64_out)
    }

    fn call_block(
        &self,
        args: &[Column],
        rows: usize,
        ty: &DataType,
        ctx: &mut dyn FnContext,
    ) -> Result<Column> {
        let mut output = ColumnBuffer::new(ty);
        output.reserve(rows);
        let mut values = vec![Value::Null; args.len()];
        for row in 0..rows {
            for (slot, col) in values.iter_mut().zip(args) {
                *slot = col.value(row)?;
            }
            output.push(self.call(&values, ctx)?)?;
        }
        Ok(Column::new(Arc::new(output)))
    }
}

impl ScalarFunction for SetVal {
    fn bind(&self, name: &str, args: &[ArgType<'_>], _collation: Collation) -> Result<BoundScalar> {
        let mut nullable = require_string_arg(name, &args[0], 0)?;
        nullable |= require_int_arg(name, &args[1], 1)?;
        let has_is_called = args.len() == 3;
        if has_is_called {
            nullable |= require_bool_arg(name, &args[2], 2)?;
        }
        Ok(BoundScalar {
            return_type: return_type_for(self.u64_out, nullable),
            kernel: Arc::new(SetValKernel {
                u64_out: self.u64_out,
                has_is_called,
            }),
        })
    }

    fn deterministic(&self) -> bool {
        false
    }

    fn allow_constant_folding(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::{I256, U256};

    #[test]
    fn extract_i128_and_bool_handle_256_bit_integers() {
        assert_eq!(
            extract_i128(&Value::Int256(Box::new(I256::from_i128(-42)))).unwrap(),
            Some(-42)
        );
        assert_eq!(
            extract_i128(&Value::UInt256(Box::new(U256::from_u128(99)))).unwrap(),
            Some(99)
        );
        assert_eq!(
            extract_i128(&Value::Int256(Box::new(I256::MAX)))
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            extract_i128(&Value::UInt256(Box::new(U256::from_u128(u128::MAX))))
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            extract_bool(&Value::Int256(Box::new(I256::ZERO))).unwrap(),
            Some(false)
        );
        assert_eq!(
            extract_bool(&Value::Int256(Box::new(I256::from_i64(-1)))).unwrap(),
            Some(true)
        );
        assert_eq!(
            extract_bool(&Value::UInt256(Box::new(U256::ZERO))).unwrap(),
            Some(false)
        );
        assert_eq!(
            extract_bool(&Value::UInt256(Box::new(U256::from_u64(1)))).unwrap(),
            Some(true)
        );
    }
}
