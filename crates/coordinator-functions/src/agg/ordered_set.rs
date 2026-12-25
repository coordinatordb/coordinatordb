/*!
 * Ordered-set aggregate functions for `WITHIN GROUP (ORDER BY ...)`:
 * `percentile_cont(p) WITHIN GROUP (ORDER BY x)`,
 * `percentile_disc(p) WITHIN GROUP (ORDER BY x)`, and
 * `mode() WITHIN GROUP (ORDER BY x)`.
 *
 * The aggregation operator sorts surviving input rows per group according to
 * `AggregateCall::order_by` before stepping these accumulators, so `step` receives
 * values in the exact requested order (including `DESC`, `NULLS FIRST/LAST`, and
 * locale collations).
 */

use std::collections::HashMap;
use std::mem::size_of;
use std::sync::Arc;

use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, FnContext,
};
use coordinator_types::{
    AggregateParam, Collation, DataType, Error, ErrorCode, NullOrder, Result, Value,
    compare_values, decimal_to_f64, value_bytes,
};

use super::state::{in_state, read_var_uint, write_var_uint};
use crate::registry::{Arity, FunctionRegistry};

/** Register ordered-set aggregates (`percentile_cont`, `percentile_disc`, `mode`). */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_aggregate("percentile_cont", Arity::Exact(1), Arc::new(PercentileCont));
    reg.add_aggregate("percentile_disc", Arity::Exact(1), Arc::new(PercentileDisc));
    reg.add_aggregate("mode", Arity::Exact(1), Arc::new(ModeAgg));
}

fn parse_fraction(name: &str, params: &[AggregateParam]) -> Result<f64> {
    if params.len() != 1 {
        return Err(Error::new(
            ErrorCode::WrongArgumentCount,
            format!("{name} requires a single fraction parameter in [0, 1]"),
        ));
    }
    let level = match &params[0] {
        AggregateParam::UInt(n) => *n as f64,
        AggregateParam::Int(n) => *n as f64,
        AggregateParam::Float(n) => *n,
        AggregateParam::Bool(b) => u8::from(*b) as f64,
        _ => f64::NAN,
    };
    if !level.is_finite() || !(0.0..=1.0).contains(&level) {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("{name} fraction must be between 0 and 1"),
        ));
    }
    Ok(level)
}

fn numeric_to_f64(value: &Value, ty: &DataType) -> Option<f64> {
    if value.is_null() {
        return None;
    }
    if let DataType::Decimal { scale, .. } = ty.base() {
        return value
            .as_i256()
            .map(|unscaled| decimal_to_f64(unscaled, *scale));
    }
    match value {
        Value::Null => None,
        Value::UInt64(v) => Some(*v as f64),
        Value::Int64(v) => Some(*v as f64),
        Value::Float64(v) => Some(*v),
        Value::Int128(_) => value.as_i128().map(|v| v as f64),
        Value::UInt128(_) => value.as_u128().map(|v| v as f64),
        Value::Int256(v) => Some(v.to_f64()),
        Value::UInt256(v) => Some(v.to_f64()),
        _ => None,
    }
}

// --- percentile_cont -------------------------------------------------------

#[derive(Debug)]
struct PercentileCont;

impl AggregateFunction for PercentileCont {
    fn bind(&self, name: &str, args: &[DataType], collation: Collation) -> Result<BoundAggregate> {
        self.bind_with_params(name, &[], args, collation)
    }

    fn bind_with_params(
        &self,
        name: &str,
        params: &[AggregateParam],
        args: &[DataType],
        _collation: Collation,
    ) -> Result<BoundAggregate> {
        let fraction = parse_fraction(name, params)?;
        let ty = args[0].storage_type().remove_low_cardinality_recursive();
        let base = ty.base();
        if !ty.is_only_null()
            && !base.is_integer()
            && !base.is_float()
            && !matches!(base, DataType::Decimal { .. })
        {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                format!("percentile_cont requires a numeric ORDER BY expression, got {ty}"),
            ));
        }
        Ok(BoundAggregate {
            return_type: DataType::Float64.make_nullable(),
            kernel: Arc::new(PercentileContKernel { fraction, ty }),
        })
    }

    fn merges_in_any_order_with_params(
        &self,
        _params: &[AggregateParam],
        _args: &[DataType],
        _collation: Collation,
    ) -> bool {
        false
    }
}

#[derive(Debug)]
struct PercentileContKernel {
    fraction: f64,
    ty: DataType,
}

impl AggregateKernel for PercentileContKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(PercentileContAcc {
            fraction: self.fraction,
            ty: self.ty.clone(),
            values: Vec::new(),
        })
    }
}

struct PercentileContAcc {
    fraction: f64,
    ty: DataType,
    values: Vec<f64>,
}

impl AggregateAccumulator for PercentileContAcc {
    fn step(&mut self, args: &[Value], _ctx: &mut dyn FnContext) -> Result<()> {
        if let Some(v) = numeric_to_f64(&args[0], &self.ty) {
            self.values.push(v);
        }
        Ok(())
    }

    fn finalize(&mut self, _ctx: &mut dyn FnContext) -> Result<Value> {
        let n = self.values.len();
        if n == 0 {
            return Ok(Value::Null);
        }
        let pos = self.fraction * (n - 1) as f64;
        let lo = (pos.floor() as usize).min(n - 1);
        let hi = (pos.ceil() as usize).min(n - 1);
        let frac = pos - lo as f64;
        let (a, b) = (self.values[lo], self.values[hi]);
        let result = if lo == hi || a == b {
            a
        } else {
            (1.0 - frac) * a + frac * b
        };
        Ok(Value::Float64(result))
    }

    fn heap_bytes(&self) -> usize {
        self.values.capacity() * size_of::<f64>()
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_var_uint(self.values.len() as u64, out);
        for &v in &self.values {
            out.extend_from_slice(&v.to_le_bytes());
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let count = usize::try_from(read_var_uint(input)?)
            .ok()
            .filter(|&n| n <= input.len() / 8)
            .ok_or_else(|| Error::format("truncated percentile_cont state"))?;
        self.values.reserve(count);
        for _ in 0..count {
            let (head, rest) = input.split_at(8);
            *input = rest;
            self.values
                .push(f64::from_le_bytes(head.try_into().expect("8 bytes")));
        }
        Ok(())
    }
}

// --- percentile_disc -------------------------------------------------------

#[derive(Debug)]
struct PercentileDisc;

impl AggregateFunction for PercentileDisc {
    fn bind(&self, name: &str, args: &[DataType], collation: Collation) -> Result<BoundAggregate> {
        self.bind_with_params(name, &[], args, collation)
    }

    fn bind_with_params(
        &self,
        name: &str,
        params: &[AggregateParam],
        args: &[DataType],
        _collation: Collation,
    ) -> Result<BoundAggregate> {
        let fraction = parse_fraction(name, params)?;
        let ty = args[0].storage_type().remove_low_cardinality_recursive();
        let value_ty = ty.remove_nullable().clone();
        let return_type = ty.make_nullable();
        let empty_value = if return_type.holds_null() {
            Value::Null
        } else {
            return_type.default_value()
        };
        Ok(BoundAggregate {
            return_type,
            kernel: Arc::new(PercentileDiscKernel {
                fraction,
                ty: value_ty,
                empty_value,
            }),
        })
    }

    fn merges_in_any_order_with_params(
        &self,
        _params: &[AggregateParam],
        _args: &[DataType],
        _collation: Collation,
    ) -> bool {
        false
    }
}

#[derive(Debug)]
struct PercentileDiscKernel {
    fraction: f64,
    ty: DataType,
    empty_value: Value,
}

impl AggregateKernel for PercentileDiscKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(PercentileDiscAcc {
            fraction: self.fraction,
            ty: self.ty.clone(),
            empty_value: self.empty_value.clone(),
            values: Vec::new(),
            bytes: 0,
        })
    }
}

struct PercentileDiscAcc {
    fraction: f64,
    ty: DataType,
    empty_value: Value,
    values: Vec<Value>,
    bytes: usize,
}

impl AggregateAccumulator for PercentileDiscAcc {
    fn step(&mut self, args: &[Value], _ctx: &mut dyn FnContext) -> Result<()> {
        if !args[0].is_null() {
            let v = args[0].clone();
            self.bytes = self.bytes.saturating_add(value_bytes(&v));
            self.values.push(v);
        }
        Ok(())
    }

    fn finalize(&mut self, _ctx: &mut dyn FnContext) -> Result<Value> {
        let n = self.values.len();
        if n == 0 {
            return Ok(self.empty_value.clone());
        }
        let idx = if self.fraction == 0.0 {
            0
        } else {
            ((self.fraction * n as f64).ceil() as usize)
                .saturating_sub(1)
                .min(n - 1)
        };
        Ok(self.values[idx].clone())
    }

    fn heap_bytes(&self) -> usize {
        self.values.capacity() * size_of::<Value>() + self.bytes
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_var_uint(self.values.len() as u64, out);
        for value in &self.values {
            coordinator_fileformat::value_codec::write_value(&self.ty, value, out)
                .map_err(in_state)?;
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let count = usize::try_from(read_var_uint(input)?)
            .map_err(|_| Error::format("percentile_disc state count overflows usize"))?;
        self.values.reserve(count.min(input.len()));
        for _ in 0..count {
            let value = coordinator_fileformat::value_codec::read_value(&self.ty, input)
                .map_err(in_state)?;
            self.bytes = self.bytes.saturating_add(value_bytes(&value));
            self.values.push(value);
        }
        Ok(())
    }
}

// --- mode ------------------------------------------------------------------

#[derive(Debug)]
struct ModeAgg;

impl AggregateFunction for ModeAgg {
    fn bind(&self, _name: &str, args: &[DataType], collation: Collation) -> Result<BoundAggregate> {
        let ty = args[0].storage_type().remove_low_cardinality_recursive();
        let value_ty = ty.remove_nullable().clone();
        let return_type = ty.make_nullable();
        let empty_value = if return_type.holds_null() {
            Value::Null
        } else {
            return_type.default_value()
        };
        Ok(BoundAggregate {
            return_type,
            kernel: Arc::new(ModeKernel {
                ty: value_ty,
                collation,
                empty_value,
            }),
        })
    }

    fn merges_in_any_order_with_params(
        &self,
        _params: &[AggregateParam],
        _args: &[DataType],
        _collation: Collation,
    ) -> bool {
        false
    }
}

#[derive(Debug)]
struct ModeKernel {
    ty: DataType,
    collation: Collation,
    empty_value: Value,
}

impl AggregateKernel for ModeKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(ModeAcc {
            ty: self.ty.clone(),
            collation: self.collation,
            empty_value: self.empty_value.clone(),
            entries: Vec::new(),
            index: HashMap::new(),
            bytes: 0,
        })
    }
}

struct ModeAcc {
    ty: DataType,
    collation: Collation,
    empty_value: Value,
    /** Distinct non-NULL values in first-seen (sorted) order with their counts. */
    entries: Vec<(Value, u64)>,
    /** Fast lookup for string/integer values; falls back to linear scan for composite types. */
    index: HashMap<ModeKey, usize>,
    bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum ModeKey {
    UInt64(u64),
    Int64(i64),
    Float64(u64),
    Bytes(Box<[u8]>),
}

impl ModeKey {
    fn from_value(v: &Value, collation: Collation) -> Option<Self> {
        match v {
            Value::UInt64(n) => Some(ModeKey::UInt64(*n)),
            Value::Int64(n) => Some(ModeKey::Int64(*n)),
            Value::Float64(f) => Some(ModeKey::Float64(if f.is_nan() {
                f64::NAN.to_bits()
            } else if *f == 0.0 {
                0.0f64.to_bits()
            } else {
                f.to_bits()
            })),
            Value::String(b) if collation == Collation::Binary => Some(ModeKey::Bytes(b.clone())),
            _ => None,
        }
    }
}

impl ModeAcc {
    fn add_count(&mut self, value: &Value, delta: u64) {
        if value.is_null() || delta == 0 {
            return;
        }
        if let Some(key) = ModeKey::from_value(value, self.collation) {
            if let Some(&pos) = self.index.get(&key) {
                self.entries[pos].1 = self.entries[pos].1.saturating_add(delta);
            } else {
                let pos = self.entries.len();
                let owned = value.clone();
                self.bytes = self.bytes.saturating_add(value_bytes(&owned) * 2);
                self.entries.push((owned, delta));
                self.index.insert(key, pos);
            }
            return;
        }
        for (existing, count) in &mut self.entries {
            if compare_values(
                &self.ty,
                existing,
                value,
                NullOrder::Greatest,
                self.collation,
            )
            .is_eq()
            {
                *count = count.saturating_add(delta);
                return;
            }
        }
        let owned = value.clone();
        self.bytes = self.bytes.saturating_add(value_bytes(&owned));
        self.entries.push((owned, delta));
    }
}

impl AggregateAccumulator for ModeAcc {
    fn step(&mut self, args: &[Value], _ctx: &mut dyn FnContext) -> Result<()> {
        self.add_count(&args[0], 1);
        Ok(())
    }

    fn finalize(&mut self, _ctx: &mut dyn FnContext) -> Result<Value> {
        let mut best: Option<(usize, u64)> = None;
        for (pos, (_, count)) in self.entries.iter().enumerate() {
            // Strict `>` preserves the first occurrence in the sorted ORDER BY order on ties.
            if best.is_none_or(|(_, best_count)| *count > best_count) {
                best = Some((pos, *count));
            }
        }
        Ok(match best {
            Some((pos, _)) => self.entries[pos].0.clone(),
            None => self.empty_value.clone(),
        })
    }

    fn heap_bytes(&self) -> usize {
        self.entries.capacity() * size_of::<(Value, u64)>() + self.bytes
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_var_uint(self.entries.len() as u64, out);
        for (value, count) in &self.entries {
            coordinator_fileformat::value_codec::write_value(&self.ty, value, out)
                .map_err(in_state)?;
            write_var_uint(*count, out);
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let len = usize::try_from(read_var_uint(input)?)
            .map_err(|_| Error::format("mode state count overflows usize"))?;
        for _ in 0..len {
            let value = coordinator_fileformat::value_codec::read_value(&self.ty, input)
                .map_err(in_state)?;
            let count = read_var_uint(input)?;
            self.add_count(&value, count);
        }
        Ok(())
    }
}
