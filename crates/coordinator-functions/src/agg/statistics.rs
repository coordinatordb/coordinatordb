/*! Heavy-hitter and native moment-based statistical aggregates. */

use std::sync::Arc;

use coordinator_columns::{Column, ColumnView, ColumnViewWithNulls, RowSelection};
use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, FnContext,
};
use coordinator_types::{Collation, DataType, Result, Value, value_bytes};

use super::state::{in_state, read_array, read_flag};
use crate::registry::{Arity, FunctionRegistry};

pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_aggregate("anyHeavy", Arity::Exact(1), Arc::new(AnyHeavy));
    for (name, kind) in [
        ("varPop", StatKind::VarPop),
        ("varSamp", StatKind::VarSamp),
        ("stddevPop", StatKind::StddevPop),
        ("stddevSamp", StatKind::StddevSamp),
        ("covarPop", StatKind::CovarPop),
        ("covarSamp", StatKind::CovarSamp),
        ("corr", StatKind::Corr),
    ] {
        reg.add_aggregate(
            name,
            if kind.unary() {
                Arity::Exact(1)
            } else {
                Arity::Exact(2)
            },
            Arc::new(Statistics { kind }),
        );
    }
}

#[derive(Debug)]
struct AnyHeavy;

impl AggregateFunction for AnyHeavy {
    fn bind(&self, _: &str, args: &[DataType], _: Collation) -> Result<BoundAggregate> {
        super::bind_skipping_nulls(args, |types| {
            let ty = types[0].remove_low_cardinality_recursive();
            Ok((ty.clone(), Arc::new(AnyHeavyKernel { ty })))
        })
    }
}

#[derive(Debug)]
struct AnyHeavyKernel {
    ty: DataType,
}

impl AggregateKernel for AnyHeavyKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(AnyHeavyAcc {
            ty: self.ty.clone(),
            value: None,
            counter: 0,
        })
    }
}

struct AnyHeavyAcc {
    ty: DataType,
    value: Option<Value>,
    counter: u64,
}

impl AnyHeavyAcc {
    fn merge(&mut self, other: &Self) {
        let Some(other_value) = &other.value else {
            return;
        };
        if self.value.as_ref() == Some(other_value) {
            self.counter = self.counter.wrapping_add(other.counter);
        } else if self.value.is_none() || self.counter < other.counter {
            self.value = Some(other_value.clone());
            self.counter = other.counter - self.counter;
        } else {
            self.counter -= other.counter;
        }
    }
}

impl AggregateAccumulator for AnyHeavyAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if args[0].is_null() {
            return Ok(());
        }
        if self.value.as_ref() == Some(&args[0]) {
            self.counter = self.counter.wrapping_add(1);
        } else if self.counter == 0 {
            self.value = Some(args[0].clone());
            self.counter = 1;
        } else {
            self.counter -= 1;
        }
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(self
            .value
            .clone()
            .unwrap_or_else(|| self.ty.default_value()))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        if self.ty == DataType::String {
            match &self.value {
                Some(Value::String(value)) => {
                    out.extend_from_slice(&((value.len() + 1) as i32).to_le_bytes());
                    out.extend_from_slice(value);
                    out.push(0);
                }
                None => out.extend_from_slice(&(-1i32).to_le_bytes()),
                _ => return Err(super::state::corrupt("invalid anyHeavy String value")),
            }
        } else {
            out.push(u8::from(self.value.is_some()));
            if let Some(value) = &self.value {
                coordinator_fileformat::value_codec::write_value(&self.ty, value, out)
                    .map_err(in_state)?;
            }
        }
        out.extend_from_slice(&self.counter.to_le_bytes());
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let mut other = AnyHeavyAcc {
            ty: self.ty.clone(),
            value: None,
            counter: 0,
        };
        if self.ty == DataType::String {
            let length = i32::from_le_bytes(read_array(input)?);
            if length >= 0 {
                let length = length as usize;
                if length == 0 || length > input.len() {
                    return Err(super::state::corrupt("invalid anyHeavy String length"));
                }
                let (bytes, rest) = input.split_at(length);
                *input = rest;
                if bytes[length - 1] != 0 {
                    return Err(super::state::corrupt("unterminated anyHeavy String"));
                }
                other.value = Some(Value::string(&bytes[..length - 1]));
            }
        } else if read_flag(input, "the value flag of an anyHeavy state")? {
            other.value = Some(
                coordinator_fileformat::value_codec::read_value(&self.ty, input)
                    .map_err(in_state)?,
            );
        }
        other.counter = u64::from_le_bytes(read_array(input)?);
        self.merge(&other);
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        self.value
            .as_ref()
            .map_or(0, |value| value_bytes(value) - size_of::<Value>())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StatKind {
    VarPop,
    VarSamp,
    StddevPop,
    StddevSamp,
    CovarPop,
    CovarSamp,
    Corr,
}

impl StatKind {
    fn unary(self) -> bool {
        !matches!(self, Self::CovarPop | Self::CovarSamp | Self::Corr)
    }
}

#[derive(Debug)]
struct Statistics {
    kind: StatKind,
}

impl AggregateFunction for Statistics {
    fn bind(&self, name: &str, args: &[DataType], _: Collation) -> Result<BoundAggregate> {
        super::bind_skipping_nulls(args, |types| {
            for ty in types {
                if !(ty.is_number() || ty.is_decimal()) || !self.kind.unary() && ty.is_decimal() {
                    return Err(crate::signature::illegal_aggregate_argument(name, ty));
                }
            }
            let single = self.kind.unary() && types[0] == DataType::Float32
                || !self.kind.unary() && types.iter().all(|ty| *ty == DataType::Float32);
            let return_type = if single {
                DataType::Float32
            } else {
                DataType::Float64
            };
            let scale = |index: usize| match types.get(index) {
                Some(DataType::Decimal { scale, .. }) => Some(*scale),
                _ => None,
            };
            Ok((
                return_type,
                Arc::new(StatisticsKernel {
                    kind: self.kind,
                    single,
                    scales: [scale(0), scale(1)],
                }),
            ))
        })
    }

    fn merges_in_any_order(&self, _: &[DataType], _: Collation) -> bool {
        true
    }
}

#[derive(Debug)]
struct StatisticsKernel {
    kind: StatKind,
    single: bool,
    scales: [Option<u8>; 2],
}

impl AggregateKernel for StatisticsKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(StatisticsAcc {
            kind: self.kind,
            single: self.single,
            scales: self.scales,
            moments: [0.0; 6],
        })
    }
}

struct StatisticsAcc {
    kind: StatKind,
    single: bool,
    scales: [Option<u8>; 2],
    moments: [f64; 6],
}

struct NumericInput<'a> {
    view: ColumnViewWithNulls<'a>,
    selection: &'a RowSelection,
}

impl<'a> NumericInput<'a> {
    fn of(column: &'a Column) -> Option<Self> {
        let (buffer, selection) = column.buffer()?;
        if !matches!(
            buffer.data_type().remove_nullable(),
            DataType::Int64 | DataType::UInt64 | DataType::Float64
        ) {
            return None;
        }
        let view = buffer.view();
        matches!(
            &view.values,
            ColumnView::Int64(_) | ColumnView::UInt64(_) | ColumnView::Float64(_)
        )
        .then_some(Self { view, selection })
    }

    fn get(&self, row: usize) -> Option<f64> {
        let source = self.selection.source_row(row);
        if self.view.nulls.is_some_and(|nulls| nulls[source] != 0) {
            return None;
        }
        Some(match &self.view.values {
            ColumnView::Int64(values) => values[source] as f64,
            ColumnView::UInt64(values) => values[source] as f64,
            ColumnView::Float64(values) => values[source],
            _ => unreachable!("native 64-bit numeric buffer"),
        })
    }
}

impl StatisticsAcc {
    fn number(value: &Value, scale: Option<u8>) -> f64 {
        if let Some(scale) = scale {
            return coordinator_types::decimal_to_f64(value.as_i256().unwrap_or_default(), scale);
        }
        match value {
            Value::Float64(value) => *value,
            Value::Int64(value) => *value as f64,
            Value::UInt64(value) => *value as f64,
            Value::Int128(value) => coordinator_types::u128_from_limbs(*value) as i128 as f64,
            Value::UInt128(value) => coordinator_types::u128_from_limbs(*value) as f64,
            Value::Int256(value) => value.to_f64(),
            Value::UInt256(value) => value.to_f64(),
            _ => 0.0,
        }
    }

    fn add_moment(&mut self, at: usize, value: f64) {
        self.moments[at] += value;
        if self.single {
            self.moments[at] = self.moments[at] as f32 as f64;
        }
    }

    fn add_sample(&mut self, x: f64, y: Option<f64>) {
        self.add_moment(0, 1.0);
        self.add_moment(1, x);
        if let Some(y) = y {
            self.add_moment(2, y);
            self.add_moment(3, x * y);
            if self.kind == StatKind::Corr {
                self.add_moment(4, x * x);
                self.add_moment(5, y * y);
            }
        } else {
            self.add_moment(2, x * x);
        }
    }

    fn merge(&mut self, other: &Self) {
        for at in 0..self.moments.len() {
            self.add_moment(at, other.moments[at]);
        }
    }

    fn write_number(&self, value: f64, out: &mut Vec<u8>) {
        if self.single {
            out.extend_from_slice(&(value as f32).to_le_bytes());
        } else {
            out.extend_from_slice(&value.to_le_bytes());
        }
    }

    fn read_number(&self, input: &mut &[u8]) -> Result<f64> {
        Ok(if self.single {
            f32::from_le_bytes(read_array(input)?) as f64
        } else {
            f64::from_le_bytes(read_array(input)?)
        })
    }

    fn variance(&self, sample: bool) -> f64 {
        let count = self.moments[0];
        if count == 0.0 || sample && count <= 1.0 {
            return f64::NAN;
        }
        let divisor = if sample { count - 1.0 } else { count };
        let result = (self.moments[2] - self.moments[1] * self.moments[1] / count) / divisor;
        if result.is_nan() {
            result
        } else {
            result.max(0.0)
        }
    }

    fn covariance(&self, sample: bool) -> f64 {
        let count = self.moments[0];
        if sample && count == 0.0 {
            return f64::NAN;
        }
        let divisor = if sample { count - 1.0 } else { count };
        (self.moments[3] - self.moments[1] * self.moments[2] / count) / divisor
    }

    fn result(&self) -> f64 {
        match self.kind {
            StatKind::VarPop => self.variance(false),
            StatKind::VarSamp => self.variance(true),
            StatKind::StddevPop => self.variance(false).sqrt(),
            StatKind::StddevSamp => self.variance(true).sqrt(),
            StatKind::CovarPop => self.covariance(false),
            StatKind::CovarSamp => self.covariance(true),
            StatKind::Corr => {
                let count = self.moments[0];
                (count * self.moments[3] - self.moments[1] * self.moments[2])
                    / ((count * self.moments[4] - self.moments[1] * self.moments[1])
                        * (count * self.moments[5] - self.moments[2] * self.moments[2]))
                        .sqrt()
            }
        }
    }
}

impl AggregateAccumulator for StatisticsAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if args.iter().any(Value::is_null) {
            return Ok(());
        }
        let x = Self::number(&args[0], self.scales[0]);
        let y = (!self.kind.unary()).then(|| Self::number(&args[1], self.scales[1]));
        self.add_sample(x, y);
        Ok(())
    }

    fn step_block(&mut self, args: &[Column], ctx: &mut dyn FnContext) -> Result<()> {
        if let [column] = args
            && let Some(x) = NumericInput::of(column)
        {
            if !self.single
                && x.view.nulls.is_none()
                && let ColumnView::Float64(values) = x.view.values
                && let Some(values) = x.selection.contiguous(values)
            {
                for &value in values {
                    self.moments[0] += 1.0;
                    self.moments[1] += value;
                    self.moments[2] += value * value;
                }
                return Ok(());
            }
            for row in 0..column.len() {
                if let Some(x) = x.get(row) {
                    self.add_sample(x, None);
                }
            }
            return Ok(());
        }
        if let [left, right] = args
            && let (Some(x), Some(y)) = (NumericInput::of(left), NumericInput::of(right))
        {
            if self.kind == StatKind::Corr
                && !self.single
                && x.view.nulls.is_none()
                && y.view.nulls.is_none()
                && let ColumnView::Float64(xs) = x.view.values
                && let ColumnView::UInt64(ys) = y.view.values
                && let (Some(xs), Some(ys)) =
                    (x.selection.contiguous(xs), y.selection.contiguous(ys))
            {
                for (&x, &y) in xs.iter().zip(ys) {
                    let y = y as f64;
                    self.moments[0] += 1.0;
                    self.moments[1] += x;
                    self.moments[2] += y;
                    self.moments[3] += x * y;
                    self.moments[4] += x * x;
                    self.moments[5] += y * y;
                }
                return Ok(());
            }
            for row in 0..left.len() {
                if let (Some(x), Some(y)) = (x.get(row), y.get(row)) {
                    self.add_sample(x, Some(y));
                }
            }
            return Ok(());
        }
        let mut values = vec![Value::Null; args.len()];
        for row in 0..args.first().map_or(0, Column::len) {
            for (value, column) in values.iter_mut().zip(args) {
                *value = column.value(row)?;
            }
            self.step(&values, ctx)?;
        }
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        let result = self.result();
        Ok(Value::Float64(if self.single {
            result as f32 as f64
        } else {
            result
        }))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        let count = match self.kind {
            StatKind::CovarPop | StatKind::CovarSamp => 4,
            StatKind::Corr => 6,
            _ => 3,
        };
        for value in &self.moments[..count] {
            self.write_number(*value, out);
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let mut other = StatisticsAcc {
            kind: self.kind,
            single: self.single,
            scales: self.scales,
            moments: [0.0; 6],
        };
        let count = match self.kind {
            StatKind::CovarPop | StatKind::CovarSamp => 4,
            StatKind::Corr => 6,
            _ => 3,
        };
        for at in 0..count {
            other.moments[at] = self.read_number(input)?;
        }
        self.merge(&other);
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        0
    }
}

#[cfg(test)]
mod tests {
    use crate::FunctionRegistry;
    use crate::testing::{Ctx, aggregate};
    use coordinator_types::{Collation, DataType, Value};

    #[test]
    fn any_heavy_uses_the_single_counter_native_state() {
        let registry = FunctionRegistry::builtins();
        let bound = registry
            .resolve_aggregate("anyHeavy", 1)
            .unwrap()
            .bind("anyHeavy", &[DataType::String], Collation::Binary)
            .unwrap();
        let mut acc = bound.kernel.new_accumulator();
        let mut ctx = Ctx::default();
        for value in ["a", "b", "a", "a"] {
            acc.step(&[Value::string(value)], &mut ctx).unwrap();
        }
        let mut bytes = Vec::new();
        acc.write_state(&mut bytes).unwrap();
        let actual: String = bytes.iter().map(|byte| format!("{byte:02X}")).collect();
        assert_eq!(actual, "0200000061000200000000000000");
        assert_eq!(acc.finalize(&mut ctx).unwrap(), Value::string("a"));
    }

    #[test]
    fn moments_match_reference_values_and_empty_edges() {
        let rows = vec![
            vec![Value::Int64(1), Value::Int64(2)],
            vec![Value::Int64(2), Value::Int64(4)],
            vec![Value::Int64(3), Value::Int64(8)],
        ];
        let (value, _) = aggregate("covarSamp", &["Int64", "Int64"], &rows).unwrap();
        assert_eq!(value, Value::Float64(3.0));
        let (value, _) = aggregate("corr", &["Int64", "Int64"], &rows).unwrap();
        assert!((value.as_f64().unwrap() - 0.9819805060619657).abs() < 1e-15);
        let (value, _) = aggregate("varPop", &["Int64"], &[]).unwrap();
        assert!(value.as_f64().unwrap().is_nan());
    }
}
