/*!
 * DuckDB-compatible mathematical and statistical aggregates:
 *
 * - `product(x)`: product of all non-NULL numeric values (`Nullable(Float64)`).
 * - `skewness(x)`, `kurtosis(x)`, `kurtosis_pop(x)`: parallel-mergeable third/fourth
 *   central-moment statistics using Pébay's online formulas.
 * - `regr_count`, `regr_avgx`, `regr_avgy`, `regr_sxx`, `regr_syy`, `regr_sxy`,
 *   `regr_slope`, `regr_intercept`, `regr_r2`: SQL-standard bivariate linear regression
 *   aggregates over `(y, x)` pairs using parallel-mergeable online covariance state.
 */

use std::sync::Arc;

use coordinator_columns::{Column, ColumnView};
use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, FnContext,
    GroupAggregate,
};
use coordinator_types::{Collation, DataType, Error, Result, Value};

use super::state::read_array;
use super::statistics::{NumericInput, numeric_to_f64};
use crate::registry::{Arity, FunctionRegistry};

/** Register `product`, higher-order moment statistics, and linear regression aggregates. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_aggregate("product", Arity::Exact(1), Arc::new(ProductAgg));
    for (name, kind) in [
        ("skewness", MomentKind::Skewness),
        ("kurtosis", MomentKind::Kurtosis),
        ("kurtosis_pop", MomentKind::KurtosisPop),
    ] {
        reg.add_aggregate(name, Arity::Exact(1), Arc::new(MomentAgg { kind }));
    }
    for (name, kind) in [
        ("regr_count", RegrKind::Count),
        ("regr_avgx", RegrKind::AvgX),
        ("regr_avgy", RegrKind::AvgY),
        ("regr_sxx", RegrKind::Sxx),
        ("regr_syy", RegrKind::Syy),
        ("regr_sxy", RegrKind::Sxy),
        ("regr_slope", RegrKind::Slope),
        ("regr_intercept", RegrKind::Intercept),
        ("regr_r2", RegrKind::R2),
    ] {
        reg.add_aggregate(name, Arity::Exact(2), Arc::new(RegrAgg { kind }));
    }
}

fn decimal_scale(ty: &DataType) -> Option<u8> {
    match ty {
        DataType::Decimal { scale, .. } => Some(*scale),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// product(x)
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct ProductAgg;

impl AggregateFunction for ProductAgg {
    fn bind(&self, name: &str, args: &[DataType], _: Collation) -> Result<BoundAggregate> {
        super::bind_skipping_nulls(args, |types| {
            if !(types[0].is_number() || types[0].is_decimal()) {
                return Err(crate::signature::illegal_aggregate_argument(
                    name, &types[0],
                ));
            }
            Ok((
                DataType::Float64.make_nullable(),
                Arc::new(ProductKernel {
                    scale: decimal_scale(&types[0]),
                }),
            ))
        })
    }

    fn merges_in_any_order(&self, _: &[DataType], _: Collation) -> bool {
        true
    }
}

#[derive(Debug)]
struct ProductKernel {
    scale: Option<u8>,
}

impl AggregateKernel for ProductKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(ProductAcc {
            scale: self.scale,
            prod: 1.0,
            count: 0,
        })
    }

    fn dense_group_aggregate(&self) -> Option<Box<dyn GroupAggregate>> {
        self.scale
            .is_none()
            .then(|| Box::new(DenseProduct { states: Vec::new() }) as Box<dyn GroupAggregate>)
    }
}

struct ProductAcc {
    scale: Option<u8>,
    prod: f64,
    count: u64,
}

impl AggregateAccumulator for ProductAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if args[0].is_null() {
            return Ok(());
        }
        self.prod *= numeric_to_f64(&args[0], self.scale);
        self.count += 1;
        Ok(())
    }

    fn step_block(&mut self, args: &[Column], ctx: &mut dyn FnContext) -> Result<()> {
        if let [column] = args
            && let Some(x) = NumericInput::of(column)
        {
            if x.view.nulls.is_none()
                && let ColumnView::Float64(values) = x.view.values
                && let Some(values) = x.selection.contiguous(values)
            {
                for &v in values {
                    self.prod *= v;
                }
                self.count += values.len() as u64;
                return Ok(());
            }
            for row in 0..column.len() {
                if let Some(v) = x.get(row) {
                    self.prod *= v;
                    self.count += 1;
                }
            }
            return Ok(());
        }
        for row in 0..args[0].len() {
            let value = args[0].value(row)?;
            self.step(&[value], ctx)?;
        }
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        if self.count == 0 {
            Ok(Value::Null)
        } else {
            Ok(Value::Float64(self.prod))
        }
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(&self.prod.to_le_bytes());
        out.extend_from_slice(&self.count.to_le_bytes());
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let other_prod = f64::from_le_bytes(read_array(input)?);
        let other_count = u64::from_le_bytes(read_array(input)?);
        if other_count > 0 {
            self.prod *= other_prod;
            self.count = self.count.saturating_add(other_count);
        }
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        0
    }
}

struct DenseProduct {
    states: Vec<(f64, u64)>,
}

impl GroupAggregate for DenseProduct {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn add_groups(&mut self, count: usize) {
        self.states.resize(self.states.len() + count, (1.0, 0));
    }

    fn groups(&self) -> usize {
        self.states.len()
    }

    fn step_groups_block(
        &mut self,
        group_ids: &[u32],
        args: &[Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let column = &args[0];
        if let Some(x) = NumericInput::of(column) {
            for (row, &group) in group_ids.iter().enumerate() {
                if let Some(v) = x.get(row) {
                    let slot = &mut self.states[group as usize];
                    slot.0 *= v;
                    slot.1 += 1;
                }
            }
            return Ok(());
        }
        for (row, &group) in group_ids.iter().enumerate() {
            let value = column.value(row)?;
            if !value.is_null() {
                let slot = &mut self.states[group as usize];
                slot.0 *= numeric_to_f64(&value, None);
                slot.1 += 1;
            }
        }
        Ok(())
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<Self>()
            .ok_or_else(|| Error::internal("incompatible dense product group state"))?;
        for &(src, dst) in pairs {
            let s = other.states[src as usize];
            if s.1 > 0 {
                let d = &mut self.states[dst as usize];
                d.0 *= s.0;
                d.1 = d.1.saturating_add(s.1);
            }
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        let (prod, count) = self.states[group];
        Ok(if count == 0 {
            Value::Null
        } else {
            Value::Float64(prod)
        })
    }

    fn heap_bytes(&self) -> usize {
        self.states.capacity() * size_of::<(f64, u64)>()
    }
}

// ---------------------------------------------------------------------------
// skewness(x), kurtosis(x), kurtosis_pop(x) — Pébay online central moments
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MomentKind {
    Skewness,
    Kurtosis,
    KurtosisPop,
}

#[derive(Debug, Clone, Copy, Default)]
struct MomentState {
    n: u64,
    mean: f64,
    m2: f64,
    m3: f64,
    m4: f64,
}

impl MomentState {
    #[inline]
    fn push(&mut self, x: f64) {
        let n1 = self.n as f64;
        self.n += 1;
        let n = self.n as f64;
        let delta = x - self.mean;
        let delta_n = delta / n;
        let delta_n2 = delta_n * delta_n;
        let term1 = delta * delta_n * n1;
        self.mean += delta_n;
        self.m4 += term1 * delta_n2 * (n * n - 3.0 * n + 3.0) + 6.0 * delta_n2 * self.m2
            - 4.0 * delta_n * self.m3;
        self.m3 += term1 * delta_n * (n - 2.0) - 3.0 * delta_n * self.m2;
        self.m2 += term1;
    }

    #[inline]
    fn merge(&mut self, other: &Self) {
        if other.n == 0 {
            return;
        }
        if self.n == 0 {
            *self = *other;
            return;
        }
        let na = self.n as f64;
        let nb = other.n as f64;
        let n = na + nb;
        let delta = other.mean - self.mean;
        let delta2 = delta * delta;
        let delta3 = delta2 * delta;
        let delta4 = delta2 * delta2;
        let mean = self.mean + delta * (nb / n);
        let m2 = self.m2 + other.m2 + delta2 * (na * nb / n);
        let m3 = self.m3
            + other.m3
            + delta3 * (na * nb * (na - nb) / (n * n))
            + 3.0 * delta * ((na * other.m2 - nb * self.m2) / n);
        let m4 = self.m4
            + other.m4
            + delta4 * (na * nb * (na * na - na * nb + nb * nb) / (n * n * n))
            + 6.0 * delta2 * ((na * na * other.m2 + nb * nb * self.m2) / (n * n))
            + 4.0 * delta * ((na * other.m3 - nb * self.m3) / n);
        self.n = self.n.saturating_add(other.n);
        self.mean = mean;
        self.m2 = m2;
        self.m3 = m3;
        self.m4 = m4;
    }

    #[inline]
    fn finalize(self, kind: MomentKind) -> Value {
        let n = self.n as f64;
        match kind {
            MomentKind::Skewness => {
                if self.n < 3 || self.m2 <= 0.0 {
                    return Value::Null;
                }
                let m2 = self.m2 / n;
                let m3 = self.m3 / n;
                Value::Float64(((n * (n - 1.0)).sqrt() / (n - 2.0)) * (m3 / (m2 * m2.sqrt())))
            }
            MomentKind::Kurtosis => {
                if self.n < 4 || self.m2 <= 0.0 {
                    return Value::Null;
                }
                let ratio = n * self.m4 / (self.m2 * self.m2);
                Value::Float64(
                    ((n - 1.0) / ((n - 2.0) * (n - 3.0))) * ((n + 1.0) * ratio - 3.0 * (n - 1.0)),
                )
            }
            MomentKind::KurtosisPop => {
                if self.n == 0 || self.m2 <= 0.0 {
                    return Value::Null;
                }
                Value::Float64(n * self.m4 / (self.m2 * self.m2) - 3.0)
            }
        }
    }
}

#[derive(Debug)]
struct MomentAgg {
    kind: MomentKind,
}

impl AggregateFunction for MomentAgg {
    fn bind(&self, name: &str, args: &[DataType], _: Collation) -> Result<BoundAggregate> {
        super::bind_skipping_nulls(args, |types| {
            if !(types[0].is_number() || types[0].is_decimal()) {
                return Err(crate::signature::illegal_aggregate_argument(
                    name, &types[0],
                ));
            }
            Ok((
                DataType::Float64.make_nullable(),
                Arc::new(MomentKernel {
                    kind: self.kind,
                    scale: decimal_scale(&types[0]),
                }),
            ))
        })
    }

    fn merges_in_any_order(&self, _: &[DataType], _: Collation) -> bool {
        true
    }
}

#[derive(Debug)]
struct MomentKernel {
    kind: MomentKind,
    scale: Option<u8>,
}

impl AggregateKernel for MomentKernel {
    fn can_skip_group(&self) -> bool {
        true
    }

    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(MomentAcc {
            kind: self.kind,
            scale: self.scale,
            state: MomentState::default(),
        })
    }

    fn dense_group_aggregate(&self) -> Option<Box<dyn GroupAggregate>> {
        self.scale.is_none().then(|| {
            Box::new(DenseMomentStats {
                kind: self.kind,
                states: Vec::new(),
            }) as Box<dyn GroupAggregate>
        })
    }
}

struct MomentAcc {
    kind: MomentKind,
    scale: Option<u8>,
    state: MomentState,
}

impl AggregateAccumulator for MomentAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if args[0].is_null() {
            return Ok(());
        }
        self.state.push(numeric_to_f64(&args[0], self.scale));
        Ok(())
    }

    fn step_block(&mut self, args: &[Column], ctx: &mut dyn FnContext) -> Result<()> {
        if let [column] = args
            && let Some(x) = NumericInput::of(column)
        {
            for row in 0..column.len() {
                if let Some(v) = x.get(row) {
                    self.state.push(v);
                }
            }
            return Ok(());
        }
        for row in 0..args[0].len() {
            let value = args[0].value(row)?;
            self.step(&[value], ctx)?;
        }
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(self.state.finalize(self.kind))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(&self.state.n.to_le_bytes());
        out.extend_from_slice(&self.state.mean.to_le_bytes());
        out.extend_from_slice(&self.state.m2.to_le_bytes());
        out.extend_from_slice(&self.state.m3.to_le_bytes());
        out.extend_from_slice(&self.state.m4.to_le_bytes());
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let other = MomentState {
            n: u64::from_le_bytes(read_array(input)?),
            mean: f64::from_le_bytes(read_array(input)?),
            m2: f64::from_le_bytes(read_array(input)?),
            m3: f64::from_le_bytes(read_array(input)?),
            m4: f64::from_le_bytes(read_array(input)?),
        };
        self.state.merge(&other);
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        0
    }
}

struct DenseMomentStats {
    kind: MomentKind,
    states: Vec<MomentState>,
}

impl GroupAggregate for DenseMomentStats {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn add_groups(&mut self, count: usize) {
        self.states
            .resize(self.states.len() + count, MomentState::default());
    }

    fn groups(&self) -> usize {
        self.states.len()
    }

    fn step_groups_block(
        &mut self,
        group_ids: &[u32],
        args: &[Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let column = &args[0];
        if let Some(x) = NumericInput::of(column) {
            for (row, &group) in group_ids.iter().enumerate() {
                if let Some(v) = x.get(row) {
                    self.states[group as usize].push(v);
                }
            }
            return Ok(());
        }
        for (row, &group) in group_ids.iter().enumerate() {
            let value = column.value(row)?;
            if !value.is_null() {
                self.states[group as usize].push(numeric_to_f64(&value, None));
            }
        }
        Ok(())
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<Self>()
            .ok_or_else(|| Error::internal("incompatible dense moment statistics group state"))?;
        for &(src, dst) in pairs {
            self.states[dst as usize].merge(&other.states[src as usize]);
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        Ok(self.states[group].finalize(self.kind))
    }

    fn heap_bytes(&self) -> usize {
        self.states.capacity() * size_of::<MomentState>()
    }
}

// ---------------------------------------------------------------------------
// Linear regression aggregates: regr_*(y, x)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RegrKind {
    Count,
    AvgX,
    AvgY,
    Sxx,
    Syy,
    Sxy,
    Slope,
    Intercept,
    R2,
}

#[derive(Debug, Clone, Copy, Default)]
struct RegrState {
    n: u64,
    mean_x: f64,
    mean_y: f64,
    m2_x: f64,
    m2_y: f64,
    c_xy: f64,
}

impl RegrState {
    /** Push one non-NULL `(y, x)` pair (SQL standard argument order). */
    #[inline]
    fn push(&mut self, y: f64, x: f64) {
        self.n += 1;
        let n = self.n as f64;
        let dx = x - self.mean_x;
        let dy = y - self.mean_y;
        self.mean_x += dx / n;
        self.mean_y += dy / n;
        let dx2 = x - self.mean_x;
        let dy2 = y - self.mean_y;
        self.m2_x += dx * dx2;
        self.m2_y += dy * dy2;
        self.c_xy += dx * dy2;
    }

    #[inline]
    fn merge(&mut self, other: &Self) {
        if other.n == 0 {
            return;
        }
        if self.n == 0 {
            *self = *other;
            return;
        }
        let na = self.n as f64;
        let nb = other.n as f64;
        let n = na + nb;
        let dx = other.mean_x - self.mean_x;
        let dy = other.mean_y - self.mean_y;
        self.mean_x += dx * (nb / n);
        self.mean_y += dy * (nb / n);
        let factor = na * nb / n;
        self.m2_x += other.m2_x + dx * dx * factor;
        self.m2_y += other.m2_y + dy * dy * factor;
        self.c_xy += other.c_xy + dx * dy * factor;
        self.n = self.n.saturating_add(other.n);
    }

    #[inline]
    fn finalize(self, kind: RegrKind) -> Value {
        if kind == RegrKind::Count {
            return Value::UInt64(self.n);
        }
        if self.n == 0 {
            return Value::Null;
        }
        match kind {
            RegrKind::Count => unreachable!(),
            RegrKind::AvgX => Value::Float64(self.mean_x),
            RegrKind::AvgY => Value::Float64(self.mean_y),
            RegrKind::Sxx => Value::Float64(self.m2_x),
            RegrKind::Syy => Value::Float64(self.m2_y),
            RegrKind::Sxy => Value::Float64(self.c_xy),
            RegrKind::Slope => {
                if self.m2_x == 0.0 {
                    Value::Null
                } else {
                    Value::Float64(self.c_xy / self.m2_x)
                }
            }
            RegrKind::Intercept => {
                if self.m2_x == 0.0 {
                    Value::Null
                } else {
                    Value::Float64(self.mean_y - (self.c_xy / self.m2_x) * self.mean_x)
                }
            }
            RegrKind::R2 => {
                if self.m2_x == 0.0 {
                    Value::Null
                } else if self.m2_x.is_nan() || self.c_xy.is_nan() {
                    Value::Float64(f64::NAN)
                } else if self.m2_y == 0.0 {
                    Value::Float64(1.0)
                } else {
                    Value::Float64((self.c_xy * self.c_xy) / (self.m2_x * self.m2_y))
                }
            }
        }
    }
}

#[derive(Debug)]
struct RegrAgg {
    kind: RegrKind,
}

impl AggregateFunction for RegrAgg {
    fn bind(&self, name: &str, args: &[DataType], _: Collation) -> Result<BoundAggregate> {
        let bind_inner = |types: &[DataType]| -> Result<(DataType, Arc<dyn AggregateKernel>)> {
            for ty in types {
                if !(ty.is_number() || ty.is_decimal()) {
                    return Err(crate::signature::illegal_aggregate_argument(name, ty));
                }
            }
            let return_type = if self.kind == RegrKind::Count {
                DataType::UInt64
            } else {
                DataType::Float64.make_nullable()
            };
            Ok((
                return_type,
                Arc::new(RegrKernel {
                    kind: self.kind,
                    scales: [decimal_scale(&types[0]), decimal_scale(&types[1])],
                }),
            ))
        };
        if self.kind == RegrKind::Count {
            // `regr_count` always returns a non-nullable UInt64 count (0 when either input
            // is NULL-typed), never NULL, while still validating the other argument's type.
            let stripped: Vec<DataType> = args
                .iter()
                .map(|t| t.storage_type().remove_low_cardinality_recursive())
                .collect();
            if stripped.iter().any(DataType::is_only_null) {
                for ty in &stripped {
                    if !ty.is_only_null() {
                        let inner = ty.remove_nullable();
                        if !(inner.is_number() || inner.is_decimal()) {
                            return Err(crate::signature::illegal_aggregate_argument(name, inner));
                        }
                    }
                }
                return Ok(BoundAggregate {
                    return_type: DataType::UInt64,
                    kernel: Arc::new(RegrKernel {
                        kind: RegrKind::Count,
                        scales: [None, None],
                    }),
                });
            }
            super::bind_skipping_nulls_legacy(args, bind_inner)
        } else {
            super::bind_skipping_nulls(args, bind_inner)
        }
    }

    fn merges_in_any_order(&self, _: &[DataType], _: Collation) -> bool {
        true
    }
}

#[derive(Debug)]
struct RegrKernel {
    kind: RegrKind,
    scales: [Option<u8>; 2],
}

impl AggregateKernel for RegrKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(RegrAcc {
            kind: self.kind,
            scales: self.scales,
            state: RegrState::default(),
        })
    }

    fn dense_group_aggregate(&self) -> Option<Box<dyn GroupAggregate>> {
        (self.scales == [None, None]).then(|| {
            Box::new(DenseRegrStats {
                kind: self.kind,
                states: Vec::new(),
            }) as Box<dyn GroupAggregate>
        })
    }
}

struct RegrAcc {
    kind: RegrKind,
    scales: [Option<u8>; 2],
    state: RegrState,
}

impl AggregateAccumulator for RegrAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if args[0].is_null() || args[1].is_null() {
            return Ok(());
        }
        let y = numeric_to_f64(&args[0], self.scales[0]);
        let x = numeric_to_f64(&args[1], self.scales[1]);
        self.state.push(y, x);
        Ok(())
    }

    fn step_block(&mut self, args: &[Column], ctx: &mut dyn FnContext) -> Result<()> {
        if let [y_col, x_col] = args
            && let (Some(y), Some(x)) = (NumericInput::of(y_col), NumericInput::of(x_col))
        {
            for row in 0..y_col.len() {
                if let (Some(yv), Some(xv)) = (y.get(row), x.get(row)) {
                    self.state.push(yv, xv);
                }
            }
            return Ok(());
        }
        for row in 0..args[0].len() {
            let yv = args[0].value(row)?;
            let xv = args[1].value(row)?;
            self.step(&[yv, xv], ctx)?;
        }
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(self.state.finalize(self.kind))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(&self.state.n.to_le_bytes());
        out.extend_from_slice(&self.state.mean_x.to_le_bytes());
        out.extend_from_slice(&self.state.mean_y.to_le_bytes());
        out.extend_from_slice(&self.state.m2_x.to_le_bytes());
        out.extend_from_slice(&self.state.m2_y.to_le_bytes());
        out.extend_from_slice(&self.state.c_xy.to_le_bytes());
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let other = RegrState {
            n: u64::from_le_bytes(read_array(input)?),
            mean_x: f64::from_le_bytes(read_array(input)?),
            mean_y: f64::from_le_bytes(read_array(input)?),
            m2_x: f64::from_le_bytes(read_array(input)?),
            m2_y: f64::from_le_bytes(read_array(input)?),
            c_xy: f64::from_le_bytes(read_array(input)?),
        };
        self.state.merge(&other);
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        0
    }
}

struct DenseRegrStats {
    kind: RegrKind,
    states: Vec<RegrState>,
}

impl GroupAggregate for DenseRegrStats {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn add_groups(&mut self, count: usize) {
        self.states
            .resize(self.states.len() + count, RegrState::default());
    }

    fn groups(&self) -> usize {
        self.states.len()
    }

    fn step_groups_block(
        &mut self,
        group_ids: &[u32],
        args: &[Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let (y_col, x_col) = (&args[0], &args[1]);
        if let (Some(y), Some(x)) = (NumericInput::of(y_col), NumericInput::of(x_col)) {
            for (row, &group) in group_ids.iter().enumerate() {
                if let (Some(yv), Some(xv)) = (y.get(row), x.get(row)) {
                    self.states[group as usize].push(yv, xv);
                }
            }
            return Ok(());
        }
        for (row, &group) in group_ids.iter().enumerate() {
            let yv = y_col.value(row)?;
            let xv = x_col.value(row)?;
            if !yv.is_null() && !xv.is_null() {
                self.states[group as usize]
                    .push(numeric_to_f64(&yv, None), numeric_to_f64(&xv, None));
            }
        }
        Ok(())
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<Self>()
            .ok_or_else(|| Error::internal("incompatible dense regression group state"))?;
        for &(src, dst) in pairs {
            self.states[dst as usize].merge(&other.states[src as usize]);
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        Ok(self.states[group].finalize(self.kind))
    }

    fn heap_bytes(&self) -> usize {
        self.states.capacity() * size_of::<RegrState>()
    }
}

#[cfg(test)]
mod tests {
    use coordinator_types::{DataType, Value};

    use crate::testing::aggregate;

    #[test]
    fn product_handles_values_and_empty_groups() {
        let rows = vec![
            vec![Value::Int64(2)],
            vec![Value::Int64(3)],
            vec![Value::Int64(4)],
        ];
        let (value, ty) = aggregate("product", &["Int64"], &rows).unwrap();
        assert_eq!(ty, DataType::Float64.make_nullable());
        assert_eq!(value, Value::Float64(24.0));

        let (empty, _) = aggregate("product", &["Int64"], &[]).unwrap();
        assert_eq!(empty, Value::Null);
    }

    #[test]
    fn skewness_and_kurtosis_match_reference_values() {
        let rows: Vec<Vec<Value>> = [1.0, 2.0, 3.0, 4.0]
            .into_iter()
            .map(|x| vec![Value::Float64(x)])
            .collect();
        let (skew, _) = aggregate("skewness", &["Float64"], &rows).unwrap();
        assert!(skew.as_f64().unwrap().abs() < 1e-12);
        let (kurt, _) = aggregate("kurtosis", &["Float64"], &rows).unwrap();
        assert!((kurt.as_f64().unwrap() - (-1.2)).abs() < 1e-12);
        let (kurt_pop, _) = aggregate("kurtosis_pop", &["Float64"], &rows).unwrap();
        assert!((kurt_pop.as_f64().unwrap() - (-1.36)).abs() < 1e-12);
    }

    #[test]
    fn linear_regression_matches_exact_line() {
        // y = 2 * x + 1 over x in {1, 2, 3, 4}
        let rows = vec![
            vec![Value::Float64(3.0), Value::Float64(1.0)],
            vec![Value::Float64(5.0), Value::Float64(2.0)],
            vec![Value::Float64(7.0), Value::Float64(3.0)],
            vec![Value::Float64(9.0), Value::Float64(4.0)],
        ];
        assert_eq!(
            aggregate("regr_count", &["Float64", "Float64"], &rows)
                .unwrap()
                .0,
            Value::UInt64(4)
        );
        assert_eq!(
            aggregate("regr_avgx", &["Float64", "Float64"], &rows)
                .unwrap()
                .0,
            Value::Float64(2.5)
        );
        assert_eq!(
            aggregate("regr_avgy", &["Float64", "Float64"], &rows)
                .unwrap()
                .0,
            Value::Float64(6.0)
        );
        assert!(
            (aggregate("regr_sxx", &["Float64", "Float64"], &rows)
                .unwrap()
                .0
                .as_f64()
                .unwrap()
                - 5.0)
                .abs()
                < 1e-12
        );
        assert!(
            (aggregate("regr_syy", &["Float64", "Float64"], &rows)
                .unwrap()
                .0
                .as_f64()
                .unwrap()
                - 20.0)
                .abs()
                < 1e-12
        );
        assert!(
            (aggregate("regr_sxy", &["Float64", "Float64"], &rows)
                .unwrap()
                .0
                .as_f64()
                .unwrap()
                - 10.0)
                .abs()
                < 1e-12
        );
        assert!(
            (aggregate("regr_slope", &["Float64", "Float64"], &rows)
                .unwrap()
                .0
                .as_f64()
                .unwrap()
                - 2.0)
                .abs()
                < 1e-12
        );
        assert!(
            (aggregate("regr_intercept", &["Float64", "Float64"], &rows)
                .unwrap()
                .0
                .as_f64()
                .unwrap()
                - 1.0)
                .abs()
                < 1e-12
        );
        assert!(
            (aggregate("regr_r2", &["Float64", "Float64"], &rows)
                .unwrap()
                .0
                .as_f64()
                .unwrap()
                - 1.0)
                .abs()
                < 1e-12
        );
    }

    #[test]
    fn regr_count_with_null_literal_returns_zero_uint64_and_validates_other_arg() {
        let rows = vec![vec![Value::Null, Value::Int64(1)]];
        let (val, ty) = aggregate("regr_count", &["Nullable(Nothing)", "Int64"], &rows).unwrap();
        assert_eq!(ty, DataType::UInt64);
        assert_eq!(val, Value::UInt64(0));

        let err = aggregate("regr_count", &["Nullable(Nothing)", "String"], &[]).unwrap_err();
        assert_eq!(
            err.error_code(),
            coordinator_types::ErrorCode::IllegalTypeOfArgument
        );
    }

    #[test]
    fn regr_r2_propagates_nan_instead_of_returning_one_for_constant_y() {
        let horizontal = vec![
            vec![Value::Float64(5.0), Value::Float64(1.0)],
            vec![Value::Float64(5.0), Value::Float64(2.0)],
        ];
        assert_eq!(
            aggregate("regr_r2", &["Float64", "Float64"], &horizontal)
                .unwrap()
                .0,
            Value::Float64(1.0)
        );

        let with_nan = vec![
            vec![Value::Float64(5.0), Value::Float64(1.0)],
            vec![Value::Float64(5.0), Value::Float64(f64::NAN)],
        ];
        assert!(
            aggregate("regr_r2", &["Float64", "Float64"], &with_nan)
                .unwrap()
                .0
                .as_f64()
                .unwrap()
                .is_nan()
        );

        let with_inf = vec![
            vec![Value::Float64(5.0), Value::Float64(1.0)],
            vec![Value::Float64(5.0), Value::Float64(f64::INFINITY)],
        ];
        assert!(
            aggregate("regr_r2", &["Float64", "Float64"], &with_inf)
                .unwrap()
                .0
                .as_f64()
                .unwrap()
                .is_nan()
        );
    }
}
