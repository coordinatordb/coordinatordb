/*! Exact, weighted, deterministic, timing, reservoir-sampled, and t-digest quantiles with native states. */

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;

use coordinator_columns::{Column, ColumnView, RowSelection};
use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, FnContext,
    GroupAggregate,
};
use coordinator_types::{
    AggregateParam, Collation, DataType, I256, NullOrder, Result, U256, Value, compare_values,
    value_bytes,
};

use super::state::{
    in_state, read_array, read_string, read_var_uint, write_string, write_var_uint,
};
use crate::registry::{Arity, FunctionRegistry};
use crate::scalar::hash::int_hash64;

pub(crate) fn register(reg: &mut FunctionRegistry) {
    let reservoir = Arc::new(QuantileAgg {
        kind: QuantileKind::Reservoir,
        many: false,
    });
    reg.add_aggregate("quantile", Arity::Exact(1), reservoir.clone());
    reg.add_aggregate("median", Arity::Exact(1), reservoir);
    reg.add_aggregate(
        "quantiles",
        Arity::Exact(1),
        Arc::new(QuantileAgg {
            kind: QuantileKind::Reservoir,
            many: true,
        }),
    );
    reg.add_aggregate(
        "quantileExact",
        Arity::Exact(1),
        Arc::new(QuantileAgg {
            kind: QuantileKind::Exact,
            many: false,
        }),
    );
    reg.add_aggregate(
        "quantilesExact",
        Arity::Exact(1),
        Arc::new(QuantileAgg {
            kind: QuantileKind::Exact,
            many: true,
        }),
    );
    let digest = Arc::new(QuantileAgg {
        kind: QuantileKind::Digest,
        many: false,
    });
    reg.add_aggregate("quantileTDigest", Arity::Exact(1), digest.clone());
    reg.add_aggregate("medianTDigest", Arity::Exact(1), digest);
    reg.add_aggregate(
        "quantilesTDigest",
        Arity::Exact(1),
        Arc::new(QuantileAgg {
            kind: QuantileKind::Digest,
            many: true,
        }),
    );
    for (kind, single, plural, median, arity) in [
        (
            QuantileKind::Deterministic,
            "quantileDeterministic",
            "quantilesDeterministic",
            "medianDeterministic",
            2,
        ),
        (
            QuantileKind::ExactWeighted,
            "quantileExactWeighted",
            "quantilesExactWeighted",
            "medianExactWeighted",
            2,
        ),
        (
            QuantileKind::DigestWeighted,
            "quantileTDigestWeighted",
            "quantilesTDigestWeighted",
            "medianTDigestWeighted",
            2,
        ),
        (
            QuantileKind::Timing,
            "quantileTiming",
            "quantilesTiming",
            "medianTiming",
            1,
        ),
        (
            QuantileKind::TimingWeighted,
            "quantileTimingWeighted",
            "quantilesTimingWeighted",
            "medianTimingWeighted",
            2,
        ),
    ] {
        let function = Arc::new(QuantileAgg { kind, many: false });
        reg.add_aggregate(single, Arity::Exact(arity), function.clone());
        reg.add_aggregate(median, Arity::Exact(arity), function);
        reg.add_aggregate(
            plural,
            Arity::Exact(arity),
            Arc::new(QuantileAgg { kind, many: true }),
        );
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QuantileKind {
    Exact,
    Reservoir,
    Digest,
    Deterministic,
    ExactWeighted,
    DigestWeighted,
    Timing,
    TimingWeighted,
}

#[derive(Debug)]
struct QuantileAgg {
    kind: QuantileKind,
    many: bool,
}

fn levels(params: &[AggregateParam], many: bool) -> Result<Vec<f64>> {
    if !many && params.len() > 1 || many && params.is_empty() {
        return Err(coordinator_types::Error::new(
            coordinator_types::ErrorCode::WrongArgumentCount,
            if many {
                "quantiles requires at least one level parameter"
            } else {
                "quantile requires one level parameter or less"
            },
        ));
    }
    if params.is_empty() {
        return Ok(if many { vec![0.0, 0.5, 1.0] } else { vec![0.5] });
    }
    params
        .iter()
        .map(|param| {
            let level = match param {
                AggregateParam::UInt(n) => *n as f64,
                AggregateParam::Int(n) => *n as f64,
                AggregateParam::Float(n) => *n,
                AggregateParam::Bool(n) => u8::from(*n) as f64,
                _ => f64::NAN,
            };
            if !level.is_finite() || !(0.0..=1.0).contains(&level) {
                return Err(coordinator_types::Error::new(
                    coordinator_types::ErrorCode::InvalidArgument,
                    "quantile level must be a number between 0 and 1",
                ));
            }
            Ok(level)
        })
        .collect()
}

fn temporal(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Date | DataType::Date32 | DataType::DateTime(_) | DataType::DateTime64(..)
    )
}

impl QuantileAgg {
    fn bind_version(
        &self,
        params: &[AggregateParam],
        args: &[DataType],
        version: Option<u32>,
    ) -> Result<BoundAggregate> {
        let levels = levels(params, self.many)?;
        let kind = self.kind;
        let many = self.many;
        super::bind_skipping_nulls(args, |types| {
            let input = types[0].remove_low_cardinality_recursive();
            let extended = matches!(
                kind,
                QuantileKind::Exact | QuantileKind::Reservoir | QuantileKind::ExactWeighted
            );
            if !(input.is_number()
                || temporal(&input) && (extended || !matches!(input, DataType::DateTime64(..)))
                || extended && input.is_decimal())
            {
                return Err(crate::signature::illegal_aggregate_argument(
                    "quantile", &input,
                ));
            }
            if types.len() == 2 && !types[1].is_unsigned_integer() {
                return Err(crate::signature::illegal_aggregate_argument(
                    "quantile weight",
                    &types[1],
                ));
            }
            let scalar = match kind {
                QuantileKind::Exact | QuantileKind::ExactWeighted => input.clone(),
                QuantileKind::Reservoir | QuantileKind::Deterministic
                    if temporal(&input) || input.is_decimal() =>
                {
                    input.clone()
                }
                QuantileKind::Reservoir | QuantileKind::Deterministic => DataType::Float64,
                QuantileKind::Digest | QuantileKind::DigestWeighted if temporal(&input) => {
                    input.clone()
                }
                QuantileKind::Digest | QuantileKind::DigestWeighted => DataType::Float32,
                QuantileKind::Timing | QuantileKind::TimingWeighted => DataType::Float32,
            };
            let return_type = if many {
                DataType::Array(Box::new(scalar).into())
            } else {
                scalar
            };
            Ok((
                return_type,
                Arc::new(QuantileKernel {
                    kind,
                    many,
                    levels,
                    ty: input,
                    version,
                }),
            ))
        })
    }
}

impl AggregateFunction for QuantileAgg {
    fn bind(&self, name: &str, args: &[DataType], collation: Collation) -> Result<BoundAggregate> {
        self.bind_with_params(name, &[], args, collation)
    }

    fn bind_with_params(
        &self,
        _: &str,
        params: &[AggregateParam],
        args: &[DataType],
        _: Collation,
    ) -> Result<BoundAggregate> {
        self.bind_version(params, args, self.state_version())
    }

    fn state_version(&self) -> Option<u32> {
        (self.kind == QuantileKind::Deterministic).then_some(1)
    }

    fn bind_state_with_params(
        &self,
        _: &str,
        params: &[AggregateParam],
        args: &[DataType],
        _: Collation,
        version: Option<u32>,
    ) -> Result<BoundAggregate> {
        if self.kind == QuantileKind::Deterministic
            && let Some(v) = version
            && v > 1
        {
            return Err(coordinator_types::Error::new(
                coordinator_types::ErrorCode::InvalidArgument,
                format!("Unsupported quantileDeterministic state version {v}"),
            ));
        }
        self.bind_version(params, args, version)
    }

    fn merges_in_any_order_with_params(
        &self,
        _: &[AggregateParam],
        _: &[DataType],
        _: Collation,
    ) -> bool {
        matches!(
            self.kind,
            QuantileKind::Exact
                | QuantileKind::Deterministic
                | QuantileKind::ExactWeighted
                | QuantileKind::Timing
                | QuantileKind::TimingWeighted
        )
    }
}

enum ExactSamples {
    UInt64(Vec<u64>),
    Int64(Vec<i64>),
    Float64(Vec<f64>),
    UInt128(Vec<u128>),
    Int128(Vec<i128>),
    UInt256(Vec<U256>),
    Int256(Vec<I256>),
    Generic(Vec<Value>),
}

impl ExactSamples {
    fn new(ty: &DataType) -> Self {
        match ty {
            DataType::Bool
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date
            | DataType::DateTime(_) => Self::UInt64(Vec::new()),
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::DateTime64(..) => Self::Int64(Vec::new()),
            DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
                Self::Float64(Vec::new())
            }
            DataType::UInt128 => Self::UInt128(Vec::new()),
            DataType::Int128 => Self::Int128(Vec::new()),
            DataType::UInt256 => Self::UInt256(Vec::new()),
            DataType::Int256 => Self::Int256(Vec::new()),
            DataType::Decimal { precision, .. } if *precision <= 18 => Self::Int64(Vec::new()),
            DataType::Decimal { precision, .. } if *precision <= 38 => Self::Int128(Vec::new()),
            DataType::Decimal { .. } => Self::Int256(Vec::new()),
            _ => Self::Generic(Vec::new()),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::UInt64(values) => values.len(),
            Self::Int64(values) => values.len(),
            Self::Float64(values) => values.len(),
            Self::UInt128(values) => values.len(),
            Self::Int128(values) => values.len(),
            Self::UInt256(values) => values.len(),
            Self::Int256(values) => values.len(),
            Self::Generic(values) => values.len(),
        }
    }

    fn push(&mut self, value: &Value) {
        match self {
            Self::UInt64(values) => values.push(value.as_u64().expect("exact unsigned sample")),
            Self::Int64(values) => values.push(value.as_i64().expect("exact signed sample")),
            Self::Float64(values) => values.push(value.as_f64().expect("exact float sample")),
            Self::UInt128(values) => values.push(value.as_u128().expect("exact UInt128 sample")),
            Self::Int128(values) => values.push(value.as_i128().expect("exact Int128 sample")),
            Self::UInt256(values) => values.push(value.as_u256().expect("exact UInt256 sample")),
            Self::Int256(values) => values.push(value.as_i256().expect("exact Int256 sample")),
            Self::Generic(values) => values.push(value.clone()),
        }
    }

    fn value(&self, index: usize) -> Value {
        match self {
            Self::UInt64(values) => Value::UInt64(values[index]),
            Self::Int64(values) => Value::Int64(values[index]),
            Self::Float64(values) => Value::Float64(values[index]),
            Self::UInt128(values) => Value::from_u128(values[index]),
            Self::Int128(values) => Value::from_i128(values[index]),
            Self::UInt256(values) => Value::UInt256(Box::new(values[index])),
            Self::Int256(values) => Value::Int256(Box::new(values[index])),
            Self::Generic(values) => values[index].clone(),
        }
    }

    fn select(&mut self, start: usize, index: usize, ty: &DataType) -> Value {
        let relative = index - start;
        match self {
            Self::UInt64(values) => Value::UInt64(*values[start..].select_nth_unstable(relative).1),
            Self::Int64(values) => Value::Int64(*values[start..].select_nth_unstable(relative).1),
            Self::Float64(values) => {
                let (_, value, _) = values[start..]
                    .select_nth_unstable_by(relative, |left, right| {
                        left.partial_cmp(right).unwrap_or(Ordering::Equal)
                    });
                Value::Float64(*value)
            }
            Self::UInt128(values) => {
                Value::from_u128(*values[start..].select_nth_unstable(relative).1)
            }
            Self::Int128(values) => {
                Value::from_i128(*values[start..].select_nth_unstable(relative).1)
            }
            Self::UInt256(values) => {
                Value::UInt256(Box::new(*values[start..].select_nth_unstable(relative).1))
            }
            Self::Int256(values) => {
                Value::Int256(Box::new(*values[start..].select_nth_unstable(relative).1))
            }
            Self::Generic(values) => {
                let (_, value, _) =
                    values[start..].select_nth_unstable_by(relative, |left, right| {
                        compare_values(ty, left, right, NullOrder::Greatest, Collation::Binary)
                    });
                value.clone()
            }
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::UInt64(values) => values.capacity() * size_of::<u64>(),
            Self::Int64(values) => values.capacity() * size_of::<i64>(),
            Self::Float64(values) => values.capacity() * size_of::<f64>(),
            Self::UInt128(values) => values.capacity() * size_of::<u128>(),
            Self::Int128(values) => values.capacity() * size_of::<i128>(),
            Self::UInt256(values) => values.capacity() * size_of::<U256>(),
            Self::Int256(values) => values.capacity() * size_of::<I256>(),
            Self::Generic(values) => {
                values.capacity() * size_of::<Value>()
                    + values
                        .iter()
                        .map(|value| value_bytes(value) - size_of::<Value>())
                        .sum::<usize>()
            }
        }
    }
}

#[derive(Debug)]
struct QuantileKernel {
    kind: QuantileKind,
    many: bool,
    levels: Vec<f64>,
    ty: DataType,
    version: Option<u32>,
}

impl AggregateKernel for QuantileKernel {
    fn can_skip_group(&self) -> bool {
        true
    }

    fn supports_ordered_runs(&self) -> bool {
        self.kind == QuantileKind::Exact && self.ty == DataType::Float64
    }

    fn exact_float_quantile_level(&self) -> Option<f64> {
        (self.kind == QuantileKind::Exact && !self.many && self.ty == DataType::Float64)
            .then(|| self.levels[0])
    }

    fn dense_group_aggregate(&self) -> Option<Box<dyn GroupAggregate>> {
        (self.kind == QuantileKind::Exact && self.ty == DataType::Float64).then(|| {
            Box::new(ExactFloatGroups {
                levels: self.levels.clone(),
                many: self.many,
                groups: Vec::new(),
                capacity: 0,
            }) as Box<dyn GroupAggregate>
        })
    }

    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        let kind = self.kind;
        let ty = self.ty.clone();
        Box::new(QuantileAcc {
            kind,
            ty,
            levels: self.levels.clone(),
            many: self.many,
            version: self.version,
            exact: ExactSamples::new(&self.ty),
            float_parts: Vec::new(),
            float_bins: None,
            weighted_exact: HashMap::new(),
            weighted_order: Vec::new(),
            reservoir: Reservoir::default(),
            deterministic: Deterministic::default(),
            digest: Digest::default(),
            timing: Timing::default(),
        })
    }
}

const EXACT_FLOAT_CHUNK: usize = 8_192;

/**
 * Append exact `Float64` samples into fixed 64 KiB chunks per group so large groups avoid
 * power-of-two `Vec` over-allocation and owned partial merges move chunks with zero copies.
 */
struct ExactFloatGroups {
    levels: Vec<f64>,
    many: bool,
    groups: Vec<Vec<Vec<f64>>>,
    capacity: usize,
}

impl ExactFloatGroups {
    #[inline]
    fn push_value(group: &mut Vec<Vec<f64>>, capacity: &mut usize, value: f64) {
        if value.is_nan() {
            return;
        }
        if let Some(last) = group.last_mut() {
            if last.len() < last.capacity() {
                last.push(value);
                return;
            }
            if last.capacity() < EXACT_FLOAT_CHUNK {
                let old_cap = last.capacity();
                let target = (old_cap * 2).min(EXACT_FLOAT_CHUNK);
                last.reserve_exact(target - last.len());
                *capacity += last.capacity() - old_cap;
                last.push(value);
                return;
            }
        }
        let cap = if group.is_empty() {
            16
        } else {
            EXACT_FLOAT_CHUNK
        };
        let mut chunk = Vec::with_capacity(cap);
        *capacity += chunk.capacity();
        chunk.push(value);
        group.push(chunk);
    }

    fn push_slice(group: &mut Vec<Vec<f64>>, capacity: &mut usize, mut slice: &[f64]) {
        if slice.is_empty() {
            return;
        }
        if slice.iter().any(|v| v.is_nan()) {
            for &value in slice {
                Self::push_value(group, capacity, value);
            }
            return;
        }
        while !slice.is_empty() {
            if let Some(last) = group.last_mut() {
                if last.capacity() < EXACT_FLOAT_CHUNK && slice.len() > last.capacity() - last.len()
                {
                    let old_cap = last.capacity();
                    let target = (last.len() + slice.len()).min(EXACT_FLOAT_CHUNK);
                    last.reserve_exact(target - last.len());
                    *capacity += last.capacity() - old_cap;
                }
                let room = last.capacity() - last.len();
                if room > 0 {
                    let take = slice.len().min(room);
                    last.extend_from_slice(&slice[..take]);
                    slice = &slice[take..];
                    continue;
                }
            }
            let take = slice.len().min(EXACT_FLOAT_CHUNK);
            let cap = if group.is_empty() && take < EXACT_FLOAT_CHUNK {
                take.max(16)
            } else {
                EXACT_FLOAT_CHUNK
            };
            let mut chunk = Vec::with_capacity(cap);
            *capacity += chunk.capacity();
            chunk.extend_from_slice(&slice[..take]);
            group.push(chunk);
            slice = &slice[take..];
        }
    }

    fn select_levels(chunks: &mut [Vec<f64>], levels: &[f64]) -> Vec<Value> {
        let rows: usize = chunks.iter().map(Vec::len).sum();
        if rows == 0 {
            return vec![Value::Float64(f64::NAN); levels.len()];
        }
        let mut order: Vec<usize> = (0..levels.len()).collect();
        order.sort_by(|&a, &b| levels[a].total_cmp(&levels[b]));
        let mut out = vec![Value::Null; levels.len()];
        if rows >= 65_536 {
            let mut slices: Vec<&mut [f64]> = chunks
                .iter_mut()
                .filter(|c| !c.is_empty())
                .map(Vec::as_mut_slice)
                .collect();
            if select_float_buckets(&mut slices, rows, levels, &order, &mut out) {
                return out;
            }
            // Bucket selection returns false when all values are identical (hi == lo).
            let first = slices[0][0];
            if slices.iter().all(|s| s.iter().all(|&v| v == first)) {
                return vec![Value::Float64(first); levels.len()];
            }
        }
        if chunks.len() == 1 {
            let vals = &mut chunks[0];
            let mut start = 0;
            for &slot in &order {
                let index = ((levels[slot] * rows as f64) as usize).min(rows - 1);
                let relative = index - start;
                let (_, value, _) = vals[start..].select_nth_unstable_by(relative, f64::total_cmp);
                out[slot] = Value::Float64(*value);
                start = index;
            }
            return out;
        }
        let mut flat = Vec::with_capacity(rows);
        for chunk in chunks.iter() {
            flat.extend_from_slice(chunk);
        }
        let mut start = 0;
        for &slot in &order {
            let index = ((levels[slot] * rows as f64) as usize).min(rows - 1);
            let relative = index - start;
            let (_, value, _) = flat[start..].select_nth_unstable_by(relative, f64::total_cmp);
            out[slot] = Value::Float64(*value);
            start = index;
        }
        out
    }
}

impl GroupAggregate for ExactFloatGroups {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }

    fn groups(&self) -> usize {
        self.groups.len()
    }

    fn add_groups(&mut self, count: usize) {
        self.groups.resize_with(self.groups.len() + count, Vec::new);
    }

    fn step_groups_block(
        &mut self,
        ids: &[u32],
        args: &[Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let column = &args[0];
        if let Some((buffer, selection)) = column.buffer()
            && let view = buffer.view()
            && view.nulls.is_none()
            && let ColumnView::Float64(values) = view.values
            && let Some(values) = selection.contiguous(values)
        {
            for (&id, &value) in ids.iter().zip(values) {
                Self::push_value(&mut self.groups[id as usize], &mut self.capacity, value);
            }
        } else {
            for (row, &id) in ids.iter().enumerate() {
                if !column.is_null(row) {
                    Self::push_value(
                        &mut self.groups[id as usize],
                        &mut self.capacity,
                        column.as_f64(row).expect("Float64 quantile argument"),
                    );
                }
            }
        }
        Ok(())
    }

    fn step_runs(
        &mut self,
        ids: &[u32],
        bounds: &[u32],
        args: &[Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let column = &args[0];
        if let Some((buffer, selection)) = column.buffer()
            && let view = buffer.view()
            && view.nulls.is_none()
            && let ColumnView::Float64(values) = view.values
        {
            if let Some(slice) = selection.contiguous(values) {
                for (&id, range) in ids.iter().zip(bounds.windows(2)) {
                    let run = &slice[range[0] as usize..range[1] as usize];
                    Self::push_slice(&mut self.groups[id as usize], &mut self.capacity, run);
                }
                return Ok(());
            }
            if let RowSelection::Indices(indices) = selection {
                for (&id, range) in ids.iter().zip(bounds.windows(2)) {
                    let group = &mut self.groups[id as usize];
                    for &src in &indices[range[0] as usize..range[1] as usize] {
                        Self::push_value(group, &mut self.capacity, values[src as usize]);
                    }
                }
                return Ok(());
            }
        }
        for (&id, range) in ids.iter().zip(bounds.windows(2)) {
            let group = &mut self.groups[id as usize];
            for row in range[0] as usize..range[1] as usize {
                if !column.is_null(row) {
                    Self::push_value(
                        group,
                        &mut self.capacity,
                        column.as_f64(row).expect("Float64 quantile argument"),
                    );
                }
            }
        }
        Ok(())
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other.as_any().downcast_ref::<Self>().ok_or_else(|| {
            coordinator_types::Error::internal("exact quantile group state types differ")
        })?;
        for &(from, to) in pairs {
            let src = &other.groups[from as usize];
            if src.is_empty() {
                continue;
            }
            let dst = &mut self.groups[to as usize];
            for chunk in src {
                if chunk.len() == EXACT_FLOAT_CHUNK {
                    let cloned = chunk.clone();
                    self.capacity += cloned.capacity();
                    dst.push(cloned);
                } else {
                    for &v in chunk {
                        Self::push_value(dst, &mut self.capacity, v);
                    }
                }
            }
        }
        Ok(())
    }

    fn merge_from_mut(
        &mut self,
        other: &mut dyn GroupAggregate,
        pairs: &[(u32, u32)],
    ) -> Result<()> {
        let Some(other) = other.as_any_mut().and_then(|a| a.downcast_mut::<Self>()) else {
            return self.merge_from(other, pairs);
        };
        for &(from, to) in pairs {
            let src = std::mem::take(&mut other.groups[from as usize]);
            if src.is_empty() {
                continue;
            }
            let moved_cap: usize = src.iter().map(Vec::capacity).sum();
            other.capacity = other.capacity.saturating_sub(moved_cap);
            let dst = &mut self.groups[to as usize];
            if dst.is_empty() {
                *dst = src;
            } else {
                dst.extend(src);
            }
            self.capacity += moved_cap;
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        let values = Self::select_levels(&mut self.groups[group], &self.levels);
        if self.many {
            Ok(Value::Array(values.into()))
        } else {
            Ok(values
                .into_iter()
                .next()
                .unwrap_or(Value::Float64(f64::NAN)))
        }
    }

    fn finalize_exact_float_quantiles(
        &mut self,
        group: usize,
        levels: &[f64],
    ) -> Option<Vec<Value>> {
        Some(Self::select_levels(&mut self.groups[group], levels))
    }

    fn heap_bytes(&self) -> usize {
        self.groups.capacity() * size_of::<Vec<Vec<f64>>>()
            + self
                .groups
                .iter()
                .map(|g| g.capacity() * size_of::<Vec<f64>>())
                .sum::<usize>()
            + self.capacity * size_of::<f64>()
    }
}

struct QuantileAcc {
    kind: QuantileKind,
    ty: DataType,
    levels: Vec<f64>,
    many: bool,
    version: Option<u32>,
    exact: ExactSamples,
    /** Completed floating-point batches preceding the active exact samples. */
    float_parts: Vec<Vec<f64>>,
    float_bins: Option<Box<FloatBins>>,
    weighted_exact: HashMap<Value, u64>,
    weighted_order: Vec<Value>,
    reservoir: Reservoir,
    deterministic: Deterministic,
    digest: Digest,
    timing: Timing,
}

/** Local exact counts. A common power-of-two scale lets workers combine their
 * histograms; clipped outliers still belong to the first or last bin. */
struct FloatBins {
    scale: f64,
    counts: [usize; 256],
    tags: Vec<u8>,
}

impl FloatBins {
    fn new(values: &[f64]) -> Option<Box<Self>> {
        let magnitude = values
            .iter()
            .step_by(values.len().div_ceil(64).max(1))
            .map(|x| x.abs())
            .fold(0.0, f64::max);
        if !magnitude.is_finite() || magnitude == 0.0 {
            return None;
        }
        let scale = 2.0_f64.powi(7 - magnitude.log2().ceil() as i32);
        (scale.is_finite() && scale != 0.0).then(|| {
            Box::new(Self {
                scale,
                counts: [0; 256],
                tags: Vec::new(),
            })
        })
    }

    fn add(&mut self, values: &[f64]) {
        let scale = self.scale;
        let start = self.tags.len();
        self.tags
            .extend(values.iter().map(|&v| (v * scale + 128.0) as u8));
        count_bins(&self.tags[start..], |tag| tag, &mut self.counts);
    }
}

#[derive(Default)]
struct Reservoir {
    samples: Vec<Value>,
    total: u64,
    rng: Pcg32,
}

#[derive(Default)]
struct Digest {
    centroids: Vec<Centroid>,
    count: f64,
    unmerged: usize,
}

#[derive(Clone, Copy)]
struct Centroid {
    mean: f32,
    count: f32,
}

#[derive(Default)]
pub(crate) struct Pcg32 {
    pub(crate) state: u64,
    pub(crate) increment: u64,
}

impl Pcg32 {
    pub(crate) const MULTIPLIER: u64 = 6_364_136_223_846_793_005;

    fn next(&mut self) -> u32 {
        self.state = self
            .state
            .wrapping_mul(Self::MULTIPLIER)
            .wrapping_add(self.increment);
        let shifted = ((self.state >> 18) ^ self.state) >> 27;
        (shifted as u32).rotate_right((self.state >> 59) as u32)
    }

    pub(crate) fn random(&mut self, limit: u64) -> u64 {
        if limit <= u32::MAX as u64 {
            u64::from(self.next()) % limit
        } else {
            (u64::from(self.next()) * (u32::MAX as u64 + 1) + u64::from(self.next())) % limit
        }
    }

    /** The MCG XSH-RS generator used by the engine's `pcg32_fast`. */
    pub(crate) fn random_fast(&mut self, limit: u64) -> u64 {
        let mut next = || {
            let previous = self.state;
            self.state = self
                .state
                .wrapping_mul(Self::MULTIPLIER)
                .wrapping_add(self.increment);
            let shift = (previous >> 61) as u32;
            ((previous ^ (previous >> 22)) >> (22 + shift)) as u32
        };
        if limit <= u32::MAX as u64 {
            u64::from(next()) % limit
        } else {
            (u64::from(next()) * (u32::MAX as u64 + 1) + u64::from(next())) % limit
        }
    }
}

#[derive(Default)]
struct Deterministic {
    samples: Vec<(Value, u32)>,
    total: u64,
    skip_degree: u8,
}

impl Deterministic {
    fn good(&self, hash: u32) -> bool {
        if self.skip_degree == 31 {
            hash == 0
        } else {
            self.skip_degree < 31 && hash & ((1u32 << self.skip_degree) - 1) == 0
        }
    }

    fn insert(&mut self, value: &Value, determinator: u64) {
        if nan(value) {
            return;
        }
        self.total = self.total.wrapping_add(1);
        let hash = int_hash64(determinator) as u32;
        if !self.good(hash) {
            return;
        }
        while self.samples.len() >= 8192 && self.skip_degree < 31 {
            self.skip_degree += 1;
            let skip_degree = self.skip_degree;
            self.samples.retain(|(_, hash)| {
                if skip_degree == 31 {
                    *hash == 0
                } else {
                    *hash & ((1u32 << skip_degree) - 1) == 0
                }
            });
            if !self.good(hash) {
                return;
            }
        }
        if self.samples.len() < 8192 {
            self.samples.push((value.clone(), hash));
        }
    }

    fn merge(&mut self, other: &Self) {
        if self.skip_degree < other.skip_degree {
            self.skip_degree = other.skip_degree;
            let skip_degree = self.skip_degree;
            self.samples.retain(|(_, hash)| {
                if skip_degree == 31 {
                    *hash == 0
                } else {
                    *hash & ((1u32 << skip_degree) - 1) == 0
                }
            });
        }
        for (value, hash) in &other.samples {
            if !self.good(*hash) {
                continue;
            }
            while self.samples.len() >= 8192 && self.skip_degree < 31 {
                self.skip_degree += 1;
                let skip_degree = self.skip_degree;
                self.samples.retain(|(_, hash)| {
                    if skip_degree == 31 {
                        *hash == 0
                    } else {
                        *hash & ((1u32 << skip_degree) - 1) == 0
                    }
                });
                if !self.good(*hash) {
                    break;
                }
            }
            if self.samples.len() < 8192 && self.good(*hash) {
                self.samples.push((value.clone(), *hash));
            }
        }
        self.total = self.total.wrapping_add(other.total);
    }

    fn layout(ty: &DataType) -> (usize, usize) {
        let size = match ty {
            DataType::Bool | DataType::Int8 | DataType::UInt8 => 1,
            DataType::Int16
            | DataType::UInt16
            | DataType::Float16
            | DataType::BFloat16
            | DataType::Date => 2,
            DataType::Int32
            | DataType::UInt32
            | DataType::Float32
            | DataType::Date32
            | DataType::DateTime(_)
            | DataType::Decimal {
                precision: 0..=9, ..
            } => 4,
            DataType::Int128 | DataType::UInt128 => 16,
            DataType::Int256 | DataType::UInt256 => 32,
            DataType::Decimal { precision, .. } if *precision > 38 => 32,
            DataType::Decimal { precision, .. } if *precision > 18 => 16,
            _ => 8,
        };
        (size, size)
    }

    fn write(&self, ty: &DataType, version: Option<u32>, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(&(self.samples.len() as u64).to_le_bytes());
        out.extend_from_slice(&self.total.to_le_bytes());
        let (size, align) = Self::layout(ty);
        for (value, hash) in &self.samples {
            let start = out.len();
            coordinator_fileformat::value_codec::write_value(ty, value, out).map_err(in_state)?;
            out.extend_from_slice(&hash.to_le_bytes());
            out.resize(
                out.len() + (size + 4).next_multiple_of(align) - (out.len() - start),
                0,
            );
        }
        if version.unwrap_or(0) >= 1 {
            out.push(self.skip_degree);
        }
        Ok(())
    }

    fn read(&mut self, ty: &DataType, version: Option<u32>, input: &mut &[u8]) -> Result<()> {
        let size = u64::from_le_bytes(read_array(input)?);
        let total = u64::from_le_bytes(read_array(input)?);
        if size > 1_073_741_824 {
            return Err(super::state::corrupt(
                "too many deterministic quantile samples",
            ));
        }
        let count = size.min(total);
        let mut other = Deterministic {
            samples: Vec::with_capacity(count.min(input.len() as u64) as usize),
            total,
            skip_degree: 0,
        };
        let (size_of, align) = Self::layout(ty);
        for _ in 0..count {
            let value =
                coordinator_fileformat::value_codec::read_value(ty, input).map_err(in_state)?;
            let hash = u32::from_le_bytes(read_array(input)?);
            let padding = (size_of + 4).next_multiple_of(align) - size_of - 4;
            if input.len() < padding {
                return Err(super::state::corrupt(
                    "deterministic sample ends in padding",
                ));
            }
            *input = &input[padding..];
            other.samples.push((value, hash));
        }
        if version.unwrap_or(0) >= 1 {
            other.skip_degree = read_array::<1>(input)?[0];
        }
        if other.skip_degree > 31 {
            return Err(super::state::corrupt(
                "quantileDeterministic skip degree exceeds 31",
            ));
        }
        self.merge(&other);
        Ok(())
    }
}

const TIMING_TINY: usize = 31;
const TIMING_SMALL: usize = 1024;
const TIMING_BIG: usize = 30_000;
const TIMING_PRECISION: usize = 16;
const TIMING_BIG_SIZE: usize = (TIMING_BIG - TIMING_SMALL) / TIMING_PRECISION;

#[derive(Default)]
struct Timing {
    tiny: Vec<u16>,
    medium: Vec<u16>,
    large: Option<Box<TimingLarge>>,
}

struct TimingLarge {
    count: u64,
    small: Vec<u64>,
    big: Vec<u64>,
}

impl TimingLarge {
    fn new() -> Self {
        Self {
            count: 0,
            small: vec![0; TIMING_SMALL],
            big: vec![0; TIMING_BIG_SIZE],
        }
    }

    fn insert(&mut self, value: u64, weight: u64) {
        self.count = self.count.wrapping_add(weight);
        if value < TIMING_SMALL as u64 {
            self.small[value as usize] = self.small[value as usize].wrapping_add(weight);
        } else if value < TIMING_BIG as u64 {
            let at = (value as usize - TIMING_SMALL) / TIMING_PRECISION;
            self.big[at] = self.big[at].wrapping_add(weight);
        }
    }

    fn merge(&mut self, other: &Self) {
        self.count = self.count.wrapping_add(other.count);
        for (left, right) in self.small.iter_mut().zip(&other.small) {
            *left = left.wrapping_add(*right);
        }
        for (left, right) in self.big.iter_mut().zip(&other.big) {
            *left = left.wrapping_add(*right);
        }
    }

    fn hash32(mut key: u64) -> u32 {
        key = (!key).wrapping_add(key << 18);
        key ^= key.rotate_right(31);
        key = key.wrapping_mul(21);
        key ^= key.rotate_right(11);
        key = key.wrapping_add(key << 6);
        key ^= key.rotate_right(22);
        key as u32
    }

    fn get(&self, level: f64) -> u16 {
        let position = (self.count as f64 * level).ceil();
        let mut accumulated = 0.0;
        for (index, count) in self.small.iter().chain(&self.big).enumerate() {
            if *count == 0 {
                continue;
            }
            accumulated += *count as f64;
            if accumulated >= position {
                return if index < TIMING_SMALL {
                    index as u16
                } else {
                    let big = index - TIMING_SMALL;
                    ((big * TIMING_PRECISION + TIMING_SMALL) as i16
                        + (Self::hash32(big as u64) % 16) as i16
                        - 8) as u16
                };
            }
        }
        TIMING_BIG as u16
    }

    fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.count.to_le_bytes());
        if self.count.wrapping_mul(2) > (TIMING_SMALL + TIMING_BIG_SIZE) as u64 {
            for count in self.small.iter().chain(&self.big) {
                out.extend_from_slice(&count.to_le_bytes());
            }
        } else {
            for (index, count) in self.small.iter().chain(&self.big).enumerate() {
                if *count != 0 {
                    out.extend_from_slice(&(index as u16).to_le_bytes());
                    out.extend_from_slice(&count.to_le_bytes());
                }
            }
            out.extend_from_slice(&(TIMING_BIG as u16).to_le_bytes());
        }
    }

    fn read(input: &mut &[u8]) -> Result<Self> {
        let mut result = Self::new();
        result.count = u64::from_le_bytes(read_array(input)?);
        if result.count.wrapping_mul(2) > (TIMING_SMALL + TIMING_BIG_SIZE) as u64 {
            for count in result.small.iter_mut().chain(&mut result.big) {
                *count = u64::from_le_bytes(read_array(input)?);
            }
        } else {
            loop {
                let index = u16::from_le_bytes(read_array(input)?) as usize;
                if index == TIMING_BIG {
                    break;
                }
                let count = u64::from_le_bytes(read_array(input)?);
                if index < TIMING_SMALL {
                    result.small[index] = count;
                } else if index - TIMING_SMALL < TIMING_BIG_SIZE {
                    result.big[index - TIMING_SMALL] = count;
                } else {
                    return Err(super::state::corrupt("invalid timing histogram index"));
                }
            }
        }
        Ok(result)
    }
}

impl Timing {
    fn large(&mut self) -> &mut TimingLarge {
        let tiny = &mut self.tiny;
        let medium = &mut self.medium;
        self.large.get_or_insert_with(|| {
            let mut large = TimingLarge::new();
            for value in tiny.drain(..).chain(medium.drain(..)) {
                large.insert(u64::from(value), 1);
            }
            Box::new(large)
        })
    }

    fn add(&mut self, value: u64, weight: u64, weighted: bool) {
        if weighted {
            let count = self.tiny.len() as u64;
            if self.large.is_none()
                && self.medium.is_empty()
                && weight < TIMING_TINY as u64
                && count + weight <= TIMING_TINY as u64
            {
                for _ in 0..weight {
                    self.tiny.push(value.min(TIMING_BIG as u64) as u16);
                }
            } else {
                self.large().insert(value, weight);
            }
            return;
        }
        if self.large.is_some() {
            self.large().insert(value, 1);
        } else if !self.medium.is_empty() {
            self.medium.push(value.min(TIMING_BIG as u64) as u16);
            if self.medium.len() >= 5670 {
                self.large().insert(value, 0);
            }
        } else if self.tiny.len() < TIMING_TINY {
            self.tiny.push(value.min(TIMING_BIG as u64) as u16);
        } else {
            self.medium.append(&mut self.tiny);
            self.medium.push(value.min(TIMING_BIG as u64) as u16);
        }
    }

    fn merge(&mut self, other: &Self) {
        if let Some(other) = &other.large {
            self.large().merge(other);
        } else {
            for value in other.tiny.iter().chain(&other.medium) {
                self.add(u64::from(*value), 1, false);
            }
        }
    }

    fn get(&mut self, level: f64) -> f32 {
        if let Some(large) = &self.large {
            return large.get(level) as f32;
        }
        let values = if self.medium.is_empty() {
            &mut self.tiny
        } else {
            &mut self.medium
        };
        if values.is_empty() {
            return f32::NAN;
        }
        values.sort_unstable();
        let index = if level < 1.0 {
            (values.len() as f64 * level) as usize
        } else {
            values.len() - 1
        };
        values[index] as f32
    }

    fn write(&self, out: &mut Vec<u8>) {
        if let Some(large) = &self.large {
            out.push(3);
            large.write(out);
        } else if !self.medium.is_empty() {
            out.push(2);
            out.extend_from_slice(&(self.medium.len() as u64).to_le_bytes());
            for value in &self.medium {
                out.extend_from_slice(&value.to_le_bytes());
            }
        } else {
            out.push(1);
            out.extend_from_slice(&(self.tiny.len() as u16).to_le_bytes());
            for value in &self.tiny {
                out.extend_from_slice(&value.to_le_bytes());
            }
        }
    }

    fn read(input: &mut &[u8]) -> Result<Self> {
        let mut result = Timing::default();
        match read_array::<1>(input)?[0] {
            1 => {
                let count = u16::from_le_bytes(read_array(input)?) as usize;
                if count > TIMING_TINY {
                    return Err(super::state::corrupt("too many tiny timing values"));
                }
                for _ in 0..count {
                    result.tiny.push(u16::from_le_bytes(read_array(input)?));
                }
            }
            2 => {
                let count = u64::from_le_bytes(read_array(input)?) as usize;
                if count > 10_000 {
                    return Err(super::state::corrupt("too many medium timing values"));
                }
                for _ in 0..count {
                    result.medium.push(u16::from_le_bytes(read_array(input)?));
                }
            }
            3 => result.large = Some(Box::new(TimingLarge::read(input)?)),
            _ => return Err(super::state::corrupt("unknown timing state kind")),
        }
        Ok(result)
    }
}

fn nan(value: &Value) -> bool {
    matches!(value, Value::Float64(x) if x.is_nan())
}

fn number(value: &Value) -> f64 {
    match value {
        Value::Float64(x) => *x,
        Value::Int64(n) => *n as f64,
        Value::UInt64(n) => *n as f64,
        Value::Int128(limbs) => coordinator_types::u128_from_limbs(*limbs) as i128 as f64,
        Value::UInt128(limbs) => coordinator_types::u128_from_limbs(*limbs) as f64,
        Value::Int256(n) => n.to_f64(),
        Value::UInt256(n) => n.to_f64(),
        _ => 0.0,
    }
}

fn decimal_interpolated(ty: &DataType, left: &Value, right: &Value, fraction: f64) -> Value {
    if fraction == 0.0 {
        return left.clone();
    }
    let (Some(left_i256), Some(right_i256), Some(width)) =
        (left.as_i256(), right.as_i256(), ty.decimal_width())
    else {
        return left.clone();
    };
    let left = left_i256;
    let right = right_i256;
    let difference = right.wrapping_sub(left);
    let magnitude = difference.unsigned_abs().0;
    let bits = fraction.to_bits();
    let exponent = (bits >> 52) & 0x7ff;
    let mantissa = bits & ((1u64 << 52) - 1);
    let (numerator, shift) = if exponent == 0 {
        (mantissa, 1074)
    } else {
        ((1u64 << 52) | mantissa, 1075 - exponent as usize)
    };
    let mut product = [0u64; 5];
    let mut carry = 0u128;
    for (at, limb) in product.iter_mut().enumerate().take(4) {
        let value = u128::from(magnitude[at]) * u128::from(numerator) + carry;
        *limb = value as u64;
        carry = value >> 64;
    }
    product[4] = carry as u64;
    let mut ratio = coordinator_types::U256::ZERO;
    if shift < 320 {
        for at in 0..4 {
            let source = shift / 64 + at;
            if source >= 5 {
                break;
            }
            ratio.0[at] = if shift % 64 == 0 {
                product[source]
            } else {
                (product[source] >> (shift % 64))
                    | if source + 1 < 5 {
                        product[source + 1] << (64 - shift % 64)
                    } else {
                        0
                    }
            };
        }
    }
    let result = if difference.is_negative() {
        coordinator_types::U256(left.0).wrapping_sub(ratio)
    } else {
        coordinator_types::U256(left.0).wrapping_add(ratio)
    };
    Value::from_decimal(coordinator_types::I256(result.0), width)
}

impl QuantileAcc {
    fn step_exact(&mut self, value: &Value) {
        if !nan(value) {
            self.exact.push(value);
        }
    }

    fn step_exact_column(
        &mut self,
        column: &coordinator_columns::Column,
        row: usize,
    ) -> Result<()> {
        let pushed = match &mut self.exact {
            ExactSamples::UInt64(values) => {
                column.as_u64(row).map(|value| values.push(value)).is_some()
            }
            ExactSamples::Int64(values) => {
                column.as_i64(row).map(|value| values.push(value)).is_some()
            }
            ExactSamples::Float64(values) => column
                .as_f64(row)
                .filter(|value| !value.is_nan())
                .map(|value| values.push(value))
                .is_some(),
            _ => false,
        };
        if !pushed {
            self.step_exact(&column.value(row)?);
        }
        Ok(())
    }

    /** Append the selected native samples in order, with the same NaN and NULL policy as step. */
    fn step_exact_block(&mut self, column: &Column) -> bool {
        let Some((buffer, selection)) = column.buffer() else {
            return false;
        };
        let view = buffer.view();
        match (
            &mut self.exact,
            &view.values,
            buffer.data_type().remove_nullable(),
        ) {
            (ExactSamples::UInt64(out), ColumnView::UInt64(values), DataType::UInt64) => {
                extend_exact(out, values, selection, view.nulls, None);
            }
            (ExactSamples::Int64(out), ColumnView::Int64(values), DataType::Int64) => {
                extend_exact(out, values, selection, view.nulls, None);
            }
            (ExactSamples::Float64(out), ColumnView::Float64(values), DataType::Float64) => {
                if view.nulls.is_none()
                    && let Some(dense) = selection.contiguous(values)
                {
                    let start = out.len();
                    if dense.iter().all(|v| !v.is_nan()) {
                        out.extend_from_slice(dense);
                    } else {
                        out.extend(dense.iter().copied().filter(|v| !v.is_nan()));
                    }
                    let appended = &out[start..];
                    if start == 0
                        && self.float_parts.is_empty()
                        && appended.len() >= 8192
                        && self.float_bins.is_none()
                        && self.levels.len() <= 32
                    {
                        self.float_bins = FloatBins::new(appended);
                    }
                    if let Some(histogram) = &mut self.float_bins {
                        histogram.add(appended);
                    }
                    return true;
                }
                extend_exact(
                    out,
                    values,
                    selection,
                    view.nulls,
                    Some(|value| !value.is_nan()),
                );
            }
            _ => return false,
        }
        true
    }

    fn step_reservoir(&mut self, value: &Value) {
        if nan(value) {
            return;
        }
        self.reservoir.total = self.reservoir.total.saturating_add(1);
        if self.reservoir.samples.len() < 8192 {
            self.reservoir.samples.push(value.clone());
        } else {
            let at = self.reservoir.rng.random(self.reservoir.total);
            if at < 8192 {
                self.reservoir.samples[at as usize] = value.clone();
            }
        }
    }

    fn step_digest(&mut self, value: &Value) {
        let value = number(value) as f32;
        if value.is_nan() {
            return;
        }
        self.digest.add_centroid(Centroid {
            mean: value,
            count: 1.0,
        });
    }

    fn exact_empty(&self) -> Value {
        if matches!(
            self.ty,
            DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64
        ) {
            Value::Float64(f64::NAN)
        } else {
            self.ty.default_value()
        }
    }

    fn exact_one(&mut self, level: f64) -> Value {
        self.exact_many(std::slice::from_ref(&level)).remove(0)
    }

    fn exact_many(&mut self, levels: &[f64]) -> Vec<Value> {
        let rows = self.exact.len() + self.float_parts.iter().map(Vec::len).sum::<usize>();
        if rows == 0 {
            return levels.iter().map(|_| self.exact_empty()).collect();
        }
        let mut order: Vec<usize> = (0..levels.len()).collect();
        order.sort_by(|left, right| levels[*left].total_cmp(&levels[*right]));
        let mut results: Vec<Value> = levels.iter().map(|_| self.exact_empty()).collect();
        if let ExactSamples::Float64(values) = &mut self.exact {
            // Any exact selection can permute the samples, including the small-input path.
            let histogram = self.float_bins.take();
            if rows >= 65536 && levels.len() <= 32 {
                let mut parts: Vec<_> = self
                    .float_parts
                    .iter_mut()
                    .map(Vec::as_mut_slice)
                    .chain(std::iter::once(values.as_mut_slice()))
                    .collect();
                if let Some(histogram) = histogram
                    && histogram.tags.len() == rows
                    && select_counted_bins(
                        &mut parts,
                        rows,
                        levels,
                        &order,
                        &mut results,
                        &histogram.counts,
                        Some(&histogram.tags),
                        |v| (v * histogram.scale + 128.0) as u8,
                    )
                {
                    return results;
                }
                if select_float_buckets(&mut parts, rows, levels, &order, &mut results) {
                    return results;
                }
            }
            if !self.float_parts.is_empty() {
                values.reserve(rows - values.len());
                for mut part in self.float_parts.drain(..) {
                    values.append(&mut part);
                }
            }
        }
        let mut previous = 0;
        for result in order {
            let level = levels[result];
            let index = if level < 1.0 {
                (level * self.exact.len() as f64) as usize
            } else {
                self.exact.len() - 1
            };
            results[result] = self.exact.select(previous, index, &self.ty);
            previous = index;
        }
        results
    }

    fn reservoir_one(&mut self, level: f64) -> Value {
        if self.reservoir.samples.is_empty() {
            return if temporal(&self.ty) || self.ty.is_decimal() {
                self.ty.default_value()
            } else {
                Value::Float64(f64::NAN)
            };
        }
        self.reservoir.samples.sort_unstable_by(|a, b| {
            compare_values(&self.ty, a, b, NullOrder::Greatest, Collation::Binary)
        });
        let samples = &self.reservoir.samples;
        let index = (level * (samples.len() - 1) as f64).clamp(0.0, (samples.len() - 1) as f64);
        let left = index as usize;
        let right = left + 1;
        if self.ty.is_decimal() {
            return decimal_interpolated(
                &self.ty,
                &samples[left],
                &samples[right.min(samples.len() - 1)],
                index - left as f64,
            );
        }
        let mean = if right == samples.len() {
            number(&samples[left])
        } else {
            let left_weight = right as f64 - index;
            let right_weight = index - left as f64;
            number(&samples[left]) * left_weight + number(&samples[right]) * right_weight
        };
        match self.ty {
            DataType::Date | DataType::DateTime(_) => Value::UInt64(mean as u64),
            DataType::Date32 | DataType::DateTime64(..) => Value::Int64(mean as i64),
            _ => Value::Float64(mean),
        }
    }

    fn digest_one(&mut self, level: f64) -> Value {
        if self.digest.centroids.is_empty() {
            return if temporal(&self.ty) {
                self.ty.default_value()
            } else {
                Value::Float64(f64::NAN)
            };
        }
        self.digest.compress();
        let mean = self.digest.quantile(level);
        if temporal(&self.ty) {
            match self.ty {
                DataType::Date | DataType::DateTime(_) => Value::UInt64(mean as u64),
                _ => Value::Int64(mean as i64),
            }
        } else {
            Value::Float64(mean as f64)
        }
    }

    fn add_weighted(&mut self, value: Value, weight: u64) {
        match self.weighted_exact.entry(value) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                self.weighted_order.push(entry.key().clone());
                entry.insert(weight);
            }
            std::collections::hash_map::Entry::Occupied(entry) => {
                let current = entry.into_mut();
                *current = current.wrapping_add(weight);
            }
        }
    }

    fn weighted_exact_one(&mut self, level: f64) -> Value {
        if self.weighted_exact.is_empty() {
            return if matches!(
                self.ty,
                DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64
            ) {
                Value::Float64(f64::NAN)
            } else {
                self.ty.default_value()
            };
        }
        let mut values: Vec<(Value, u64)> = self
            .weighted_exact
            .iter()
            .map(|(value, weight)| (value.clone(), *weight))
            .collect();
        values.sort_unstable_by(|(left, _), (right, _)| {
            compare_values(
                &self.ty,
                left,
                right,
                NullOrder::Greatest,
                Collation::Binary,
            )
        });
        let total: f64 = values.iter().map(|(_, weight)| *weight as f64).sum();
        let threshold = (total * level).ceil();
        let mut accumulated = 0.0;
        for (value, weight) in &values {
            accumulated += *weight as f64;
            if accumulated >= threshold {
                return value.clone();
            }
        }
        values
            .pop()
            .map(|(value, _)| value)
            .unwrap_or_else(|| self.ty.default_value())
    }

    fn deterministic_one(&mut self, level: f64) -> Value {
        if self.deterministic.samples.is_empty() {
            return if temporal(&self.ty) {
                self.ty.default_value()
            } else {
                Value::Float64(f64::NAN)
            };
        }
        let ty = self.ty.clone();
        self.deterministic
            .samples
            .sort_unstable_by(|(left, left_hash), (right, right_hash)| {
                compare_values(&ty, left, right, NullOrder::Greatest, Collation::Binary)
                    .then_with(|| left_hash.cmp(right_hash))
            });
        let samples = &self.deterministic.samples;
        let index = (level * (samples.len() - 1) as f64).clamp(0.0, (samples.len() - 1) as f64);
        let left = index as usize;
        let right = left + 1;
        let mean = if right == samples.len() {
            number(&samples[left].0)
        } else {
            let left_weight = right as f64 - index;
            let right_weight = index - left as f64;
            number(&samples[left].0) * left_weight + number(&samples[right].0) * right_weight
        };
        match self.ty {
            DataType::Date | DataType::DateTime(_) => Value::UInt64(mean as u64),
            DataType::Date32 | DataType::DateTime64(..) => Value::Int64(mean as i64),
            _ => Value::Float64(mean),
        }
    }

    fn merge_reservoir(&mut self, other: &Reservoir) {
        if other.total <= 8192 {
            for value in &other.samples {
                self.step_reservoir(value);
            }
        } else if self.reservoir.total <= 8192 {
            let from = std::mem::take(&mut self.reservoir.samples);
            self.reservoir.samples = other.samples.clone();
            self.reservoir.total = other.total;
            for value in from {
                self.step_reservoir(&value);
            }
        } else {
            self.reservoir.total = self.reservoir.total.saturating_add(other.total);
            let frequency = self.reservoir.total as f64 / other.total as f64;
            if frequency * 2.0 >= 8192.0 {
                let at = self.reservoir.rng.random(frequency as u64);
                if at < 8192 {
                    self.reservoir.samples[at as usize] = other.samples[at as usize].clone();
                }
            } else {
                let mut index = 0.0;
                while index < 8192.0 {
                    self.reservoir.samples[index as usize] = other.samples[index as usize].clone();
                    index += frequency;
                }
            }
        }
    }

    fn write(&self, out: &mut Vec<u8>) -> Result<()> {
        match self.kind {
            QuantileKind::Exact => {
                let rows = self.exact.len() + self.float_parts.iter().map(Vec::len).sum::<usize>();
                write_var_uint(rows as u64, out);
                for value in self.float_parts.iter().flatten() {
                    coordinator_fileformat::value_codec::write_value(
                        &self.ty,
                        &Value::Float64(*value),
                        out,
                    )
                    .map_err(in_state)?;
                }
                for index in 0..self.exact.len() {
                    coordinator_fileformat::value_codec::write_value(
                        &self.ty,
                        &self.exact.value(index),
                        out,
                    )
                    .map_err(in_state)?;
                }
            }
            QuantileKind::Reservoir => {
                out.extend_from_slice(&8192u64.to_le_bytes());
                out.extend_from_slice(&self.reservoir.total.to_le_bytes());
                write_string(
                    format!(
                        "{} {} {}",
                        Pcg32::MULTIPLIER,
                        self.reservoir.rng.increment,
                        self.reservoir.rng.state
                    )
                    .as_bytes(),
                    out,
                );
                for value in &self.reservoir.samples {
                    coordinator_fileformat::value_codec::write_value(&self.ty, value, out)
                        .map_err(in_state)?;
                }
            }
            QuantileKind::Deterministic => self.deterministic.write(&self.ty, self.version, out)?,
            QuantileKind::ExactWeighted => {
                write_var_uint(self.weighted_exact.len() as u64, out);
                for value in &self.weighted_order {
                    coordinator_fileformat::value_codec::write_value(&self.ty, value, out)
                        .map_err(in_state)?;
                    out.extend_from_slice(&self.weighted_exact[value].to_le_bytes());
                }
            }
            QuantileKind::Timing | QuantileKind::TimingWeighted => self.timing.write(out),
            QuantileKind::Digest | QuantileKind::DigestWeighted => {
                let mut digest = Digest {
                    centroids: self.digest.centroids.clone(),
                    count: self.digest.count,
                    unmerged: self.digest.unmerged,
                };
                digest.compress();
                write_var_uint(digest.centroids.len() as u64, out);
                for centroid in &digest.centroids {
                    out.extend_from_slice(&centroid.mean.to_le_bytes());
                    out.extend_from_slice(&centroid.count.to_le_bytes());
                }
            }
        }
        Ok(())
    }

    fn merge(&mut self, input: &mut &[u8]) -> Result<()> {
        match self.kind {
            QuantileKind::Exact => {
                let count = read_var_uint(input)?;
                if count > 1_000_000_000 {
                    return Err(super::state::corrupt("too many exact quantile values"));
                }
                for _ in 0..count {
                    let value = coordinator_fileformat::value_codec::read_value(&self.ty, input)
                        .map_err(in_state)?;
                    self.step_exact(&value);
                }
            }
            QuantileKind::Reservoir => {
                let sample_count = u64::from_le_bytes(read_array(input)?);
                let total = u64::from_le_bytes(read_array(input)?);
                if sample_count != 8192 {
                    return Err(super::state::corrupt("unsupported reservoir sample count"));
                }
                let rng = std::str::from_utf8(read_string(input)?)
                    .map_err(|_| super::state::corrupt("non-text reservoir random state"))?;
                let mut words = rng.split(' ');
                let multiplier = words.next().and_then(|word| word.parse::<u64>().ok());
                let increment = words.next().and_then(|word| word.parse::<u64>().ok());
                let state = words.next().and_then(|word| word.parse::<u64>().ok());
                if multiplier != Some(Pcg32::MULTIPLIER) {
                    return Err(super::state::corrupt(
                        "incorrect reservoir random multiplier",
                    ));
                }
                let Some(increment @ (0 | 123_459)) = increment else {
                    return Err(super::state::corrupt(
                        "incorrect reservoir random increment",
                    ));
                };
                let (Some(rng), None) = (state, words.next()) else {
                    return Err(super::state::corrupt("malformed reservoir random state"));
                };
                let count = total.min(sample_count) as usize;
                let mut samples = Vec::with_capacity(count);
                for _ in 0..count {
                    samples.push(
                        coordinator_fileformat::value_codec::read_value(&self.ty, input)
                            .map_err(in_state)?,
                    );
                }
                let other = Reservoir {
                    samples,
                    total,
                    rng: Pcg32 {
                        state: rng,
                        increment,
                    },
                };
                self.merge_reservoir(&other);
            }
            QuantileKind::Deterministic => {
                self.deterministic.read(&self.ty, self.version, input)?
            }
            QuantileKind::ExactWeighted => {
                let count = read_var_uint(input)?;
                if count > 1_000_000_000 {
                    return Err(super::state::corrupt("too many exact weighted values"));
                }
                for _ in 0..count {
                    let value = coordinator_fileformat::value_codec::read_value(&self.ty, input)
                        .map_err(in_state)?;
                    let weight = u64::from_le_bytes(read_array(input)?);
                    self.add_weighted(value, weight);
                }
            }
            QuantileKind::Timing | QuantileKind::TimingWeighted => {
                let other = Timing::read(input)?;
                self.timing.merge(&other);
            }
            QuantileKind::Digest | QuantileKind::DigestWeighted => {
                let count = read_var_uint(input)?;
                if count > 65_536 {
                    return Err(super::state::corrupt("too many t-digest centroids"));
                }
                for _ in 0..count {
                    let mean = f32::from_le_bytes(read_array(input)?);
                    let count = f32::from_le_bytes(read_array(input)?);
                    if !mean.is_finite() || count <= 0.0 || !count.is_finite() {
                        return Err(super::state::corrupt("invalid t-digest centroid"));
                    }
                    self.digest.add_centroid(Centroid { mean, count });
                }
            }
        }
        Ok(())
    }
}

/** Restrict exact selections to the bins containing the requested ranks. Sampled
 * bounds only choose bin widths. The histogram counts every value, including
 * outliers in the two edge bins. Swapping retains all samples for future reads. */
fn select_float_buckets(
    parts: &mut [&mut [f64]],
    rows: usize,
    levels: &[f64],
    order: &[usize],
    out: &mut [Value],
) -> bool {
    const BINS: usize = 256;
    let (lo, hi) = parts
        .iter()
        .flat_map(|part| part.iter().step_by(rows.div_ceil(128)))
        .fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), &v| {
            (lo.min(v), hi.max(v))
        });
    let scale = BINS as f64 / (hi - lo);
    if !scale.is_finite() || scale <= 0.0 {
        return false;
    }
    // A saturating byte conversion includes both outlying tails in the edge bins.
    let bin = |v: f64| ((v - lo) * scale) as u8;
    let mut counts = [0usize; BINS];
    for part in parts.iter() {
        count_bins(part, bin, &mut counts);
    }
    select_counted_bins(parts, rows, levels, order, out, &counts, None, bin)
}

fn count_bins<T: Copy>(values: &[T], bin: impl Fn(T) -> u8 + Copy, totals: &mut [usize; 256]) {
    let mut lanes = [[0usize; 256]; 4];
    let (chunks, tail) = values.as_chunks::<4>();
    for chunk in chunks {
        for (counts, slot) in lanes.iter_mut().zip(chunk.map(bin)) {
            counts[usize::from(slot)] += 1;
        }
    }
    for &v in tail {
        lanes[0][usize::from(bin(v))] += 1;
    }
    for lane in lanes {
        for (total, count) in totals.iter_mut().zip(lane) {
            *total += count;
        }
    }
}

/** Visit exact matches eight tags at a time. The high bit of each byte is set
 * precisely on equality, including for adjacent byte values around a match. */
fn visit_tags(tags: &[u8], bins: &[u8], wanted: &[bool; 256], mut visit: impl FnMut(usize)) {
    fn matches(word: u64, repeated: u64) -> u64 {
        const LOW: u64 = 0x7f7f_7f7f_7f7f_7f7f;
        let different = word ^ repeated;
        !(((different & LOW) + LOW) | different | LOW)
    }
    fn scan<const N: usize>(tags: &[u8], bins: [u8; N], visit: &mut impl FnMut(usize)) {
        let repeated = bins.map(|b| u64::from_ne_bytes([b; 8]));
        let (words, tail) = tags.as_chunks::<8>();
        for (i, &bytes) in words.iter().enumerate() {
            let word = u64::from_le_bytes(bytes);
            let mut hits = repeated.iter().fold(0, |hits, &b| hits | matches(word, b));
            while hits != 0 {
                visit(i * 8 + hits.trailing_zeros() as usize / 8);
                hits &= hits - 1;
            }
        }
        for (i, tag) in tail.iter().enumerate() {
            if bins.contains(tag) {
                visit(words.len() * 8 + i);
            }
        }
    }
    match bins {
        [a] => scan(tags, [*a], &mut visit),
        [a, b] => scan(tags, [*a, *b], &mut visit),
        [a, b, c] => scan(tags, [*a, *b, *c], &mut visit),
        _ => {
            for (i, &tag) in tags.iter().enumerate() {
                if wanted[tag as usize] {
                    visit(i);
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn select_counted_bins(
    parts: &mut [&mut [f64]],
    rows: usize,
    levels: &[f64],
    order: &[usize],
    out: &mut [Value],
    counts: &[usize; 256],
    tags: Option<&[u8]>,
    bin: impl Fn(f64) -> u8,
) -> bool {
    let mut wanted = [false; 256];
    let mut positions = Vec::with_capacity(order.len());
    let (mut index, mut preceding, mut included) = (0, 0, 0);
    for &result in order {
        let rank = ((levels[result] * rows as f64) as usize).min(rows - 1);
        while preceding + counts[index] <= rank {
            if wanted[index] {
                included += counts[index];
            }
            preceding += counts[index];
            index += 1;
        }
        wanted[index] = true;
        positions.push(included + (rank - preceding));
    }
    let size = included + counts[index];
    let Some((largest, _)) = parts.iter().enumerate().max_by_key(|(_, part)| part.len()) else {
        return false;
    };
    if size > rows / 4 || size > parts[largest].len() {
        return false;
    }
    // Only the bins containing requested ranks move into one worker's existing buffer.
    let mut chunks = tags.map(|mut tags| {
        let mut chunks = Vec::with_capacity(parts.len());
        for part in parts.iter() {
            let (chunk, rest) = tags.split_at(part.len());
            chunks.push(chunk);
            tags = rest;
        }
        chunks.swap(0, largest);
        chunks.into_iter()
    });
    parts.swap(0, largest);
    let Some((values, rest)) = parts.split_first_mut() else {
        return false;
    };
    let mut kept = 0;
    if let Some(chunks) = &mut chunks {
        let bins: Vec<u8> = (0..=u8::MAX).filter(|&tag| wanted[tag as usize]).collect();
        if let Some(first_tags) = chunks.next() {
            visit_tags(first_tags, &bins, &wanted, |i| {
                values.swap(kept, i);
                kept += 1;
            });
        }
        for (part, tags) in rest.iter_mut().zip(chunks) {
            visit_tags(tags, &bins, &wanted, |i| {
                std::mem::swap(&mut values[kept], &mut part[i]);
                kept += 1;
            });
        }
    } else {
        for i in 0..values.len() {
            if wanted[usize::from(bin(values[i]))] {
                values.swap(kept, i);
                kept += 1;
            }
        }
        for part in rest {
            for value in part.iter_mut() {
                if wanted[usize::from(bin(*value))] {
                    std::mem::swap(&mut values[kept], value);
                    kept += 1;
                }
            }
        }
    }
    let mut start = 0;
    for (&target, rank) in order.iter().zip(positions) {
        let (_, v, _) = values[start..kept].select_nth_unstable_by(rank - start, |a, b| {
            a.partial_cmp(b).unwrap_or(Ordering::Equal)
        });
        out[target] = Value::Float64(*v);
        start = rank;
    }
    true
}

impl AggregateAccumulator for QuantileAcc {
    /** Local partials already contain typed samples in the state format's insertion order. */
    fn merge_local(&mut self, other: &mut dyn AggregateAccumulator) -> bool {
        let Some(other) = (other as &mut dyn std::any::Any).downcast_mut::<Self>() else {
            return false;
        };
        if self.kind != QuantileKind::Exact || other.kind != self.kind || self.ty != other.ty {
            return false;
        }
        if self.exact.len() == 0 && self.float_parts.is_empty() {
            std::mem::swap(&mut self.exact, &mut other.exact);
            std::mem::swap(&mut self.float_parts, &mut other.float_parts);
            std::mem::swap(&mut self.float_bins, &mut other.float_bins);
            return true;
        }
        match (&mut self.exact, &mut other.exact) {
            (ExactSamples::UInt64(a), ExactSamples::UInt64(b)) => a.append(b),
            (ExactSamples::Int64(a), ExactSamples::Int64(b)) => a.append(b),
            (ExactSamples::Float64(a), ExactSamples::Float64(b)) => {
                if let (Some(to), Some(mut from)) = (&mut self.float_bins, other.float_bins.take())
                    && to.scale == from.scale
                {
                    for (dst, src) in to.counts.iter_mut().zip(from.counts) {
                        *dst += src;
                    }
                    to.tags.append(&mut from.tags);
                }
                if b.len() >= 8192 || !other.float_parts.is_empty() {
                    if !a.is_empty() {
                        self.float_parts.push(std::mem::take(a));
                    }
                    self.float_parts.append(&mut other.float_parts);
                    std::mem::swap(a, b);
                } else {
                    a.append(b);
                }
            }
            (ExactSamples::UInt128(a), ExactSamples::UInt128(b)) => a.append(b),
            (ExactSamples::Int128(a), ExactSamples::Int128(b)) => a.append(b),
            (ExactSamples::UInt256(a), ExactSamples::UInt256(b)) => a.append(b),
            (ExactSamples::Int256(a), ExactSamples::Int256(b)) => a.append(b),
            (ExactSamples::Generic(a), ExactSamples::Generic(b)) => a.append(b),
            _ => return false,
        }
        true
    }

    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if args.iter().any(Value::is_null) {
            return Ok(());
        }
        match self.kind {
            QuantileKind::Exact => self.step_exact(&args[0]),
            QuantileKind::Reservoir => self.step_reservoir(&args[0]),
            QuantileKind::Digest => self.step_digest(&args[0]),
            QuantileKind::Deterministic => self
                .deterministic
                .insert(&args[0], args[1].as_u64().unwrap_or_default()),
            QuantileKind::ExactWeighted => {
                if !nan(&args[0]) {
                    self.add_weighted(args[0].clone(), args[1].as_u64().unwrap_or_default());
                }
            }
            QuantileKind::DigestWeighted => {
                let value = number(&args[0]) as f32;
                let weight = args[1].as_u64().unwrap_or_default();
                if !value.is_nan() && weight != 0 {
                    self.digest.add_centroid(Centroid {
                        mean: value,
                        count: weight as f32,
                    });
                }
            }
            QuantileKind::Timing | QuantileKind::TimingWeighted => {
                let value = number(&args[0]);
                if value.is_nan() || value < 0.0 || value > i64::MAX as f64 {
                    return Ok(());
                }
                self.timing.add(
                    value as u64,
                    args.get(1).and_then(Value::as_u64).unwrap_or(1),
                    self.kind == QuantileKind::TimingWeighted,
                );
            }
        }
        Ok(())
    }

    fn step_block(
        &mut self,
        args: &[coordinator_columns::Column],
        ctx: &mut dyn FnContext,
    ) -> Result<()> {
        let rows = args.first().map_or(0, coordinator_columns::Column::len);
        if self.kind == QuantileKind::Exact {
            if args
                .first()
                .is_some_and(|column| self.step_exact_block(column))
            {
                return Ok(());
            }
            for row in 0..rows {
                if !args[0].is_null(row) {
                    self.step_exact_column(&args[0], row)?;
                }
            }
            return Ok(());
        }
        let mut values = vec![Value::Null; args.len()];
        for row in 0..rows {
            for (value, column) in values.iter_mut().zip(args) {
                *value = column.value(row)?;
            }
            self.step(&values, ctx)?;
        }
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        let many = self.many;
        let kind = self.kind;
        let levels = self.levels.clone();
        let mut one = |level| match kind {
            QuantileKind::Exact => self.exact_one(level),
            QuantileKind::Reservoir => self.reservoir_one(level),
            QuantileKind::Digest | QuantileKind::DigestWeighted => self.digest_one(level),
            QuantileKind::Deterministic => self.deterministic_one(level),
            QuantileKind::ExactWeighted => self.weighted_exact_one(level),
            QuantileKind::Timing | QuantileKind::TimingWeighted => {
                Value::Float64(self.timing.get(level) as f64)
            }
        };
        if !many {
            return Ok(one(levels[0]));
        }
        if kind == QuantileKind::Exact {
            return Ok(Value::Array(self.exact_many(&levels).into()));
        }
        let values: Vec<Value> = levels.into_iter().map(&mut one).collect();
        Ok(Value::Array(values.into()))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        self.write(out)
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        self.merge(input)
    }

    fn heap_bytes(&self) -> usize {
        self.exact.heap_bytes()
            + self
                .float_bins
                .as_ref()
                .map_or(0, |bins| size_of::<FloatBins>() + bins.tags.capacity())
            + self.float_parts.capacity() * size_of::<Vec<f64>>()
            + self
                .float_parts
                .iter()
                .map(|part| part.capacity() * size_of::<f64>())
                .sum::<usize>()
            + self
                .reservoir
                .samples
                .iter()
                .map(|value| value_bytes(value) - size_of::<Value>())
                .sum::<usize>()
            + self.reservoir.samples.capacity() * size_of::<Value>()
            + self.digest.centroids.capacity() * size_of::<Centroid>()
            + self.levels.capacity() * size_of::<f64>()
            + self.weighted_exact.capacity() * size_of::<(Value, u64)>()
            + self
                .weighted_exact
                .keys()
                .map(|value| value_bytes(value) - size_of::<Value>())
                .sum::<usize>()
            + self.weighted_order.capacity() * size_of::<Value>()
            + self
                .weighted_order
                .iter()
                .map(|value| value_bytes(value) - size_of::<Value>())
                .sum::<usize>()
            + self.deterministic.samples.capacity() * size_of::<(Value, u32)>()
            + self
                .deterministic
                .samples
                .iter()
                .map(|(value, _)| value_bytes(value) - size_of::<Value>())
                .sum::<usize>()
            + (self.timing.tiny.capacity() + self.timing.medium.capacity()) * size_of::<u16>()
            + self.timing.large.as_ref().map_or(0, |large| {
                (large.small.capacity() + large.big.capacity()) * size_of::<u64>()
            })
    }
}

fn extend_exact<T: Copy>(
    out: &mut Vec<T>,
    values: &[T],
    selection: &RowSelection,
    nulls: Option<&[u8]>,
    keep: Option<fn(T) -> bool>,
) {
    if nulls.is_none() && keep.is_none() {
        match selection {
            RowSelection::All => out.extend_from_slice(values),
            RowSelection::Range { start, end } => {
                out.extend_from_slice(&values[*start as usize..*end as usize])
            }
            RowSelection::Indices(indices) => {
                out.extend(indices.iter().map(|&i| values[i as usize]))
            }
        }
        return;
    }
    out.extend((0..selection.len(values.len())).filter_map(|row| {
        let source = selection.source_row(row);
        let value = values[source];
        (nulls.is_none_or(|nulls| nulls[source] == 0) && keep.is_none_or(|keep| keep(value)))
            .then_some(value)
    }));
}

impl Digest {
    fn add_centroid(&mut self, centroid: Centroid) {
        self.centroids.push(centroid);
        self.count += f64::from(centroid.count);
        self.unmerged += 1;
        if self.unmerged > 2048 {
            self.compress();
        }
    }

    fn compress(&mut self) {
        if self.unmerged == 0 && self.centroids.len() <= 2048 {
            return;
        }
        self.centroids
            .sort_unstable_by(|a, b| a.mean.total_cmp(&b.mean));
        let count_epsilon_4 = self.count * 0.01 * 4.0;
        let mut output = Vec::with_capacity(self.centroids.len());
        let mut sum = 0.0;
        let mut iter = self.centroids.drain(..);
        let Some(mut left) = iter.next() else {
            self.unmerged = 0;
            return;
        };
        let mut left_mean = f64::from(left.mean);
        let mut left_count = f64::from(left.count);
        for right in iter {
            let ql = (sum + left_count * 0.5) / self.count;
            let qr = (sum + left_count + f64::from(right.count) * 0.5) / self.count;
            let err = (ql * (1.0 - ql)).min(qr * (1.0 - qr));
            let allowed = count_epsilon_4 * err;
            if left_count + f64::from(right.count) <= allowed
                && (left_mean == f64::from(right.mean)
                    || (!left_mean.is_infinite() && !f64::from(right.mean).is_infinite()))
            {
                left_count += f64::from(right.count);
                if f64::from(right.mean) != left_mean {
                    left_mean +=
                        f64::from(right.count) * (f64::from(right.mean) - left_mean) / left_count;
                }
                left.mean = left_mean as f32;
                left.count = left_count as f32;
            } else {
                sum += f64::from(left.count);
                output.push(left);
                left = right;
                left_mean = f64::from(left.mean);
                left_count = f64::from(left.count);
            }
        }
        output.push(left);
        self.count = sum + left_count;
        self.centroids = output;
        self.unmerged = 0;
        self.compress_brute();
    }

    fn compress_brute(&mut self) {
        if self.centroids.len() <= 2048 {
            return;
        }
        let batch_size = self.centroids.len().div_ceil(2048);
        let mut output = Vec::with_capacity(2048);
        let mut sum = 0.0;
        for chunk in self.centroids.chunks(batch_size) {
            let mut mean = f64::from(chunk[0].mean);
            let mut count = f64::from(chunk[0].count);
            let mut batch_pos = 0;
            for right in &chunk[1..] {
                if batch_pos < batch_size - 1 {
                    count += f64::from(right.count);
                    if f64::from(right.mean) != mean {
                        mean += f64::from(right.count) * (f64::from(right.mean) - mean) / count;
                    }
                    batch_pos += 1;
                }
            }
            if !mean.is_nan() {
                sum += count;
                output.push(Centroid {
                    mean: mean as f32,
                    count: count as f32,
                });
            }
        }
        self.count = sum;
        self.centroids = output;
    }

    fn quantile(&self, level: f64) -> f32 {
        if self.centroids.is_empty() {
            return f32::NAN;
        }
        if self.centroids.len() == 1 {
            return self.centroids[0].mean;
        }
        let x = level * self.count;
        let mut previous_x = 0.0;
        let mut sum = 0.0f32;
        let mut previous_mean = self.centroids[0].mean;
        let mut previous_count = self.centroids[0].count;
        for centroid in &self.centroids {
            let current_x = sum + centroid.count * 0.5;
            if current_x as f64 >= x {
                let left = previous_x + f64::from(previous_count == 1.0) * 0.5;
                let right = current_x as f64 - f64::from(centroid.count == 1.0) * 0.5;
                if x <= left {
                    return previous_mean;
                }
                if x >= right {
                    return centroid.mean;
                }
                let ratio = (x - left) / (right - left);
                return ((1.0 - ratio) * f64::from(previous_mean) + ratio * f64::from(centroid.mean))
                    as f32;
            }
            sum += centroid.count;
            previous_mean = centroid.mean;
            previous_count = centroid.count;
            previous_x = current_x as f64;
        }
        self.centroids[self.centroids.len() - 1].mean
    }
}

#[cfg(test)]
mod tests {
    use coordinator_types::{AggregateParam, Collation, DataType, Value};

    use crate::FunctionRegistry;
    use crate::testing::aggregate;

    fn numbers() -> Vec<Vec<Value>> {
        (0..10).map(|n| vec![Value::UInt64(n)]).collect()
    }

    #[test]
    fn exact_quantiles_use_nearest_lower_index() {
        assert_eq!(
            aggregate("quantileExact", &["UInt8"], &numbers())
                .unwrap()
                .0,
            Value::UInt64(5)
        );
        let function = FunctionRegistry::builtins()
            .resolve_aggregate("quantilesExact", 1)
            .unwrap();
        let bound = function
            .bind_with_params(
                "quantilesExact",
                &[
                    AggregateParam::UInt(0),
                    AggregateParam::Float(0.5),
                    AggregateParam::UInt(1),
                ],
                &[DataType::UInt8],
                Collation::Binary,
            )
            .unwrap();
        let mut acc = bound.kernel.new_accumulator();
        let mut ctx = crate::testing::Ctx::default();
        for row in numbers() {
            acc.step(&row, &mut ctx).unwrap();
        }
        assert_eq!(
            acc.finalize(&mut ctx).unwrap(),
            Value::Array(Box::new([
                Value::UInt64(0),
                Value::UInt64(5),
                Value::UInt64(9)
            ]))
        );
        let registry = FunctionRegistry::builtins();
        let function = registry.resolve_aggregate("quantileExact", 1).unwrap();
        let bound = function
            .bind_with_params(
                "quantileExact",
                &[AggregateParam::Float(0.25)],
                &[DataType::UInt8],
                Collation::Binary,
            )
            .unwrap();
        assert_eq!(bound.return_type, DataType::UInt8);
    }

    #[test]
    fn exact_quantiles_block_batches_match_row_batches() {
        let cases = vec![
            (
                "Float64",
                vec![
                    Value::Float64(9.0),
                    Value::Float64(f64::NAN),
                    Value::Float64(-0.0),
                    Value::Float64(1.0),
                    Value::Float64(5.0),
                    Value::Float64(0.0),
                ],
            ),
            (
                "Decimal(38, 2)",
                [900, 100, 500, 300, 200]
                    .into_iter()
                    .map(Value::from_i128)
                    .collect(),
            ),
            (
                "UInt256",
                [9, 1, 5, 3, 7]
                    .into_iter()
                    .map(|value| Value::UInt256(Box::new(coordinator_types::U256::from_u64(value))))
                    .collect(),
            ),
        ];
        for (type_name, values) in cases {
            let ty = DataType::from_name(type_name).unwrap();
            let registry = FunctionRegistry::builtins();
            let bound = registry
                .resolve_aggregate("quantilesExact", 1)
                .unwrap()
                .bind_with_params(
                    "quantilesExact",
                    &[
                        AggregateParam::Float(0.9),
                        AggregateParam::UInt(0),
                        AggregateParam::Float(0.5),
                        AggregateParam::UInt(0),
                        AggregateParam::UInt(1),
                    ],
                    std::slice::from_ref(&ty),
                    Collation::Binary,
                )
                .unwrap();
            let mut block_acc = bound.kernel.new_accumulator();
            let mut row_acc = bound.kernel.new_accumulator();
            let mut ctx = crate::testing::Ctx::default();
            let mut column = coordinator_columns::ColumnBuffer::new(&ty);
            for value in &values {
                column.push(value.clone()).unwrap();
                row_acc.step(std::slice::from_ref(value), &mut ctx).unwrap();
            }
            block_acc
                .step_block(
                    &[coordinator_columns::Column::new(std::sync::Arc::new(
                        column,
                    ))],
                    &mut ctx,
                )
                .unwrap();
            let expected = row_acc.finalize(&mut ctx).unwrap();
            assert_eq!(
                block_acc.finalize(&mut ctx).unwrap(),
                expected,
                "{type_name}"
            );

            let mut state = Vec::new();
            block_acc.write_state(&mut state).unwrap();
            let mut merged = bound.kernel.new_accumulator();
            merged.merge_state(&mut &state[..]).unwrap();
            assert_eq!(merged.finalize(&mut ctx).unwrap(), expected, "{type_name}");

            let extra = values.last().unwrap().clone();
            block_acc
                .step(std::slice::from_ref(&extra), &mut ctx)
                .unwrap();
            row_acc.step(&[extra], &mut ctx).unwrap();
            assert_eq!(
                block_acc.finalize(&mut ctx).unwrap(),
                row_acc.finalize(&mut ctx).unwrap(),
                "{type_name}"
            );
        }
    }

    #[test]
    fn reservoir_quantile_interpolates_and_median_is_an_alias() {
        assert_eq!(
            aggregate("quantile", &["UInt8"], &numbers()).unwrap().0,
            Value::Float64(4.5)
        );
        assert_eq!(
            aggregate("median", &["UInt8"], &numbers()).unwrap().0,
            Value::Float64(4.5)
        );
    }

    #[test]
    fn reservoir_preserves_decimal_scale_and_wide_integer_magnitude() {
        let rows = vec![vec![Value::Int64(100)], vec![Value::Int64(200)]];
        let (value, ty) = aggregate("quantile", &["Decimal(18, 2)"], &rows).unwrap();
        assert_eq!(value, Value::Int64(150));
        assert_eq!(ty, DataType::from_name("Decimal(18, 2)").unwrap());
        let wide = 12_345_678_901_234_567_890u64;
        let rows = vec![vec![Value::UInt256(Box::new(
            coordinator_types::U256::from_u64(wide),
        ))]];
        assert_eq!(
            aggregate("quantile", &["UInt256"], &rows).unwrap().0,
            Value::Float64(wide as f64)
        );
        assert_eq!(
            aggregate("quantileTDigest", &["Decimal(18, 2)"], &[])
                .unwrap_err()
                .error_code(),
            coordinator_types::ErrorCode::IllegalTypeOfArgument
        );
        let rows = vec![vec![Value::Int64(-150)], vec![Value::Int64(50)]];
        assert_eq!(
            aggregate("quantile", &["Decimal(18, 2)"], &rows).unwrap().0,
            Value::Int64(-50)
        );
        assert_eq!(
            aggregate("quantile", &["Decimal(18, 2)"], &[]).unwrap().0,
            Value::Int64(0)
        );
    }

    #[test]
    fn phase3_quantiles_cover_plural_weights_determinism_and_timing() {
        let registry = crate::FunctionRegistry::builtins();
        let function = registry
            .resolve_aggregate("quantilesExactWeighted", 2)
            .unwrap();
        let bound = function
            .bind_with_params(
                "quantilesExactWeighted",
                &[
                    AggregateParam::UInt(0),
                    AggregateParam::Float(0.5),
                    AggregateParam::UInt(1),
                ],
                &[DataType::UInt64, DataType::UInt64],
                Collation::Binary,
            )
            .unwrap();
        let mut acc = bound.kernel.new_accumulator();
        let mut ctx = crate::testing::Ctx::default();
        for (value, weight) in [(1, 1), (2, 2), (3, 1)] {
            acc.step(&[Value::UInt64(value), Value::UInt64(weight)], &mut ctx)
                .unwrap();
        }
        assert_eq!(
            acc.finalize(&mut ctx).unwrap(),
            Value::Array(Box::new([
                Value::UInt64(1),
                Value::UInt64(2),
                Value::UInt64(3),
            ]))
        );

        let rows: Vec<Vec<Value>> = (0..10)
            .map(|number| vec![Value::UInt64(number), Value::UInt64(number + 1)])
            .collect();
        assert_eq!(
            aggregate("quantileDeterministic", &["UInt64", "UInt64"], &rows)
                .unwrap()
                .0,
            Value::Float64(4.5)
        );
        let timing_rows = vec![
            vec![Value::UInt64(1)],
            vec![Value::UInt64(2)],
            vec![Value::UInt64(2)],
            vec![Value::UInt64(3)],
            vec![Value::UInt64(30001)],
        ];
        let bound = registry
            .resolve_aggregate("quantilesTiming", 1)
            .unwrap()
            .bind_with_params(
                "quantilesTiming",
                &[
                    AggregateParam::UInt(0),
                    AggregateParam::Float(0.5),
                    AggregateParam::UInt(1),
                ],
                &[DataType::UInt64],
                Collation::Binary,
            )
            .unwrap();
        let mut acc = bound.kernel.new_accumulator();
        for row in &timing_rows {
            acc.step(row, &mut ctx).unwrap();
        }
        assert_eq!(
            acc.finalize(&mut ctx).unwrap(),
            Value::Array(Box::new([
                Value::Float64(1.0),
                Value::Float64(2.0),
                Value::Float64(30000.0),
            ]))
        );
    }

    #[test]
    fn t_digest_interpolates_centroids() {
        assert_eq!(
            aggregate("quantileTDigest", &["UInt8"], &numbers())
                .unwrap()
                .0,
            Value::Float64(4.0)
        );
        assert_eq!(
            aggregate("medianTDigest", &["UInt8"], &numbers())
                .unwrap()
                .0,
            Value::Float64(4.0)
        );
    }

    #[test]
    fn date32_quantiles_return_signed_int64_and_round_trip_deterministic_state() {
        let rows = vec![vec![Value::Int64(-100)], vec![Value::Int64(-50)]];
        assert_eq!(
            aggregate("quantile", &["Date32"], &rows).unwrap().0,
            Value::Int64(-75)
        );
        assert_eq!(
            aggregate("quantileTDigest", &["Date32"], &rows).unwrap().0,
            Value::Int64(-100)
        );

        let registry = crate::FunctionRegistry::builtins();
        let function = registry
            .resolve_aggregate("quantileDeterministic", 2)
            .unwrap();
        let bound = function
            .bind_with_params(
                "quantileDeterministic",
                &[AggregateParam::Float(0.5)],
                &[DataType::Date32, DataType::UInt64],
                Collation::Binary,
            )
            .unwrap();
        let mut acc = bound.kernel.new_accumulator();
        let mut ctx = crate::testing::Ctx::default();
        for (day, det) in [(-100, 1), (-50, 2)] {
            acc.step(&[Value::Int64(day), Value::UInt64(det)], &mut ctx)
                .unwrap();
        }
        assert_eq!(acc.finalize(&mut ctx).unwrap(), Value::Int64(-75));

        let mut bytes = Vec::new();
        acc.write_state(&mut bytes).unwrap();
        let mut merged = bound.kernel.new_accumulator();
        let mut slice = bytes.as_slice();
        merged.merge_state(&mut slice).unwrap();
        assert!(slice.is_empty());
        assert_eq!(merged.finalize(&mut ctx).unwrap(), Value::Int64(-75));
    }
}
