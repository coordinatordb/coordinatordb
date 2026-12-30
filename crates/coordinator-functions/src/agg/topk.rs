/*! Filtered Space-Saving top values and weighted top values, with mergeable native states. */

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;

use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, FnContext,
};
use coordinator_types::{
    AggregateParam, Collation, DataType, Error, ErrorCode, Result, TupleDef, Value, value_bytes,
};

use super::state::{in_state, read_string, read_var_uint, write_string, write_var_uint};
use crate::registry::{Arity, FunctionRegistry};

const MAX_SIZE: u64 = 0x00ff_ffff;
const MAX_ALPHA: u64 = u32::MAX as u64;

pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_aggregate(
        "topK",
        Arity::Exact(1),
        Arc::new(TopKAgg { weighted: false }),
    );
    reg.add_aggregate(
        "topKWeighted",
        Arity::Exact(2),
        Arc::new(TopKAgg { weighted: true }),
    );
}

#[derive(Debug)]
struct TopKAgg {
    weighted: bool,
}

fn parameter(param: &AggregateParam) -> u64 {
    match param {
        AggregateParam::UInt(n) => *n,
        AggregateParam::Int(n) => *n as u64,
        AggregateParam::Float(n) => *n as u64,
        AggregateParam::Bool(n) => u64::from(*n),
        AggregateParam::String(_) | AggregateParam::Null => 0,
    }
}

impl AggregateFunction for TopKAgg {
    fn bind(&self, name: &str, args: &[DataType], collation: Collation) -> Result<BoundAggregate> {
        self.bind_with_params(name, &[], args, collation)
    }

    fn bind_with_params(
        &self,
        name: &str,
        params: &[AggregateParam],
        args: &[DataType],
        _: Collation,
    ) -> Result<BoundAggregate> {
        if params.len() > 3 {
            return Err(Error::new(
                ErrorCode::WrongArgumentCount,
                format!("Aggregate function '{name}' requires three parameters or less"),
            ));
        }
        if self.weighted && !args[1].is_integer() {
            return Err(Error::new(
                ErrorCode::IllegalTypeOfArgument,
                "The second argument for aggregate function 'topKWeighted' must have integer type",
            ));
        }
        let threshold = params.first().map_or(10, parameter);
        let load_factor = params.get(1).map_or(3, parameter);
        let include_counts = match params.get(2) {
            None => false,
            Some(AggregateParam::String(option)) if option.as_ref() == "counts" => true,
            Some(AggregateParam::String(option)) => {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Aggregate function {name} doesn't support a parameter: {option}"),
                ));
            }
            Some(_) => {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Aggregate function {name} requires the last parameter to be 'counts'"),
                ));
            }
        };
        let reserved = threshold.wrapping_mul(load_factor);
        if threshold > MAX_SIZE || load_factor > MAX_SIZE || reserved > MAX_SIZE {
            return Err(Error::new(
                ErrorCode::ArgumentOutOfBound,
                format!(
                    "Too large parameter(s) for aggregate function '{name}' (maximum is {MAX_SIZE})"
                ),
            ));
        }
        if threshold == 0 || reserved == 0 {
            return Err(Error::new(
                ErrorCode::ArgumentOutOfBound,
                format!("Parameter 0 is illegal for aggregate function '{name}'"),
            ));
        }
        let input = args[0]
            .storage_type()
            .remove_low_cardinality_recursive()
            .remove_nullable()
            .clone();
        let element = if include_counts {
            DataType::Tuple(
                TupleDef {
                    elements: Box::new([input.clone(), DataType::UInt64, DataType::UInt64]),
                    names: Some(Box::new(["item".into(), "count".into(), "error".into()])),
                }
                .into(),
            )
        } else {
            input.clone()
        };
        Ok(BoundAggregate {
            return_type: DataType::Array(Box::new(element).into()),
            kernel: Arc::new(TopKKernel {
                weighted: self.weighted,
                threshold: threshold as usize,
                reserved: reserved as usize,
                include_counts,
                ty: input,
            }),
        })
    }
}

#[derive(Debug)]
struct TopKKernel {
    weighted: bool,
    threshold: usize,
    reserved: usize,
    include_counts: bool,
    ty: DataType,
}

impl AggregateKernel for TopKKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(TopKAcc {
            weighted: self.weighted,
            threshold: self.threshold,
            include_counts: self.include_counts,
            ty: self.ty.clone(),
            set: SpaceSaving::new(self.reserved, self.ty.clone()),
        })
    }
}

#[derive(Clone)]
struct Counter {
    key: Value,
    count: u64,
    error: u64,
}

struct SpaceSaving {
    capacity: usize,
    target: usize,
    counters: Vec<Counter>,
    positions: HashMap<Value, usize>,
    alpha: Vec<u64>,
    ty: DataType,
}

impl SpaceSaving {
    fn new(capacity: usize, ty: DataType) -> Self {
        Self {
            capacity,
            target: (capacity * 2).max(64),
            counters: Vec::with_capacity(capacity.min(64)),
            positions: HashMap::new(),
            alpha: Vec::new(),
            ty,
        }
    }

    fn alpha_len(&self) -> usize {
        (self.capacity * 6).next_power_of_two()
    }

    fn ensure_alpha(&mut self) {
        if self.alpha.is_empty() {
            self.alpha.resize(self.alpha_len(), 0);
        }
    }

    fn insert(&mut self, key: Value, increment: u64, error: u64) {
        if let Some(&at) = self.positions.get(&key) {
            let counter = &mut self.counters[at];
            counter.count = counter.count.wrapping_add(increment);
            counter.error = counter.error.wrapping_add(error);
            return;
        }
        if self.counters.len() < self.capacity {
            self.push(Counter {
                key,
                count: increment,
                error,
            });
            return;
        }
        self.ensure_alpha();
        let hash = top_hash(&self.ty, &key);
        let alpha = self.alpha[hash & (self.alpha.len() - 1)];
        self.push(Counter {
            key,
            count: alpha.wrapping_add(increment),
            error: alpha.wrapping_add(error),
        });
    }

    fn push(&mut self, counter: Counter) {
        self.positions
            .insert(counter.key.clone(), self.counters.len());
        self.counters.push(counter);
        self.truncate(false);
    }

    fn merge(&mut self, other: &Self) {
        if other.counters.is_empty() {
            return;
        }
        if self.counters.is_empty() {
            self.counters.clone_from(&other.counters);
            self.alpha.clone_from(&other.alpha);
            self.rebuild();
            return;
        }
        let m1 = if self.counters.len() >= self.capacity {
            self.alpha.iter().copied().max().unwrap_or(0)
        } else {
            0
        };
        let m2 = if other.counters.len() >= other.capacity {
            other.alpha.iter().copied().max().unwrap_or(0)
        } else {
            0
        };
        if m2 > 0 {
            for counter in &mut self.counters {
                counter.count = counter.count.wrapping_add(m2);
                counter.error = counter.error.wrapping_add(m2);
            }
        }
        for counter in &other.counters {
            if let Some(&at) = self.positions.get(&counter.key) {
                let current = &mut self.counters[at];
                current.count = current.count.wrapping_add(counter.count.wrapping_sub(m2));
                current.error = current.error.wrapping_add(counter.error.wrapping_sub(m2));
            } else {
                self.positions
                    .insert(counter.key.clone(), self.counters.len());
                self.counters.push(Counter {
                    key: counter.key.clone(),
                    count: counter.count.wrapping_add(m1),
                    error: counter.error.wrapping_add(m1),
                });
            }
        }
        if !other.alpha.is_empty() {
            self.ensure_alpha();
            for (left, right) in self.alpha.iter_mut().zip(&other.alpha) {
                *left = left.saturating_add(*right).min(MAX_ALPHA);
            }
        }
        self.truncate(true);
    }

    fn truncate(&mut self, rebuild: bool) {
        if self.counters.len() >= self.target {
            self.ensure_alpha();
            self.counters
                .select_nth_unstable_by(self.capacity, |a, b| compare(b, a));
            for counter in &self.counters[self.capacity..] {
                let at = top_hash(&self.ty, &counter.key) & (self.alpha.len() - 1);
                self.alpha[at] = self.alpha[at]
                    .saturating_add(counter.count.wrapping_sub(counter.error))
                    .min(MAX_ALPHA);
            }
            self.counters.truncate(self.capacity);
            self.rebuild();
        } else if rebuild {
            self.rebuild();
        }
    }

    fn rebuild(&mut self) {
        self.positions.clear();
        self.positions.reserve(self.counters.len());
        for (at, counter) in self.counters.iter().enumerate() {
            self.positions.insert(counter.key.clone(), at);
        }
    }

    fn top(&self, limit: usize) -> Vec<Counter> {
        let mut result = self.counters.clone();
        let limit = limit.min(result.len());
        for start in (0..limit / 2).rev() {
            sift_down(&mut result, start, limit);
        }
        for at in limit..result.len() {
            if compare(&result[at], &result[0]) == Ordering::Greater {
                result.swap(0, at);
                sift_down(&mut result, 0, limit);
            }
        }
        for end in (1..limit).rev() {
            result.swap(0, end);
            sift_down(&mut result, 0, end);
        }
        result.truncate(limit);
        result
    }

    fn heap_bytes(&self) -> usize {
        self.counters
            .iter()
            .map(|c| value_bytes(&c.key) - size_of::<Value>())
            .sum::<usize>()
            + self
                .positions
                .keys()
                .map(|key| value_bytes(key) - size_of::<Value>())
                .sum::<usize>()
            + self.alpha.capacity() * size_of::<u64>()
            + self.counters.capacity() * size_of::<Counter>()
            + self.positions.capacity() * (size_of::<(Value, usize)>() + 1)
    }
}

fn compare(left: &Counter, right: &Counter) -> Ordering {
    left.count
        .wrapping_sub(left.error)
        .cmp(&right.count.wrapping_sub(right.error))
        .then_with(|| left.count.cmp(&right.count))
}

fn sift_down(counters: &mut [Counter], start: usize, end: usize) {
    let mut at = start;
    loop {
        let left = at * 2 + 1;
        if left >= end {
            return;
        }
        let right = left + 1;
        let child =
            if right < end && compare(&counters[left], &counters[right]) == Ordering::Greater {
                right
            } else {
                left
            };
        if compare(&counters[at], &counters[child]) != Ordering::Greater {
            return;
        }
        counters.swap(at, child);
        at = child;
    }
}

fn top_hash(ty: &DataType, value: &Value) -> usize {
    let base = ty.base();
    if matches!(base, DataType::String | DataType::FixedString(_)) {
        return string_hash(value.as_bytes().unwrap_or_default()) as usize;
    }
    let bytes = if matches!(
        base,
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64
    ) && value.as_f64() == Some(0.0)
    {
        vec![0; 8]
    } else {
        crate::scalar::hash::native_bytes(base, value).expect("topK keys are serializable")
    };
    let mut hash = !0u32;
    for chunk in bytes.chunks(8) {
        let mut word = [0; 8];
        word[..chunk.len()].copy_from_slice(chunk);
        hash = crc32c::crc32c_append(hash, &word);
    }
    hash as usize
}

fn string_hash(bytes: &[u8]) -> u32 {
    if bytes.len() < 8 {
        let mut word = [0; 8];
        word[..bytes.len()].copy_from_slice(bytes);
        word[7] = bytes.len() as u8;
        return crc32c::crc32c_append(!0, &word);
    }
    let mut hash = !0u32;
    let (chunks, tail) = bytes.as_chunks::<8>();
    for chunk in chunks {
        hash = crc32c::crc32c_append(hash, chunk);
    }
    if !tail.is_empty() {
        let mut word = [0; 8];
        word.copy_from_slice(&bytes[bytes.len() - 8..]);
        let shift = 8 * (8 - tail.len());
        let mut value = u64::from_le_bytes(word) & (u64::MAX << shift);
        value |= tail.len() as u64;
        word = value.to_le_bytes();
        hash = crc32c::crc32c_append(hash, &word);
    }
    hash
}

struct TopKAcc {
    weighted: bool,
    threshold: usize,
    include_counts: bool,
    ty: DataType,
    set: SpaceSaving,
}

impl TopKAcc {
    fn read(&mut self, input: &mut &[u8]) -> Result<()> {
        let count = read_var_uint(input)?;
        if count > self.set.capacity as u64 {
            return Err(super::state::corrupt("too many topK counters"));
        }
        let mut counters = Vec::with_capacity(count.min(input.len() as u64) as usize);
        for _ in 0..count {
            let key = match &self.ty {
                DataType::String => Value::string(read_string(input)?),
                DataType::FixedString(_) => Value::string(read_string(input)?),
                _ => coordinator_fileformat::value_codec::read_value(&self.ty, input)
                    .map_err(in_state)?,
            };
            counters.push(Counter {
                key,
                count: read_var_uint(input)?,
                error: read_var_uint(input)?,
            });
        }
        let alpha_count = read_var_uint(input)?;
        let expected_alpha = self.set.alpha_len();
        let alpha = if alpha_count == 0 {
            Vec::new()
        } else {
            if alpha_count < expected_alpha as u64 {
                return Err(super::state::corrupt("short topK alpha map"));
            }
            if alpha_count > input.len() as u64 {
                return Err(super::state::corrupt("truncated topK alpha map"));
            }
            let mut alpha = vec![0; expected_alpha];
            for at in 0..alpha_count {
                let value = read_var_uint(input)?;
                if let Some(slot) = alpha.get_mut(at as usize) {
                    *slot = value;
                }
            }
            alpha
        };
        if !counters.is_empty() {
            let mut other = SpaceSaving::new(self.set.capacity, self.ty.clone());
            other.counters = counters;
            other.alpha = alpha;
            other.truncate(true);
            self.set.merge(&other);
        }
        Ok(())
    }
}

impl AggregateAccumulator for TopKAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if args.iter().any(Value::is_null) {
            return Ok(());
        }
        let weight = if self.weighted {
            match &args[1] {
                Value::UInt64(n) => *n,
                Value::Int64(n) => *n as u64,
                Value::UInt128(limbs) | Value::Int128(limbs) => limbs[0],
                Value::UInt256(n) => n.0[0],
                Value::Int256(n) => n.0[0],
                _ => 0,
            }
        } else {
            1
        };
        self.set.insert(args[0].clone(), weight, 0);
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        let result = self.set.top(self.threshold).into_iter().map(|counter| {
            if self.include_counts {
                Value::Tuple(Box::new([
                    counter.key,
                    Value::UInt64(counter.count),
                    Value::UInt64(counter.error),
                ]))
            } else {
                counter.key
            }
        });
        Ok(Value::Array(result.collect::<Vec<_>>().into()))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        let counters = self.set.top(self.set.capacity);
        write_var_uint(counters.len() as u64, out);
        for counter in counters {
            match self.ty {
                DataType::String | DataType::FixedString(_) => {
                    write_string(counter.key.as_bytes().unwrap_or_default(), out);
                }
                _ => coordinator_fileformat::value_codec::write_value(&self.ty, &counter.key, out)
                    .map_err(in_state)?,
            }
            write_var_uint(counter.count, out);
            write_var_uint(counter.error, out);
        }
        if self.set.alpha.is_empty() {
            let alpha_len = self.set.alpha_len();
            write_var_uint(alpha_len as u64, out);
            out.try_reserve(alpha_len).map_err(|_| {
                Error::new(
                    ErrorCode::QueryMemoryLimitExceeded,
                    "topK state exceeds available memory",
                )
            })?;
            out.resize(out.len() + alpha_len, 0);
        } else {
            write_var_uint(self.set.alpha.len() as u64, out);
            for value in &self.set.alpha {
                write_var_uint(*value, out);
            }
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        self.read(input)
    }

    fn heap_bytes(&self) -> usize {
        self.set.heap_bytes()
    }
}

#[cfg(test)]
mod tests {
    use coordinator_types::{AggregateParam, Collation, DataType, Value};

    use crate::FunctionRegistry;

    #[test]
    fn wide_integer_weights_keep_their_low_u64() {
        let registry = FunctionRegistry::builtins();
        let function = registry.resolve_aggregate("topKWeighted", 2).unwrap();
        let bound = function
            .bind_with_params(
                "topKWeighted",
                &[AggregateParam::UInt(1)],
                &[DataType::String, DataType::UInt128],
                Collation::Binary,
            )
            .unwrap();
        let mut acc = bound.kernel.new_accumulator();
        let mut ctx = crate::testing::Ctx::default();
        for (key, weight) in [("a", 5), ("b", 1), ("a", 5)] {
            acc.step(&[Value::string(key), Value::UInt128([weight, 0])], &mut ctx)
                .unwrap();
        }
        assert_eq!(
            acc.finalize(&mut ctx).unwrap(),
            Value::Array(Box::new([Value::string("a")]))
        );
    }

    #[test]
    fn filtered_space_saving_returns_counts_and_weights() {
        let registry = FunctionRegistry::builtins();
        for (name, types, weighted) in [
            ("topK", vec![DataType::String], false),
            (
                "topKWeighted",
                vec![DataType::String, DataType::UInt64],
                true,
            ),
        ] {
            let function = registry.resolve_aggregate(name, types.len()).unwrap();
            let bound = function
                .bind_with_params(name, &[AggregateParam::UInt(2)], &types, Collation::Binary)
                .unwrap();
            let mut acc = bound.kernel.new_accumulator();
            let mut ctx = crate::testing::Ctx::default();
            let rows: &[(&str, u64)] = if weighted {
                &[("a", 1), ("a", 1), ("b", 5), ("c", 10)]
            } else {
                &[("a", 1), ("a", 1), ("a", 1), ("b", 1)]
            };
            for (key, weight) in rows {
                acc.step(&[Value::string(*key), Value::UInt64(*weight)], &mut ctx)
                    .unwrap();
            }
            let expected = if weighted { ["c", "b"] } else { ["a", "b"] };
            assert_eq!(
                acc.finalize(&mut ctx).unwrap(),
                Value::Array(
                    expected
                        .into_iter()
                        .map(Value::string)
                        .collect::<Vec<_>>()
                        .into()
                ),
                "{name}"
            );
            let mut bytes = Vec::new();
            acc.write_state(&mut bytes).unwrap();
            let mut merged = bound.kernel.new_accumulator();
            merged.merge_state(&mut &bytes[..]).unwrap();
            assert_eq!(
                merged.finalize(&mut ctx).unwrap(),
                acc.finalize(&mut ctx).unwrap()
            );
        }
    }
}
