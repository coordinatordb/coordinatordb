/*! Positional, intersection, bounded, sampled, and sorted collection aggregates. */

use std::collections::{BinaryHeap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, FnContext,
    GroupAggregate,
};
use coordinator_types::{
    AggregateParam, CastMode, Caster, Collation, DataType, Error, ErrorCode, NullOrder, Result,
    Value, compare_values, value_bytes,
};

use super::quantile::Pcg32;
use super::state::{
    in_state, read_array, read_string, read_var_uint, write_string, write_var_uint,
};
use crate::registry::{Arity, FunctionRegistry};

const MAX_ARRAY_SIZE: u64 = 0x00ff_ffff;
const MAX_INTERSECT_SIZE: u64 = 100_000_000;

pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_aggregate("groupArrayInsertAt", Arity::Exact(2), Arc::new(InsertAt));
    reg.add_aggregate("groupArrayIntersect", Arity::Exact(1), Arc::new(Intersect));
    for (name, kind) in [
        ("groupArrayLast", BoundedKind::Last),
        ("groupArraySample", BoundedKind::Sample),
        ("groupArraySorted", BoundedKind::Sorted),
    ] {
        reg.add_aggregate(name, Arity::Exact(1), Arc::new(Bounded { kind }));
    }
}

fn parameter(param: &AggregateParam, name: &str) -> Result<u64> {
    match param {
        AggregateParam::UInt(n) if *n > 0 => Ok(*n),
        AggregateParam::Int(n) if *n > 0 => Ok(*n as u64),
        _ => Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("Parameter for aggregate function {name} should be positive number"),
        )),
    }
}

fn write_value(ty: &DataType, value: &Value, out: &mut Vec<u8>) -> Result<()> {
    coordinator_fileformat::value_codec::write_value(ty, value, out).map_err(in_state)
}

fn read_value(ty: &DataType, input: &mut &[u8]) -> Result<Value> {
    coordinator_fileformat::value_codec::read_value(ty, input).map_err(in_state)
}

fn values_heap(values: &[Value], capacity: usize) -> usize {
    capacity * size_of::<Value>()
        + values
            .iter()
            .map(|value| value_bytes(value) - size_of::<Value>())
            .sum::<usize>()
}

#[derive(Debug)]
struct InsertAt;

impl AggregateFunction for InsertAt {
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
        if params.len() > 2 {
            return Err(Error::new(
                ErrorCode::WrongArgumentCount,
                "Aggregate function groupArrayInsertAt requires at most two parameters",
            ));
        }
        let resize = match params.get(1) {
            None => None,
            Some(param) => {
                let size = match param {
                    AggregateParam::UInt(size) => *size,
                    AggregateParam::Int(size) if *size >= 0 => *size as u64,
                    _ => {
                        return Err(Error::new(
                            ErrorCode::InvalidArgument,
                            format!("Invalid size parameter for aggregate function {name}"),
                        ));
                    }
                };
                if size > MAX_ARRAY_SIZE {
                    return Err(Error::new(
                        ErrorCode::TooLargeArraySize,
                        format!("Too large array size (maximum: {MAX_ARRAY_SIZE})"),
                    ));
                }
                (size > 0).then_some(size)
            }
        };
        super::bind_skipping_nulls(args, |types| {
            if !types[1].is_unsigned_integer() {
                return Err(crate::signature::illegal_aggregate_argument(
                    name, &types[1],
                ));
            }
            let ty = types[0].remove_low_cardinality_recursive();
            let default = match params.first() {
                None | Some(AggregateParam::Null) => ty.default_value(),
                Some(param) => {
                    let (source_type, value) = match param {
                        AggregateParam::UInt(n) => (DataType::UInt64, Value::UInt64(*n)),
                        AggregateParam::Int(n) => (DataType::Int64, Value::Int64(*n)),
                        AggregateParam::Float(n) => (DataType::Float64, Value::Float64(*n)),
                        AggregateParam::String(s) => {
                            (DataType::String, Value::string(s.as_bytes()))
                        }
                        AggregateParam::Bool(v) => (DataType::Bool, Value::UInt64(u64::from(*v))),
                        AggregateParam::Null => {
                            unreachable!("NULL uses the argument type's default")
                        }
                    };
                    Caster::new(&source_type, &ty, CastMode::Cast)
                        .and_then(|caster| caster.cast(value))
                        .map_err(|e| e.with_context(format!("invalid default for {name}")))?
                }
            };
            Ok((
                DataType::Array(Box::new(ty.clone()).into()),
                Arc::new(InsertAtKernel {
                    ty,
                    default,
                    resize,
                }),
            ))
        })
    }
}

#[derive(Debug)]
struct InsertAtKernel {
    ty: DataType,
    default: Value,
    resize: Option<u64>,
}

impl AggregateKernel for InsertAtKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(InsertAtAcc {
            ty: self.ty.clone(),
            default: self.default.clone(),
            resize: self.resize,
            values: Vec::new(),
        })
    }
}

struct InsertAtAcc {
    ty: DataType,
    default: Value,
    resize: Option<u64>,
    values: Vec<Option<Value>>,
}

/**
 * Extract an unsigned array position from a `UInt8`..`UInt256` value.
 *
 * # Returns
 *
 * `Some(pos)` when the value fits in `u64`, or `None` when a `UInt128`/`UInt256`
 * position exceeds `u64::MAX` (which is always past `MAX_ARRAY_SIZE` and any valid
 * resize bound).
 */
fn unsigned_position(value: &Value) -> Option<u64> {
    match value {
        Value::UInt64(n) => Some(*n),
        Value::UInt128(_) => value.as_u128().and_then(|n| u64::try_from(n).ok()),
        Value::UInt256(u) if u.0[1] == 0 && u.0[2] == 0 && u.0[3] == 0 => Some(u.0[0]),
        _ => None,
    }
}

impl AggregateAccumulator for InsertAtAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if args.iter().any(Value::is_null) {
            return Ok(());
        }
        let Some(position) = unsigned_position(&args[1]) else {
            if self.resize.is_some() {
                return Ok(());
            }
            return Err(Error::new(
                ErrorCode::TooLargeArraySize,
                format!(
                    "Too large array size: position argument is greater or equals to limit ({MAX_ARRAY_SIZE})"
                ),
            ));
        };
        if self.resize.is_some_and(|size| position >= size) {
            return Ok(());
        }
        if position >= MAX_ARRAY_SIZE {
            return Err(Error::new(
                ErrorCode::TooLargeArraySize,
                format!(
                    "Too large array size: position argument ({position}) is greater or equals to limit ({MAX_ARRAY_SIZE})"
                ),
            ));
        }
        let position = position as usize;
        if self.values.len() <= position {
            self.values.resize(position + 1, None);
        }
        if self.values[position].is_none() {
            self.values[position] = Some(args[0].clone());
        }
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        let size = self.resize.unwrap_or(self.values.len() as u64) as usize;
        let mut values = Vec::with_capacity(size);
        for index in 0..size {
            values.push(
                self.values
                    .get(index)
                    .and_then(Option::as_ref)
                    .unwrap_or(&self.default)
                    .clone(),
            );
        }
        Ok(Value::Array(values.into_boxed_slice()))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_var_uint(self.values.len() as u64, out);
        for value in &self.values {
            out.push(u8::from(value.is_none()));
            if let Some(value) = value {
                write_value(&self.ty, value, out)?;
            }
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let size = read_var_uint(input)?;
        if size > MAX_ARRAY_SIZE || self.resize.is_some_and(|limit| size > limit) {
            return Err(Error::new(
                ErrorCode::TooLargeArraySize,
                "Too large array size in groupArrayInsertAt state",
            ));
        }
        for index in 0..size as usize {
            let missing = read_array::<1>(input)?[0];
            if missing > 1 {
                return Err(super::state::corrupt(
                    "invalid groupArrayInsertAt null flag",
                ));
            }
            let value = if missing == 0 {
                Some(read_value(&self.ty, input)?)
            } else {
                None
            };
            if index == self.values.len() {
                self.values.push(value);
            } else if self.values[index].is_none() {
                self.values[index] = value;
            }
        }
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        self.values.capacity() * size_of::<Option<Value>>()
            + self
                .values
                .iter()
                .flatten()
                .map(|value| value_bytes(value) - size_of::<Value>())
                .sum::<usize>()
            + value_bytes(&self.default)
            - size_of::<Value>()
    }
}

#[derive(Debug)]
struct Intersect;

impl AggregateFunction for Intersect {
    fn bind(&self, name: &str, args: &[DataType], _: Collation) -> Result<BoundAggregate> {
        super::bind_skipping_nulls(args, |types| {
            let DataType::Array(element) = &types[0] else {
                return Err(crate::signature::illegal_aggregate_argument(
                    name, &types[0],
                ));
            };
            Ok((
                types[0].clone(),
                Arc::new(IntersectKernel {
                    element: element.as_ref().clone(),
                }),
            ))
        })
    }
}

#[derive(Debug)]
struct IntersectKernel {
    element: DataType,
}

impl AggregateKernel for IntersectKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(IntersectAcc {
            element: self.element.clone(),
            values: HashSet::new(),
            version: 0,
        })
    }
}

struct IntersectAcc {
    element: DataType,
    values: HashSet<Value>,
    version: u64,
}

impl IntersectAcc {
    fn intersect(&mut self, other: &HashSet<Value>) {
        if self.version == 0 {
            self.values.clone_from(other);
        } else if !self.values.is_empty() {
            self.values.retain(|value| other.contains(value));
        }
        self.version = self.version.wrapping_add(1);
    }
}

impl AggregateAccumulator for IntersectAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if args[0].is_null() {
            return Ok(());
        }
        let Value::Array(values) = &args[0] else {
            return Err(super::state::corrupt(
                "groupArrayIntersect argument is not an array",
            ));
        };
        self.version = self.version.wrapping_add(1);
        if self.version == 1 {
            self.values.extend(values.iter().cloned());
        } else if !self.values.is_empty() {
            let row: HashSet<Value> = values.iter().cloned().collect();
            self.values.retain(|value| row.contains(value));
        }
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        let mut out: Vec<Value> = self.values.iter().cloned().collect();
        out.sort_unstable_by(|a, b| {
            compare_values(&self.element, a, b, NullOrder::Greatest, Collation::Binary)
        });
        Ok(Value::Array(out.into_boxed_slice()))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_var_uint(self.version, out);
        write_var_uint(self.values.len() as u64, out);
        for value in &self.values {
            write_value(&self.element, value, out)?;
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let version = read_var_uint(input)?;
        let size = read_var_uint(input)?;
        if size > MAX_INTERSECT_SIZE {
            return Err(Error::new(
                ErrorCode::TooLargeArraySize,
                "Too large array size in groupArrayIntersect state",
            ));
        }
        let mut other = HashSet::with_capacity(size.min(input.len() as u64) as usize);
        for _ in 0..size {
            other.insert(read_value(&self.element, input)?);
        }
        if version != 0 {
            self.intersect(&other);
        }
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        self.values.capacity() * size_of::<Value>()
            + self
                .values
                .iter()
                .map(|value| value_bytes(value) - size_of::<Value>())
                .sum::<usize>()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BoundedKind {
    Last,
    Sample,
    Sorted,
}

#[derive(Debug)]
struct Bounded {
    kind: BoundedKind,
}

impl AggregateFunction for Bounded {
    fn bind(&self, name: &str, args: &[DataType], collation: Collation) -> Result<BoundAggregate> {
        self.bind_with_params(name, &[], args, collation)
    }

    fn bind_with_params(
        &self,
        name: &str,
        params: &[AggregateParam],
        args: &[DataType],
        collation: Collation,
    ) -> Result<BoundAggregate> {
        let expected = if self.kind == BoundedKind::Sample {
            1..=2
        } else {
            1..=1
        };
        if !expected.contains(&params.len()) {
            return Err(Error::new(
                if self.kind == BoundedKind::Sample {
                    ErrorCode::WrongArgumentCount
                } else {
                    ErrorCode::InvalidArgument
                },
                format!("Incorrect number of parameters for aggregate function {name}"),
            ));
        }
        let max = parameter(&params[0], name)?;
        if self.kind == BoundedKind::Sorted && max > MAX_ARRAY_SIZE {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Too large limit parameter for {name}, it should not exceed {MAX_ARRAY_SIZE}"
                ),
            ));
        }
        let seed = match params.get(1) {
            Some(param) => Some(parameter(param, name)?),
            None => None,
        };
        super::bind_skipping_nulls(args, |types| {
            let ty = types[0].remove_low_cardinality_recursive();
            Ok((
                DataType::Array(Box::new(ty.clone()).into()),
                Arc::new(BoundedKernel {
                    kind: self.kind,
                    max,
                    seed,
                    ty,
                    collation,
                }),
            ))
        })
    }

    fn merges_in_any_order_with_params(
        &self,
        _: &[AggregateParam],
        _: &[DataType],
        _: Collation,
    ) -> bool {
        self.kind == BoundedKind::Sorted
    }
}

#[derive(Debug)]
struct BoundedKernel {
    kind: BoundedKind,
    max: u64,
    seed: Option<u64>,
    ty: DataType,
    collation: Collation,
}

impl AggregateKernel for BoundedKernel {
    fn dense_group_aggregate(&self) -> Option<Box<dyn GroupAggregate>> {
        if self.kind != BoundedKind::Sorted
            || !matches!(
                self.ty,
                DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
            )
        {
            return None;
        }
        Some(Box::new(SortedUnsignedGroups {
            heaps: Vec::new(),
            max: self.max as usize,
            slots: 0,
        }))
    }

    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        static NEXT_SEED: AtomicU64 = AtomicU64::new(1);
        let seed = self
            .seed
            .unwrap_or_else(|| NEXT_SEED.fetch_add(0x9e37_79b9, Ordering::Relaxed));
        Box::new(BoundedAcc {
            kind: self.kind,
            max: self.max,
            ty: self.ty.clone(),
            collation: self.collation,
            values: Vec::new(),
            total: 0,
            rng: Pcg32 {
                state: seed.wrapping_add(1),
                increment: 0,
            },
        })
    }
}

/** Keep the smallest unsigned arguments per group, including duplicate values. */
struct SortedUnsignedGroups {
    heaps: Vec<BinaryHeap<u64>>,
    max: usize,
    slots: usize,
}

impl SortedUnsignedGroups {
    fn add(&mut self, group: usize, value: u64) {
        let heap = &mut self.heaps[group];
        if heap.len() < self.max {
            let before = heap.capacity();
            heap.push(value);
            self.slots += heap.capacity() - before;
        } else if let Some(mut top) = heap.peek_mut()
            && value < *top
        {
            *top = value;
        }
    }
}

impl GroupAggregate for SortedUnsignedGroups {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn groups(&self) -> usize {
        self.heaps.len()
    }

    fn add_groups(&mut self, count: usize) {
        self.heaps
            .resize_with(self.heaps.len() + count, BinaryHeap::new);
    }

    fn step_groups_block(
        &mut self,
        ids: &[u32],
        args: &[coordinator_columns::Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let input = &args[0];
        if let Some((buffer, selection)) = input.buffer()
            && let coordinator_columns::ColumnView::UInt64(values) = buffer.view().values
        {
            if let Some(values) = selection.contiguous(values) {
                let mut cutoff = None;
                for (groups, values) in ids.chunks(1024).zip(values.chunks(1024)) {
                    // Once every heap is full, its largest retained value can only
                    // decrease. A value above all the heap roots cannot enter any group.
                    if cutoff.is_none() && self.heaps.len() <= groups.len() / 16 {
                        cutoff = self.heaps.iter().try_fold(0u64, |bound, heap| {
                            if heap.len() == self.max {
                                heap.peek().map(|&top| bound.max(top))
                            } else {
                                None
                            }
                        });
                    }
                    if let Some(bound) = cutoff {
                        for (&group, &value) in groups.iter().zip(values) {
                            if value < bound {
                                self.add(group as usize, value);
                            }
                        }
                    } else {
                        for (&group, &value) in groups.iter().zip(values) {
                            self.add(group as usize, value);
                        }
                    }
                }
                return Ok(());
            }
            for (row, &group) in ids.iter().enumerate() {
                self.add(group as usize, values[selection.source_row(row)]);
            }
        } else {
            for (row, &group) in ids.iter().enumerate() {
                self.add(
                    group as usize,
                    input.as_u64(row).expect("unsigned collection input"),
                );
            }
        }
        Ok(())
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<Self>()
            .ok_or_else(|| Error::internal("sorted array group state types differ"))?;
        for &(source, dest) in pairs {
            for &value in &other.heaps[source as usize] {
                self.add(dest as usize, value);
            }
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        let values = self.heaps[group].clone().into_sorted_vec();
        Ok(Value::Array(
            values.into_iter().map(Value::UInt64).collect(),
        ))
    }

    fn heap_bytes(&self) -> usize {
        self.heaps.capacity() * size_of::<BinaryHeap<u64>>() + self.slots * size_of::<u64>()
    }
}

struct BoundedAcc {
    kind: BoundedKind,
    max: u64,
    ty: DataType,
    collation: Collation,
    values: Vec<Value>,
    total: u64,
    rng: Pcg32,
}

impl BoundedAcc {
    fn less(&self, left: &Value, right: &Value) -> bool {
        compare_values(&self.ty, left, right, NullOrder::Greatest, self.collation).is_lt()
    }

    fn insert_sample(&mut self, value: &Value) {
        self.total = self.total.wrapping_add(1);
        if self.values.len() < self.max as usize {
            self.values.push(value.clone());
        } else {
            let at = self.rng.random_fast(self.total);
            if at < self.max {
                self.values[at as usize] = value.clone();
            }
        }
    }

    fn heap_push(&mut self, value: &Value) {
        self.values.push(value.clone());
        let mut child = self.values.len() - 1;
        while child > 0 {
            let parent = (child - 1) / 2;
            if !self.less(&self.values[parent], &self.values[child]) {
                break;
            }
            self.values.swap(child, parent);
            child = parent;
        }
    }

    fn heap_replace_top(&mut self, value: &Value) {
        self.values[0] = value.clone();
        let mut parent = 0;
        loop {
            let left = parent * 2 + 1;
            if left >= self.values.len() {
                break;
            }
            let right = left + 1;
            let child = if right < self.values.len()
                && self.less(&self.values[left], &self.values[right])
            {
                right
            } else {
                left
            };
            if !self.less(&self.values[parent], &self.values[child]) {
                break;
            }
            self.values.swap(parent, child);
            parent = child;
        }
    }

    fn add(&mut self, value: &Value) {
        match self.kind {
            BoundedKind::Last => {
                self.total = self.total.wrapping_add(1);
                if self.values.len() < self.max as usize {
                    self.values.push(value.clone());
                } else {
                    self.values[(self.total - 1) as usize % self.max as usize] = value.clone();
                }
            }
            BoundedKind::Sample => self.insert_sample(value),
            BoundedKind::Sorted => {
                if self.values.len() < self.max as usize {
                    self.heap_push(value);
                } else if self.less(value, &self.values[0]) {
                    self.heap_replace_top(value);
                }
            }
        }
    }

    fn merge(&mut self, other: &Self) {
        if other.values.is_empty() {
            return;
        }
        match self.kind {
            BoundedKind::Last => {
                let new_size = (self.values.len() + other.values.len()).min(self.max as usize);
                self.values.resize(new_size, self.ty.default_value());
                for value in &other.values {
                    self.values[self.total as usize % self.max as usize] = value.clone();
                    self.total = self.total.wrapping_add(1);
                }
                self.total = self
                    .total
                    .wrapping_add(other.total.wrapping_sub(other.values.len() as u64));
            }
            BoundedKind::Sample if other.total <= self.max => {
                for value in &other.values {
                    self.insert_sample(value);
                }
            }
            BoundedKind::Sample if self.total <= self.max => {
                let from = std::mem::take(&mut self.values);
                self.values.clone_from(&other.values);
                self.total = other.total;
                for value in from {
                    self.insert_sample(&value);
                }
            }
            BoundedKind::Sample => {
                for index in 1..self.values.len() {
                    let at = self.rng.random_fast(index as u64 + 1) as usize;
                    self.values.swap(index, at);
                }
                self.total = self.total.saturating_add(other.total);
                if self.total == 0 {
                    return;
                }
                for index in 0..self.max as usize {
                    let at = self.rng.random_fast(self.total);
                    if at < other.total {
                        self.values[index] = other.values[index].clone();
                    }
                }
            }
            BoundedKind::Sorted => {
                for value in &other.values {
                    self.add(value);
                }
            }
        }
    }
}

impl AggregateAccumulator for BoundedAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if !args[0].is_null() {
            self.add(&args[0]);
        }
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        if self.kind == BoundedKind::Sorted {
            // Native finalization sorts the retained heap itself; later window peer groups
            // continue from that sorted state rather than from its previous heap layout.
            self.values.sort_unstable_by(|left, right| {
                compare_values(&self.ty, left, right, NullOrder::Greatest, self.collation)
            });
        }
        Ok(Value::Array(self.values.clone().into_boxed_slice()))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        write_var_uint(self.values.len() as u64, out);
        for value in &self.values {
            write_value(&self.ty, value, out)?;
        }
        if self.kind != BoundedKind::Sorted {
            out.extend_from_slice(&self.total.to_le_bytes());
        }
        if self.kind == BoundedKind::Sample {
            write_string(
                format!(
                    "{} {} {}",
                    Pcg32::MULTIPLIER,
                    self.rng.increment,
                    self.rng.state
                )
                .as_bytes(),
                out,
            );
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let size = read_var_uint(input)?;
        if size > self.max {
            return Err(Error::new(
                ErrorCode::TooLargeArraySize,
                "Too large array size in bounded collection state",
            ));
        }
        let mut other = BoundedAcc {
            kind: self.kind,
            max: self.max,
            ty: self.ty.clone(),
            collation: self.collation,
            values: Vec::with_capacity(size.min(input.len() as u64) as usize),
            total: 0,
            rng: Pcg32::default(),
        };
        for _ in 0..size {
            other.values.push(read_value(&self.ty, input)?);
        }
        if self.kind != BoundedKind::Sorted {
            other.total = u64::from_le_bytes(read_array(input)?);
            if other.values.len() as u64 != other.total.min(self.max) {
                return Err(super::state::corrupt(
                    "bounded collection element count does not match its total",
                ));
            }
        }
        if self.kind == BoundedKind::Sample {
            let rng = std::str::from_utf8(read_string(input)?)
                .map_err(|_| super::state::corrupt("non-text sampler random state"))?;
            let mut words = rng.split(' ');
            let multiplier = words.next().and_then(|word| word.parse::<u64>().ok());
            let increment = words.next().and_then(|word| word.parse::<u64>().ok());
            let state = words.next().and_then(|word| word.parse::<u64>().ok());
            if multiplier != Some(Pcg32::MULTIPLIER)
                || increment != Some(0)
                || words.next().is_some()
            {
                return Err(super::state::corrupt("malformed sampler random state"));
            }
            other.rng = Pcg32 {
                state: state
                    .ok_or_else(|| super::state::corrupt("missing sampler random state"))?,
                increment: 0,
            };
        }
        self.merge(&other);
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        values_heap(&self.values, self.values.capacity())
    }
}

#[cfg(test)]
mod tests {
    use crate::FunctionRegistry;
    use crate::testing::Ctx;
    use coordinator_types::{AggregateParam, Collation, DataType, Value};

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02X}")).collect()
    }

    #[test]
    fn bounded_collection_matches_reference_values_and_states() {
        let registry = FunctionRegistry::builtins();
        let mut ctx = Ctx::default();
        for (name, expected, state) in [
            (
                "groupArraySample",
                Value::Array(Box::new([
                    Value::UInt64(3),
                    Value::UInt64(1),
                    Value::UInt64(5),
                ])),
                "0303000000000000000100000000000000050000000000000006000000000000002A363336343133363232333834363739333030352030203135363839383937383634353736343931383135",
            ),
            (
                "groupArraySorted",
                Value::Array(Box::new([
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::UInt64(1),
                ])),
                "03010000",
            ),
        ] {
            let params: &[AggregateParam] = if name == "groupArraySample" {
                &[AggregateParam::UInt(3), AggregateParam::UInt(42)]
            } else {
                &[AggregateParam::UInt(3)]
            };
            let function = registry.resolve_aggregate(name, 1).unwrap();
            let ty = if name == "groupArraySample" {
                DataType::UInt64
            } else {
                DataType::UInt8
            };
            let bound = function
                .bind_with_params(name, params, &[ty], Collation::Binary)
                .unwrap();
            let count = if name == "groupArraySample" { 6 } else { 8 };
            let input = |number| {
                Value::UInt64(if name == "groupArraySample" {
                    number
                } else {
                    number % 5
                })
            };
            let mut acc = bound.kernel.new_accumulator();
            for number in 0..count {
                acc.step(&[input(number)], &mut ctx).unwrap();
            }
            assert_eq!(acc.finalize(&mut ctx).unwrap(), expected, "{name}");
            let mut acc = bound.kernel.new_accumulator();
            for number in 0..count {
                acc.step(&[input(number)], &mut ctx).unwrap();
            }
            let mut bytes = Vec::new();
            acc.write_state(&mut bytes).unwrap();
            assert_eq!(hex(&bytes), state, "{name}");
        }
    }

    #[test]
    fn bounded_collections_match_repeated_native_finalization() {
        let registry = FunctionRegistry::builtins();
        let mut ctx = Ctx::default();
        for (name, params, second) in [
            (
                "groupArraySample",
                vec![AggregateParam::UInt(2), AggregateParam::UInt(42)],
                vec![Value::UInt64(3), Value::UInt64(2)],
            ),
            (
                "groupArraySorted",
                vec![AggregateParam::UInt(2)],
                vec![Value::UInt64(0), Value::UInt64(2)],
            ),
        ] {
            let bound = registry
                .resolve_aggregate(name, 1)
                .unwrap()
                .bind_with_params(name, &params, &[DataType::UInt64], Collation::Binary)
                .unwrap();
            let mut acc = bound.kernel.new_accumulator();
            for number in [0, 2] {
                acc.step(&[Value::UInt64(number)], &mut ctx).unwrap();
            }
            assert_eq!(
                acc.finalize(&mut ctx).unwrap(),
                Value::Array(vec![Value::UInt64(0), Value::UInt64(2)].into()),
                "{name} first peer group"
            );
            for number in [1, 3] {
                acc.step(&[Value::UInt64(number)], &mut ctx).unwrap();
            }
            assert_eq!(
                acc.finalize(&mut ctx).unwrap(),
                Value::Array(second.into()),
                "{name} cumulative peer group"
            );
        }
    }

    #[test]
    fn group_array_last_retains_the_ring_and_its_total() {
        let registry = FunctionRegistry::builtins();
        let bound = registry
            .resolve_aggregate("groupArrayLast", 1)
            .unwrap()
            .bind_with_params(
                "groupArrayLast",
                &[AggregateParam::UInt(3)],
                &[DataType::UInt64],
                Collation::Binary,
            )
            .unwrap();
        let mut acc = bound.kernel.new_accumulator();
        let mut ctx = Ctx::default();
        for number in 0..6 {
            acc.step(&[Value::UInt64(number)], &mut ctx).unwrap();
        }
        let mut bytes = Vec::new();
        acc.write_state(&mut bytes).unwrap();
        assert_eq!(
            hex(&bytes),
            "030300000000000000040000000000000005000000000000000600000000000000"
        );
        assert_eq!(
            acc.finalize(&mut ctx).unwrap(),
            Value::Array(Box::new([
                Value::UInt64(3),
                Value::UInt64(4),
                Value::UInt64(5),
            ]))
        );
    }

    #[test]
    fn insert_at_and_intersection_cover_sparse_and_empty_inputs() {
        let registry = FunctionRegistry::builtins();
        let function = registry.resolve_aggregate("groupArrayInsertAt", 2).unwrap();
        let bound = function
            .bind_with_params(
                "groupArrayInsertAt",
                &[AggregateParam::String("-".into()), AggregateParam::UInt(5)],
                &[DataType::String, DataType::UInt32],
                Collation::Binary,
            )
            .unwrap();
        let mut acc = bound.kernel.new_accumulator();
        let mut ctx = Ctx::default();
        for (text, position) in [("0", 0), ("1", 2), ("ignored", 8)] {
            acc.step(&[Value::string(text), Value::UInt64(position)], &mut ctx)
                .unwrap();
        }
        assert_eq!(
            acc.finalize(&mut ctx).unwrap(),
            Value::Array(
                ["0", "-", "1", "-", "-"]
                    .into_iter()
                    .map(Value::string)
                    .collect()
            )
        );

        let function = registry
            .resolve_aggregate("groupArrayIntersect", 1)
            .unwrap();
        let bound = function
            .bind(
                "groupArrayIntersect",
                &[DataType::Array(DataType::Int64.into())],
                Collation::Binary,
            )
            .unwrap();
        let mut acc = bound.kernel.new_accumulator();
        for values in [vec![3, 1, 2, 2], vec![2, 3, 4], vec![3, 2, 5]] {
            let values = Value::Array(values.into_iter().map(Value::Int64).collect());
            acc.step(&[values], &mut ctx).unwrap();
        }
        let Value::Array(values) = acc.finalize(&mut ctx).unwrap() else {
            panic!("array expected")
        };
        let mut values: Vec<i64> = values
            .into_iter()
            .map(|value| value.as_i64().unwrap())
            .collect();
        values.sort_unstable();
        assert_eq!(values, [2, 3]);
    }

    #[test]
    fn insert_at_handles_wide_and_nullable_positions() {
        use coordinator_types::{ErrorCode, U256};

        let registry = FunctionRegistry::builtins();
        let function = registry.resolve_aggregate("groupArrayInsertAt", 2).unwrap();
        let mut ctx = Ctx::default();

        // UInt128 positions must map to their actual index rather than collapsing to 0.
        let bound = function
            .bind_with_params(
                "groupArrayInsertAt",
                &[AggregateParam::String("-".into())],
                &[DataType::String, DataType::UInt128],
                Collation::Binary,
            )
            .unwrap();
        let mut acc = bound.kernel.new_accumulator();
        acc.step(&[Value::string("two"), Value::from_u128(2)], &mut ctx)
            .unwrap();
        assert_eq!(
            acc.finalize(&mut ctx).unwrap(),
            Value::Array(["-", "-", "two"].into_iter().map(Value::string).collect())
        );

        // UInt128 / UInt256 positions above u64::MAX must error without resize instead of writing index 0.
        let mut acc = bound.kernel.new_accumulator();
        let err = acc
            .step(
                &[
                    Value::string("huge"),
                    Value::from_u128(u128::from(u64::MAX) + 1),
                ],
                &mut ctx,
            )
            .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::TooLargeArraySize);

        let bound_u256_resized = function
            .bind_with_params(
                "groupArrayInsertAt",
                &[AggregateParam::String("-".into()), AggregateParam::UInt(3)],
                &[DataType::String, DataType::UInt256],
                Collation::Binary,
            )
            .unwrap();
        let mut acc = bound_u256_resized.kernel.new_accumulator();
        acc.step(
            &[
                Value::string("first"),
                Value::UInt256(Box::new(U256([1, 0, 0, 0]))),
            ],
            &mut ctx,
        )
        .unwrap();
        acc.step(
            &[
                Value::string("ignored"),
                Value::UInt256(Box::new(U256([0, 1, 0, 0]))),
            ],
            &mut ctx,
        )
        .unwrap();
        assert_eq!(
            acc.finalize(&mut ctx).unwrap(),
            Value::Array(["-", "first", "-"].into_iter().map(Value::string).collect())
        );

        // Nullable and LowCardinality unsigned position columns must bind and skip NULL rows.
        let bound_nullable = function
            .bind_with_params(
                "groupArrayInsertAt",
                &[AggregateParam::String("-".into()), AggregateParam::UInt(3)],
                &[DataType::String, DataType::UInt32.make_nullable()],
                Collation::Binary,
            )
            .unwrap();
        let mut acc = bound_nullable.kernel.new_accumulator();
        acc.step(&[Value::string("skip"), Value::Null], &mut ctx)
            .unwrap();
        acc.step(&[Value::string("ok"), Value::UInt64(2)], &mut ctx)
            .unwrap();
        assert_eq!(
            acc.finalize(&mut ctx).unwrap(),
            Value::Array(["-", "-", "ok"].into_iter().map(Value::string).collect())
        );

        assert!(
            function
                .bind_with_params(
                    "groupArrayInsertAt",
                    &[],
                    &[
                        DataType::String,
                        DataType::LowCardinality(DataType::UInt32.into()),
                    ],
                    Collation::Binary,
                )
                .is_ok()
        );
    }
}
