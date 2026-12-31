/*! Approximate distinct-count sketches with mergeable native states. */

use std::collections::HashSet;
use std::sync::Arc;

use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, FnContext,
};
use coordinator_types::{AggregateParam, Collation, DataType, Result, Value};

use super::state::{read_array, read_var_uint, write_var_uint};
use super::theta::{self, Theta};
use super::uniq_bias;
use crate::registry::{Arity, FunctionRegistry};
use crate::scalar::cityhash::{city_hash64, hash128to64};
use crate::scalar::hash::{
    city_integer_hash, int_hash64, is_integer_input, native_bytes, sip_hash64,
};

/** Whether a single-argument `uniq*` key uses the native scalar numeric hash path. */
fn is_numeric_uniq_key(ty: &DataType) -> bool {
    is_integer_input(ty) || matches!(ty, DataType::IPv4 | DataType::IPv6 | DataType::Uuid)
}

pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_aggregate("uniq", Arity::AtLeast(1), Arc::new(UniqAgg::Uniq));
    reg.add_aggregate(
        "uniqCombined",
        Arity::AtLeast(1),
        Arc::new(UniqAgg::Combined),
    );
    reg.add_aggregate(
        "uniqCombined64",
        Arity::AtLeast(1),
        Arc::new(UniqAgg::Combined64),
    );
    reg.add_aggregate("uniqHLL12", Arity::AtLeast(1), Arc::new(UniqAgg::Hll12));
    reg.add_aggregate("uniqTheta", Arity::AtLeast(1), Arc::new(UniqAgg::Theta));
    reg.add_aggregate("uniqUpTo", Arity::AtLeast(1), Arc::new(UniqUpTo));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UniqAgg {
    Uniq,
    Combined,
    Combined64,
    Hll12,
    Theta,
}

fn combined(kind: UniqAgg) -> bool {
    matches!(kind, UniqAgg::Combined | UniqAgg::Combined64)
}

impl AggregateFunction for UniqAgg {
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
        let precision = match (self, params) {
            (UniqAgg::Combined | UniqAgg::Combined64, []) => 17,
            (UniqAgg::Combined | UniqAgg::Combined64, [AggregateParam::UInt(n)])
                if (12..=20).contains(n) =>
            {
                *n as u8
            }
            (UniqAgg::Combined | UniqAgg::Combined64, [_]) => {
                return Err(coordinator_types::Error::new(
                    coordinator_types::ErrorCode::ArgumentOutOfBound,
                    "uniqCombined precision must be between 12 and 20",
                ));
            }
            (UniqAgg::Combined | UniqAgg::Combined64, _) => {
                return Err(coordinator_types::Error::new(
                    coordinator_types::ErrorCode::WrongArgumentCount,
                    "uniqCombined takes zero or one parameter",
                ));
            }
            (UniqAgg::Hll12, []) => 12,
            (_, []) => 17,
            _ => {
                return Err(coordinator_types::Error::new(
                    coordinator_types::ErrorCode::InvalidArgument,
                    "this aggregate does not take parameters",
                ));
            }
        };
        let kind = *self;
        if combined(kind) {
            super::bind_skipping_nulls(args, |types| {
                Ok((
                    DataType::UInt64,
                    Arc::new(UniqKernel {
                        kind,
                        precision,
                        types: types.to_vec(),
                    }),
                ))
            })
        } else {
            Ok(BoundAggregate {
                return_type: DataType::UInt64,
                kernel: Arc::new(UniqKernel {
                    kind,
                    precision,
                    types: args.to_vec(),
                }),
            })
        }
    }

    fn is_duplicate_insensitive(&self) -> bool {
        true
    }

    fn merges_in_any_order_with_params(
        &self,
        _: &[AggregateParam],
        _: &[DataType],
        _: Collation,
    ) -> bool {
        true
    }
}

#[derive(Debug)]
struct UniqKernel {
    kind: UniqAgg,
    precision: u8,
    types: Vec<DataType>,
}

impl AggregateKernel for UniqKernel {
    fn can_skip_group(&self) -> bool {
        true
    }

    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(UniqAcc {
            kind: self.kind,
            types: self.types.clone(),
            uniques: matches!(self.kind, UniqAgg::Uniq).then(UniquesSet::default),
            small: Vec::new(),
            medium: HashSet::new(),
            hll: Hll::new(
                self.precision,
                combined(self.kind),
                self.kind == UniqAgg::Combined64,
            ),
            theta: matches!(self.kind, UniqAgg::Theta).then(Theta::default),
        })
    }
}

struct UniqAcc {
    kind: UniqAgg,
    types: Vec<DataType>,
    uniques: Option<UniquesSet>,
    small: Vec<u64>,
    medium: HashSet<u64>,
    hll: Hll,
    theta: Option<Theta>,
}

impl UniqAcc {
    fn key(&self, args: &[Value]) -> Result<u64> {
        let mut hash = 0;
        for (index, (ty, value)) in self.types.iter().zip(args).enumerate() {
            let base = ty.base();
            let current = match self.kind {
                UniqAgg::Theta if args.len() == 1 => theta::hash64(&native_bytes(base, value)?),
                UniqAgg::Combined | UniqAgg::Combined64
                    if args.len() == 1 && is_numeric_uniq_key(base) =>
                {
                    city_integer_hash(base, value)
                }
                UniqAgg::Uniq | UniqAgg::Hll12 if args.len() == 1 && is_numeric_uniq_key(base) => {
                    match value {
                        Value::Float64(x) => x.to_bits(),
                        Value::Int64(n) => *n as u64,
                        Value::UInt64(n) => *n,
                        Value::Int128(limbs) | Value::UInt128(limbs) => limbs[0] ^ limbs[1],
                        Value::Int256(n) => {
                            let limbs = n.0;
                            limbs[0] ^ limbs[1] ^ limbs[2] ^ limbs[3]
                        }
                        Value::UInt256(n) => {
                            let limbs = n.0;
                            limbs[0] ^ limbs[1] ^ limbs[2] ^ limbs[3]
                        }
                        _ => city_hash64(&native_bytes(base, value)?),
                    }
                }
                _ => city_hash64(&native_bytes(base, value)?),
            };
            if index == 0 {
                hash = current;
            } else {
                hash = hash128to64(std::num::Wrapping(current), std::num::Wrapping(hash)).0;
            }
        }
        Ok(hash)
    }

    fn column_key(&self, column: &coordinator_columns::Column, row: usize) -> Option<u64> {
        if self.types.len() != 1 {
            return None;
        }
        let ty = self.types[0].base();
        if matches!(ty, DataType::String | DataType::FixedString(_)) {
            let bytes = column.as_bytes(row)?;
            return Some(if self.kind == UniqAgg::Theta {
                theta::hash64(bytes)
            } else {
                city_hash64(bytes)
            });
        }
        if self.kind == UniqAgg::Theta {
            return None;
        }
        match ty {
            DataType::BFloat16 => None,
            DataType::Float16 => {
                let value = column.as_f64(row)?;
                Some(if matches!(self.kind, UniqAgg::Uniq | UniqAgg::Hll12) {
                    value.to_bits()
                } else {
                    int_hash64(coordinator_types::f16_from_f64(value) as u64)
                })
            }
            DataType::Float32 => {
                let value = column.as_f64(row)?;
                Some(if matches!(self.kind, UniqAgg::Uniq | UniqAgg::Hll12) {
                    value.to_bits()
                } else {
                    int_hash64((value as f32).to_bits() as u64)
                })
            }
            DataType::Float64 => {
                let value = column.as_f64(row)?;
                Some(if matches!(self.kind, UniqAgg::Uniq | UniqAgg::Hll12) {
                    value.to_bits()
                } else {
                    int_hash64(value.to_bits())
                })
            }
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Enum8(_)
            | DataType::Enum16(_)
            | DataType::Date32
            | DataType::DateTime64(..)
            | DataType::Time
            | DataType::Time64(_)
            | DataType::Interval(_)
            | DataType::Decimal { .. } => {
                let value = column.as_i64(row)? as u64;
                Some(if matches!(self.kind, UniqAgg::Uniq | UniqAgg::Hll12) {
                    value
                } else {
                    int_hash64(value)
                })
            }
            DataType::Bool
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date
            | DataType::DateTime(_)
            | DataType::IPv4 => {
                let value = column.as_u64(row)?;
                Some(if matches!(self.kind, UniqAgg::Uniq | UniqAgg::Hll12) {
                    value
                } else {
                    int_hash64(value)
                })
            }
            _ => None,
        }
    }

    /** Whether small/medium hash containers store 64-bit hashes rather than 32-bit hashes. */
    fn is_wide(&self) -> bool {
        self.kind == UniqAgg::Combined64
            || self.kind == UniqAgg::Hll12
            || (self.kind == UniqAgg::Combined
                && (self.types.len() > 1
                    || self.types.first().is_some_and(|ty| {
                        let base = ty.base();
                        matches!(base, DataType::IPv6) || !is_numeric_uniq_key(base)
                    })))
    }

    fn insert(&mut self, key: u64) {
        match self.kind {
            UniqAgg::Uniq => {
                if let Some(uniques) = self.uniques.as_mut() {
                    uniques.insert(key, self.types.len() == 1);
                }
            }
            UniqAgg::Combined | UniqAgg::Combined64 => {
                let wide = self.is_wide();
                let key = if wide { key } else { u64::from(key as u32) };
                if !self.hll.registers.is_empty() {
                    self.hll.insert(key);
                } else if !self.medium.is_empty() {
                    let limit = if wide {
                        1 << (self.hll.precision - 5)
                    } else {
                        1 << (self.hll.precision - 4)
                    };
                    if self.medium.len() < limit {
                        self.medium.insert(key);
                    } else {
                        for value in self.medium.drain() {
                            self.hll.insert(value);
                        }
                        self.hll.insert(key);
                    }
                } else if !self.small.contains(&key) {
                    if self.small.len() < 16 {
                        self.small.push(key);
                    } else {
                        self.medium.extend(self.small.drain(..));
                        self.medium.insert(key);
                    }
                }
            }
            UniqAgg::Hll12 => {
                if self.hll.registers.is_empty() {
                    if !self.small.contains(&key) {
                        if self.small.len() < 16 {
                            self.small.push(key);
                        } else {
                            for value in self.small.drain(..) {
                                self.hll.insert(value);
                            }
                            self.hll.insert(key);
                        }
                    }
                } else {
                    self.hll.insert(key);
                }
            }
            UniqAgg::Theta => {
                if let Some(theta) = self.theta.as_mut() {
                    theta.insert(key);
                }
            }
        }
    }

    fn write(&self, out: &mut Vec<u8>) -> Result<()> {
        match self.kind {
            UniqAgg::Uniq => {
                let uniques = self.uniques.as_ref().ok_or_else(|| {
                    coordinator_types::Error::internal("uniq state missing uniques table")
                })?;
                uniques.write(out);
            }
            UniqAgg::Combined | UniqAgg::Combined64 | UniqAgg::Hll12 => {
                let wide = self.is_wide();
                if !self.hll.registers.is_empty() {
                    out.push(if combined(self.kind) { 3 } else { 1 });
                    self.hll.write(out);
                } else if combined(self.kind) && !self.medium.is_empty() {
                    out.push(2);
                    write_var_uint(self.medium.len() as u64, out);
                    for value in &self.medium {
                        if wide {
                            out.extend_from_slice(&value.to_le_bytes());
                        } else {
                            out.extend_from_slice(&(*value as u32).to_le_bytes());
                        }
                    }
                } else {
                    out.push(u8::from(combined(self.kind)));
                    write_var_uint(self.small.len() as u64, out);
                    for value in &self.small {
                        if wide {
                            out.extend_from_slice(&value.to_le_bytes());
                        } else {
                            out.extend_from_slice(&(*value as u32).to_le_bytes());
                        }
                    }
                }
            }
            UniqAgg::Theta => {
                let theta = self.theta.as_ref().ok_or_else(|| {
                    coordinator_types::Error::internal("uniq state missing theta sketch")
                })?;
                theta.write(out);
            }
        }
        Ok(())
    }

    fn read(&mut self, input: &mut &[u8]) -> Result<()> {
        match self.kind {
            UniqAgg::Uniq => self
                .uniques
                .as_mut()
                .ok_or_else(|| {
                    coordinator_types::Error::internal("uniq state missing uniques table")
                })?
                .read(input),
            UniqAgg::Combined | UniqAgg::Combined64 | UniqAgg::Hll12 => {
                let mode = read_array::<1>(input)?[0];
                let wide = self.is_wide();
                if mode == 0 || (mode == 1 && combined(self.kind)) {
                    if combined(self.kind) != (mode == 1) {
                        return Err(super::state::corrupt(
                            "wrong small-set state for this aggregate",
                        ));
                    }
                    let count = read_var_uint(input)?;
                    if count > 16 {
                        return Err(super::state::corrupt(
                            "too many values in a small cardinality state",
                        ));
                    }
                    for _ in 0..count {
                        self.insert(if wide {
                            u64::from_le_bytes(read_array(input)?)
                        } else {
                            u64::from(u32::from_le_bytes(read_array(input)?))
                        });
                    }
                    Ok(())
                } else if mode == 2 && combined(self.kind) {
                    let count = read_var_uint(input)?;
                    if count > 1_048_576 {
                        return Err(super::state::corrupt(
                            "too many values in a medium cardinality state",
                        ));
                    }
                    for _ in 0..count {
                        self.insert(if wide {
                            u64::from_le_bytes(read_array(input)?)
                        } else {
                            u64::from(u32::from_le_bytes(read_array(input)?))
                        });
                    }
                    Ok(())
                } else if mode == 3 || mode == 1 {
                    let mut other = Hll::new(
                        self.hll.precision,
                        combined(self.kind),
                        self.kind == UniqAgg::Combined64,
                    );
                    other.read(input)?;
                    for value in self.small.drain(..) {
                        self.hll.insert(value);
                    }
                    for value in self.medium.drain() {
                        self.hll.insert(value);
                    }
                    self.hll.merge(&other);
                    Ok(())
                } else {
                    Err(super::state::corrupt(
                        "unknown cardinality sketch container",
                    ))
                }
            }
            UniqAgg::Theta => self
                .theta
                .as_mut()
                .ok_or_else(|| {
                    coordinator_types::Error::internal("uniq state missing theta sketch")
                })?
                .read(input),
        }
    }
}

impl AggregateAccumulator for UniqAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if args.iter().any(Value::is_null) {
            return Ok(());
        }
        let key = self.key(args)?;
        self.insert(key);
        Ok(())
    }

    fn step_block(
        &mut self,
        args: &[coordinator_columns::Column],
        ctx: &mut dyn FnContext,
    ) -> Result<()> {
        let rows = args.first().map_or(0, coordinator_columns::Column::len);
        let mut values = vec![Value::Null; args.len()];
        for row in 0..rows {
            if args.len() == 1
                && !args[0].is_null(row)
                && let Some(key) = self.column_key(&args[0], row)
            {
                self.insert(key);
                continue;
            }
            for (value, column) in values.iter_mut().zip(args) {
                *value = column.value(row)?;
            }
            self.step(&values, ctx)?;
        }
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::UInt64(match self.kind {
            UniqAgg::Uniq => self.uniques.as_mut().map_or(0, |u| u.size()),
            UniqAgg::Combined | UniqAgg::Combined64 if !self.hll.registers.is_empty() => {
                self.hll.size()
            }
            UniqAgg::Combined | UniqAgg::Combined64 => {
                (self.small.len() + self.medium.len()) as u64
            }
            UniqAgg::Hll12 if !self.hll.registers.is_empty() => self.hll.size(),
            UniqAgg::Hll12 => self.small.len() as u64,
            UniqAgg::Theta => self.theta.as_mut().map_or(0, |t| t.size()),
        }))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        self.write(out)
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        self.read(input)
    }

    fn heap_bytes(&self) -> usize {
        self.small.capacity() * 8
            + self.medium.capacity() * 8
            + self.uniques.as_ref().map_or(0, |set| set.buffer_size() * 4)
            + self.hll.registers.capacity()
            + self.hll.ranks.capacity() * size_of::<u32>()
            + self.theta.as_ref().map_or(0, Theta::heap_bytes)
            + self.types.capacity() * size_of::<coordinator_types::DataType>()
    }
}

#[derive(Debug)]
struct UniqUpTo;

impl AggregateFunction for UniqUpTo {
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
        if params.len() > 1 {
            return Err(coordinator_types::Error::new(
                coordinator_types::ErrorCode::WrongArgumentCount,
                format!("Aggregate function {name} requires one parameter or less"),
            ));
        }
        let threshold = match params.first() {
            None => 5,
            Some(AggregateParam::UInt(value)) => *value,
            Some(AggregateParam::Int(value)) if *value >= 0 => *value as u64,
            Some(AggregateParam::Float(value)) if *value >= 0.0 => *value as u64,
            _ => 101,
        };
        if threshold > 100 {
            return Err(coordinator_types::Error::new(
                coordinator_types::ErrorCode::ArgumentOutOfBound,
                format!("Too large parameter for aggregate function {name}. Maximum: 100"),
            ));
        }
        super::bind_skipping_nulls(args, |types| {
            Ok((
                DataType::UInt64,
                Arc::new(UniqUpToKernel {
                    threshold: threshold as u8,
                    types: types.to_vec(),
                }),
            ))
        })
    }

    fn is_duplicate_insensitive(&self) -> bool {
        true
    }

    fn merges_in_any_order_with_params(
        &self,
        _: &[AggregateParam],
        _: &[DataType],
        _: Collation,
    ) -> bool {
        true
    }
}

#[derive(Debug)]
struct UniqUpToKernel {
    threshold: u8,
    types: Vec<DataType>,
}

impl AggregateKernel for UniqUpToKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(UniqUpToAcc {
            threshold: self.threshold,
            types: self.types.clone(),
            values: Vec::new(),
            overflow: false,
        })
    }
}

struct UniqUpToAcc {
    threshold: u8,
    types: Vec<DataType>,
    values: Vec<u64>,
    overflow: bool,
}

impl UniqUpToAcc {
    fn key(&self, args: &[Value]) -> Result<(u64, u8)> {
        if self.types.len() == 1 {
            let ty = self.types[0].base();
            let value = &args[0];
            match ty {
                DataType::Bool | DataType::Int8 | DataType::UInt8 => {
                    let raw = value
                        .as_u64()
                        .unwrap_or_else(|| value.as_i64().unwrap_or_default() as u64);
                    // Zero-extend to the 1-byte wire width so local keys match `merge_state`.
                    return Ok((u64::from(raw as u8), 1));
                }
                DataType::Int16 | DataType::UInt16 | DataType::Date => {
                    let raw = value
                        .as_u64()
                        .unwrap_or_else(|| value.as_i64().unwrap_or_default() as u64);
                    return Ok((u64::from(raw as u16), 2));
                }
                DataType::Int32 | DataType::UInt32 | DataType::Date32 | DataType::DateTime(_) => {
                    let raw = value
                        .as_u64()
                        .unwrap_or_else(|| value.as_i64().unwrap_or_default() as u64);
                    return Ok((u64::from(raw as u32), 4));
                }
                DataType::Float16 => {
                    let bits = coordinator_types::f16_from_f64(value.as_f64().unwrap_or_default());
                    return Ok((u64::from(bits), 2));
                }
                DataType::Float32 => {
                    let number = value.as_f64().unwrap_or_default() as f32;
                    return Ok((u64::from(number.to_bits()), 4));
                }
                DataType::Int64 | DataType::UInt64 | DataType::DateTime64(..) => {
                    return Ok((
                        value
                            .as_u64()
                            .unwrap_or_else(|| value.as_i64().unwrap_or_default() as u64),
                        8,
                    ));
                }
                DataType::Float64 => {
                    return Ok((value.as_f64().unwrap_or_default().to_bits(), 8));
                }
                DataType::String | DataType::FixedString(_) => {
                    return Ok((city_hash64(&native_bytes(ty, value)?), 8));
                }
                DataType::Int128
                | DataType::UInt128
                | DataType::Int256
                | DataType::UInt256
                | DataType::Uuid => {
                    return Ok((sip_hash64(&native_bytes(ty, value)?), 8));
                }
                _ => {}
            }
        }
        let mut hash = 0;
        for (index, (ty, value)) in self.types.iter().zip(args).enumerate() {
            let base = ty.base();
            let current = if args.len() == 1 && is_numeric_uniq_key(base) {
                city_integer_hash(base, value)
            } else {
                city_hash64(&native_bytes(base, value)?)
            };
            hash = if index == 0 {
                current
            } else {
                hash128to64(std::num::Wrapping(current), std::num::Wrapping(hash)).0
            };
        }
        Ok((hash, 8))
    }

    fn width(&self) -> u8 {
        if self.types.len() != 1 {
            return 8;
        }
        match self.types[0].base() {
            DataType::Bool | DataType::Int8 | DataType::UInt8 => 1,
            DataType::Int16 | DataType::UInt16 | DataType::Float16 | DataType::Date => 2,
            DataType::Int32
            | DataType::UInt32
            | DataType::Float32
            | DataType::Date32
            | DataType::DateTime(_) => 4,
            _ => 8,
        }
    }

    fn insert(&mut self, key: u64) {
        if self.overflow || self.values.contains(&key) {
            return;
        }
        if self.values.len() < self.threshold as usize {
            self.values.push(key);
        } else {
            self.overflow = true;
            self.values.clear();
        }
    }

    fn merge(&mut self, other: &Self) {
        if self.overflow {
            return;
        }
        if other.overflow {
            self.overflow = true;
            self.values.clear();
            return;
        }
        for value in &other.values {
            self.insert(*value);
        }
    }
}

impl AggregateAccumulator for UniqUpToAcc {
    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if args.iter().any(Value::is_null) {
            return Ok(());
        }
        let (key, _) = self.key(args)?;
        self.insert(key);
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        Ok(Value::UInt64(if self.overflow {
            u64::from(self.threshold) + 1
        } else {
            self.values.len() as u64
        }))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        out.push(if self.overflow {
            self.threshold + 1
        } else {
            self.values.len() as u8
        });
        if !self.overflow {
            let width = self.width();
            for value in &self.values {
                match width {
                    1 => out.push(*value as u8),
                    2 => out.extend_from_slice(&(*value as u16).to_le_bytes()),
                    4 => out.extend_from_slice(&(*value as u32).to_le_bytes()),
                    _ => out.extend_from_slice(&value.to_le_bytes()),
                }
            }
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let count = read_array::<1>(input)?[0];
        let mut other = UniqUpToAcc {
            threshold: self.threshold,
            types: self.types.clone(),
            values: Vec::new(),
            overflow: count > self.threshold,
        };
        if !other.overflow {
            let width = self.width();
            for _ in 0..count {
                other.values.push(match width {
                    1 => u64::from(read_array::<1>(input)?[0]),
                    2 => u64::from(u16::from_le_bytes(read_array(input)?)),
                    4 => u64::from(u32::from_le_bytes(read_array(input)?)),
                    _ => u64::from_le_bytes(read_array(input)?),
                });
            }
        }
        self.merge(&other);
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        self.values.capacity() * size_of::<u64>() + self.types.capacity() * size_of::<DataType>()
    }
}

struct UniquesSet {
    buf: Vec<u32>,
    size: u32,
    skip_degree: u8,
    has_zero: bool,
}

impl Default for UniquesSet {
    fn default() -> Self {
        Self {
            buf: vec![0; 16],
            size: 0,
            skip_degree: 0,
            has_zero: false,
        }
    }
}

impl UniquesSet {
    fn buffer_size(&self) -> usize {
        self.buf.len()
    }

    fn place(&self, hash: u32) -> usize {
        ((hash >> 15) & (self.buf.len() as u32 - 1)) as usize
    }

    fn good(&self, hash: u32) -> bool {
        hash == ((hash >> self.skip_degree) << self.skip_degree)
    }

    fn insert_impl(&mut self, hash: u32) {
        if hash == 0 {
            if !self.has_zero {
                self.has_zero = true;
                self.size += 1;
            }
            return;
        }
        let mut at = self.place(hash);
        while self.buf[at] != 0 && self.buf[at] != hash {
            at = (at + 1) & (self.buf.len() - 1);
        }
        if self.buf[at] == 0 {
            self.buf[at] = hash;
            self.size += 1;
        }
    }

    fn insert(&mut self, key: u64, hash_value: bool) {
        let hash = if hash_value {
            int_hash64(key) as u32
        } else {
            key as u32
        };
        if self.good(hash) {
            self.insert_impl(hash);
            self.shrink();
        }
    }

    fn shrink(&mut self) {
        if self.size * 2 <= self.buf.len() as u32 {
            return;
        }
        if self.size > 65_536 {
            while self.size > 65_536 {
                self.skip_degree += 1;
                for i in 0..self.buf.len() {
                    if self.buf[i] != 0 && !self.good(self.buf[i]) {
                        self.buf[i] = 0;
                        self.size -= 1;
                    }
                }
                self.rehash();
            }
        } else {
            self.buf.resize(self.buf.len() * 2, 0);
            self.rehash();
        }
    }

    fn rehash(&mut self) {
        let old = std::mem::take(&mut self.buf);
        let had_zero = self.has_zero;
        self.buf = vec![0; old.len()];
        self.size = 0;
        self.has_zero = false;
        if had_zero {
            self.insert_impl(0);
        }
        for hash in old.into_iter().filter(|hash| *hash != 0) {
            self.insert_impl(hash);
        }
    }

    fn merge(&mut self, other: &UniquesSet) {
        if other.skip_degree > self.skip_degree {
            self.skip_degree = other.skip_degree;
            let degree = self.skip_degree;
            for hash in &mut self.buf {
                let good = *hash == ((*hash >> degree) << degree);
                if *hash != 0 && !good {
                    *hash = 0;
                    self.size -= 1;
                }
            }
            self.rehash();
        }
        if other.has_zero {
            self.insert_impl(0);
        }
        for hash in other.buf.iter().copied().filter(|hash| *hash != 0) {
            if self.good(hash) {
                self.insert_impl(hash);
                self.shrink();
            }
        }
    }

    fn size(&self) -> u64 {
        if self.skip_degree == 0 {
            return self.size as u64;
        }
        let mut result = (self.size as u64) << self.skip_degree;
        result +=
            crc32c::crc32c(&self.size.to_le_bytes()) as u64 & ((1u64 << self.skip_degree) - 1);
        let space = 1u64 << 32;
        result = result.min(space - 1);
        (space as f64 * ((space as f64).ln() - ((space - result) as f64).ln())) as u64
    }

    fn write(&self, out: &mut Vec<u8>) {
        out.push(self.skip_degree);
        write_var_uint(self.size as u64, out);
        if self.has_zero {
            out.extend_from_slice(&0u32.to_le_bytes());
        }
        for hash in self.buf.iter().copied().filter(|hash| *hash != 0) {
            out.extend_from_slice(&hash.to_le_bytes());
        }
    }

    fn read(&mut self, input: &mut &[u8]) -> Result<()> {
        let mut other = UniquesSet {
            skip_degree: read_array::<1>(input)?[0],
            ..UniquesSet::default()
        };
        if other.skip_degree > 16 {
            return Err(super::state::corrupt("invalid UniquesHashSet skip degree"));
        }
        let count = read_var_uint(input)?;
        for _ in 0..count {
            other.insert_impl(u32::from_le_bytes(read_array(input)?));
            other.shrink();
        }
        self.merge(&other);
        Ok(())
    }
}

struct Hll {
    precision: u8,
    raw: bool,
    wide: bool,
    registers: Vec<u8>,
    ranks: Vec<u32>,
    zeros: u32,
}

impl Hll {
    fn new(precision: u8, raw: bool, wide: bool) -> Self {
        Self {
            precision,
            raw,
            wide,
            registers: Vec::new(),
            ranks: Vec::new(),
            zeros: 1 << precision,
        }
    }

    fn buckets(&self) -> usize {
        1 << self.precision
    }

    fn rank_width(&self) -> usize {
        if self.wide { 6 } else { 5 }
    }

    fn hash_bits(&self) -> u8 {
        if self.wide { 64 } else { 32 }
    }

    fn rank(&self, bucket: usize) -> u8 {
        let width = self.rank_width();
        let at = bucket * width;
        let mut bytes = [0; 8];
        let offset = at / 8;
        let count = (self.registers.len() - offset).min(8);
        bytes[..count].copy_from_slice(&self.registers[offset..offset + count]);
        ((u64::from_le_bytes(bytes) >> (at % 8)) & ((1 << width) - 1)) as u8
    }

    fn update(&mut self, bucket: usize, rank: u8) {
        let current = self.rank(bucket);
        if rank <= current {
            return;
        }
        self.zeros -= u32::from(current == 0);
        self.ranks[current as usize] -= 1;
        self.ranks[rank as usize] += 1;
        let width = self.rank_width();
        let at = bucket * width;
        let offset = at / 8;
        let mut bytes = [0; 8];
        let count = (self.registers.len() - offset).min(8);
        bytes[..count].copy_from_slice(&self.registers[offset..offset + count]);
        let packed = (u64::from_le_bytes(bytes) & !(((1 << width) - 1) << (at % 8)))
            | (u64::from(rank) << (at % 8));
        self.registers[offset..offset + count].copy_from_slice(&packed.to_le_bytes()[..count]);
    }

    fn prepare(&mut self) {
        if self.registers.is_empty() {
            self.registers = vec![0; self.buckets() * self.rank_width() / 8];
            self.ranks = vec![0; (self.hash_bits() - self.precision + 2) as usize];
            self.ranks[0] = self.zeros;
        }
    }

    fn insert(&mut self, key: u64) {
        self.prepare();
        let hash = if self.raw {
            if self.wide {
                key
            } else {
                u64::from(key as u32)
            }
        } else {
            u64::from(int_hash32(key))
        };
        let bucket = (hash & ((1 << self.precision) - 1)) as usize;
        let tail = hash >> self.precision;
        let max_rank = self.hash_bits() - self.precision + 1;
        let rank = if tail == 0 {
            max_rank
        } else {
            (tail.trailing_zeros() as u8 + 1).min(max_rank)
        };
        self.update(bucket, rank);
    }

    fn denominator(&self) -> f64 {
        self.ranks
            .iter()
            .rev()
            .fold(0.0, |value, count| value / 2.0 + f64::from(*count))
    }

    fn size(&self) -> u64 {
        let buckets = self.buckets();
        let alpha = if buckets == 2 {
            0.351
        } else if buckets == 4 {
            0.532
        } else if buckets == 8 {
            0.626
        } else if buckets == 16 {
            0.673
        } else if buckets == 32 {
            0.697
        } else if buckets == 64 {
            0.709
        } else {
            0.7213 / (1.0 + 1.079 / buckets as f64)
        };
        let raw = alpha * buckets as f64 * buckets as f64 / self.denominator();
        let estimate = if raw > (1u64 << 32) as f64 / 30.0 {
            raw
        } else if self.raw && self.precision == 17 {
            let corrected = if raw <= 5.0 * buckets as f64 {
                raw - uniq_bias::bias(raw)
            } else {
                raw
            };
            let linear = if self.zeros == 0 {
                corrected
            } else {
                buckets as f64 * ((buckets as f64).ln() - (self.zeros as f64).ln())
            };
            if linear < uniq_bias::THRESHOLD {
                linear
            } else {
                corrected
            }
        } else if self.zeros != 0 && raw <= 2.5 * buckets as f64 {
            buckets as f64 * ((buckets as f64).ln() - (self.zeros as f64).ln())
        } else {
            raw
        };
        (estimate + 0.5) as u64
    }

    fn merge(&mut self, other: &Hll) {
        self.prepare();
        for bucket in 0..self.buckets() {
            self.update(bucket, other.rank(bucket));
        }
    }

    fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.registers);
        for count in &self.ranks {
            out.extend_from_slice(&count.to_le_bytes());
        }
        if self.buckets() < 256 {
            out.push(self.zeros as u8);
        } else if self.buckets() < 65_536 {
            out.extend_from_slice(&(self.zeros as u16).to_le_bytes());
        } else {
            out.extend_from_slice(&self.zeros.to_le_bytes());
        }
    }

    fn read(&mut self, input: &mut &[u8]) -> Result<()> {
        let mut other = Hll::new(self.precision, self.raw, self.wide);
        other.prepare();
        other.registers = read_string_fixed(input, other.registers.len())?.to_vec();
        for count in &mut other.ranks {
            *count = u32::from_le_bytes(read_array(input)?);
        }
        other.zeros = if self.buckets() < 256 {
            u32::from(read_array::<1>(input)?[0])
        } else if self.buckets() < 65_536 {
            u32::from(u16::from_le_bytes(read_array(input)?))
        } else {
            u32::from_le_bytes(read_array(input)?)
        };
        if other.zeros > other.buckets() as u32 {
            return Err(super::state::corrupt("invalid HyperLogLog zero count"));
        }
        let max_rank = self.hash_bits() - self.precision + 1;
        for bucket in 0..other.buckets() {
            if other.rank(bucket) > max_rank {
                return Err(super::state::corrupt("invalid HyperLogLog register rank"));
            }
        }
        self.merge(&other);
        Ok(())
    }
}

fn read_string_fixed<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    if input.len() < len {
        return Err(super::state::corrupt("short HyperLogLog state"));
    }
    let (bytes, rest) = input.split_at(len);
    *input = rest;
    Ok(bytes)
}

fn int_hash32(mut key: u64) -> u32 {
    key = (!key).wrapping_add(key << 18);
    key ^= key.rotate_right(31);
    key = key.wrapping_mul(21);
    key ^= key.rotate_right(11);
    key = key.wrapping_add(key << 6);
    key ^= key.rotate_right(22);
    key as u32
}

#[cfg(test)]
mod tests {
    use coordinator_types::{AggregateParam, Collation, DataType, Value};

    use crate::testing::aggregate;

    #[test]
    fn sketches_are_exact_for_small_cardinalities() {
        let rows: Vec<Vec<Value>> = (0..100).map(|n| vec![Value::UInt64(n % 10)]).collect();
        for name in ["uniq", "uniqCombined", "uniqHLL12", "uniqTheta"] {
            assert_eq!(
                aggregate(name, &["UInt64"], &rows).unwrap().0,
                Value::UInt64(10),
                "{name}"
            );
        }
    }

    #[test]
    fn only_the_selected_sketch_allocates_its_state() {
        let registry = crate::FunctionRegistry::builtins();
        let mut ctx = crate::testing::Ctx::default();
        for name in ["uniq", "uniqCombined", "uniqHLL12", "uniqTheta"] {
            let bound = registry
                .resolve_aggregate(name, 1)
                .unwrap()
                .bind(
                    name,
                    &[coordinator_types::DataType::UInt64],
                    coordinator_types::Collation::Binary,
                )
                .unwrap();
            let mut acc = bound.kernel.new_accumulator();
            acc.step(&[Value::UInt64(1)], &mut ctx).unwrap();
            let memory = acc.heap_bytes();
            if name == "uniqCombined" {
                assert_eq!(memory, 32 + size_of::<coordinator_types::DataType>());
            } else {
                assert!(memory > 0, "{name}");
            }
        }
    }

    #[test]
    fn merge_filters_hashes_when_the_skip_degree_grows() {
        let mut left = super::UniquesSet::default();
        left.insert_impl(3);
        let right = super::UniquesSet {
            skip_degree: 1,
            ..super::UniquesSet::default()
        };
        left.merge(&right);
        assert!(left.buf.iter().all(|hash| *hash == 0));
        assert_eq!(left.size, 0);
    }

    #[test]
    fn sketches_merge_partial_states() {
        let rows: Vec<Vec<Value>> = (0..100).map(|n| vec![Value::UInt64(n)]).collect();
        let registry = crate::FunctionRegistry::builtins();
        for name in ["uniq", "uniqCombined", "uniqHLL12", "uniqTheta"] {
            let function = registry.resolve_aggregate(name, 1).unwrap();
            let bound = function
                .bind(
                    name,
                    &[coordinator_types::DataType::UInt64],
                    coordinator_types::Collation::Binary,
                )
                .unwrap();
            let mut left = bound.kernel.new_accumulator();
            let mut right = bound.kernel.new_accumulator();
            let mut ctx = crate::testing::Ctx::default();
            for row in &rows[..50] {
                left.step(row, &mut ctx).unwrap();
            }
            for row in &rows[50..] {
                right.step(row, &mut ctx).unwrap();
            }
            let mut state = Vec::new();
            right.write_state(&mut state).unwrap();
            left.merge_state(&mut &state[..])
                .unwrap_or_else(|e| panic!("{name}: {}", e.message()));
            let expected = if name == "uniqHLL12" { 98 } else { 100 };
            assert_eq!(
                left.finalize(&mut ctx).unwrap(),
                Value::UInt64(expected),
                "{name}"
            );
        }
    }

    #[test]
    fn combined64_and_up_to_preserve_their_native_keys_and_thresholds() {
        let rows: Vec<Vec<Value>> = (0..10).map(|number| vec![Value::UInt64(number)]).collect();
        assert_eq!(
            crate::testing::aggregate("uniqCombined64", &["UInt64"], &rows)
                .unwrap()
                .0,
            Value::UInt64(10)
        );
        let registry = crate::FunctionRegistry::builtins();
        let bound = registry
            .resolve_aggregate("uniqUpTo", 1)
            .unwrap()
            .bind_with_params(
                "uniqUpTo",
                &[AggregateParam::UInt(4)],
                &[DataType::UInt64],
                Collation::Binary,
            )
            .unwrap();
        let mut acc = bound.kernel.new_accumulator();
        let mut ctx = crate::testing::Ctx::default();
        for row in &rows {
            acc.step(row, &mut ctx).unwrap();
        }
        let mut bytes = Vec::new();
        acc.write_state(&mut bytes).unwrap();
        assert_eq!(bytes, [5]);
        assert_eq!(acc.finalize(&mut ctx).unwrap(), Value::UInt64(5));
    }

    #[test]
    fn combined64_hll_uses_six_bit_registers_and_64_bit_ranks() {
        let mut hll = super::Hll::new(17, true, true);
        hll.insert(1);
        let mut state = Vec::new();
        hll.write(&mut state);
        assert_eq!(state.len(), 98_504);
    }

    #[test]
    fn multi_arg_uniq_combined_state_round_trips_and_hll_rejects_out_of_range_rank() {
        let registry = crate::FunctionRegistry::builtins();
        let bound = registry
            .resolve_aggregate("uniqCombined", 2)
            .unwrap()
            .bind(
                "uniqCombined",
                &[DataType::UInt64, DataType::UInt64],
                Collation::Binary,
            )
            .unwrap();
        let mut ctx = crate::testing::Ctx::default();
        let mut left = bound.kernel.new_accumulator();
        let mut right = bound.kernel.new_accumulator();
        for n in 0..25u64 {
            let row = [Value::UInt64(n), Value::UInt64(n + 100)];
            if n < 10 {
                left.step(&row, &mut ctx).unwrap();
            } else {
                right.step(&row, &mut ctx).unwrap();
            }
        }
        let mut state = Vec::new();
        right.write_state(&mut state).unwrap();
        left.merge_state(&mut &state[..]).unwrap();
        assert_eq!(left.finalize(&mut ctx).unwrap(), Value::UInt64(25));

        // Corrupt an HLL register to hold rank 31 (> max_rank = 16 for precision 17, 32-bit).
        let mut valid = super::Hll::new(17, true, false);
        valid.insert(1);
        let mut bytes = Vec::new();
        valid.write(&mut bytes);
        bytes[0] = 0x1F;
        let mut target = super::Hll::new(17, true, false);
        assert_eq!(
            target.read(&mut &bytes[..]).unwrap_err().error_code(),
            coordinator_types::ErrorCode::FormatError
        );
    }

    #[test]
    fn uniq_variants_count_wrapped_strings_arrays_and_geo_points_distinctly() {
        let nullable_strings = vec![
            vec![Value::string("alpha")],
            vec![Value::Null],
            vec![Value::string("beta")],
            vec![Value::string("gamma")],
            vec![Value::string("alpha")],
        ];
        for name in [
            "uniq",
            "uniqHLL12",
            "uniqCombined",
            "uniqCombined64",
            "uniqTheta",
            "uniqUpTo",
        ] {
            for ty in ["Nullable(String)", "LowCardinality(Nullable(String))"] {
                assert_eq!(
                    crate::testing::aggregate(name, &[ty], &nullable_strings)
                        .unwrap()
                        .0,
                    Value::UInt64(3),
                    "{name} on {ty}"
                );
            }
        }

        let arrays = vec![
            vec![Value::Array(Box::new([Value::Int64(1), Value::Int64(2)]))],
            vec![Value::Array(Box::new([Value::Int64(3), Value::Int64(4)]))],
            vec![Value::Array(Box::new([Value::Int64(5)]))],
            vec![Value::Array(Box::new([Value::Int64(1), Value::Int64(2)]))],
        ];
        let points = vec![
            vec![Value::Tuple(Box::new([
                Value::Float64(1.0),
                Value::Float64(2.0),
            ]))],
            vec![Value::Tuple(Box::new([
                Value::Float64(3.0),
                Value::Float64(4.0),
            ]))],
            vec![Value::Tuple(Box::new([
                Value::Float64(5.0),
                Value::Float64(6.0),
            ]))],
            vec![Value::Tuple(Box::new([
                Value::Float64(1.0),
                Value::Float64(2.0),
            ]))],
        ];
        for name in [
            "uniq",
            "uniqHLL12",
            "uniqCombined",
            "uniqCombined64",
            "uniqTheta",
            "uniqUpTo",
        ] {
            assert_eq!(
                crate::testing::aggregate(name, &["Array(Int64)"], &arrays)
                    .unwrap()
                    .0,
                Value::UInt64(3),
                "{name} on Array(Int64)"
            );
            assert_eq!(
                crate::testing::aggregate(name, &["Point"], &points)
                    .unwrap()
                    .0,
                Value::UInt64(3),
                "{name} on Point"
            );
        }
    }

    #[test]
    fn uniq_up_to_signed_narrow_integer_merge_deduplicates() {
        let registry = crate::FunctionRegistry::builtins();
        let func = registry.resolve_aggregate("uniqUpTo", 1).unwrap();
        for ty in [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Date32,
        ] {
            let bound = func
                .bind_with_params(
                    "uniqUpTo",
                    &[AggregateParam::UInt(5)],
                    std::slice::from_ref(&ty),
                    Collation::Binary,
                )
                .unwrap();
            let mut ctx = crate::testing::Ctx::default();
            let mut left = bound.kernel.new_accumulator();
            let mut right = bound.kernel.new_accumulator();
            left.step(&[Value::Int64(-1)], &mut ctx).unwrap();
            right.step(&[Value::Int64(-1)], &mut ctx).unwrap();
            right.step(&[Value::Int64(-2)], &mut ctx).unwrap();
            let mut state = Vec::new();
            right.write_state(&mut state).unwrap();
            left.merge_state(&mut &state[..]).unwrap();
            assert_eq!(
                left.finalize(&mut ctx).unwrap(),
                Value::UInt64(2),
                "uniqUpTo merge failed for signed type {ty}"
            );
        }
    }
}
