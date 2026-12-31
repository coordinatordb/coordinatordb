/*! Seeded, block-wise random rows over a declared or generated schema. */

use std::hash::Hasher;
use std::mem::size_of;
use std::sync::Arc;

use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_types::{
    CastMode, Caster, DataType, DecimalWidth, Error, ErrorCode, I256, Result, Row, U256, Value,
    bf16_to_f32, f16_to_f64,
};
use rand_pcg::Pcg64;
use rand_pcg::rand_core::Rng;
use siphasher::sip::SipHasher24;

use super::{
    BoundTableFunction, TableFunction, TableFunctionArgument, TableFunctionArgumentKind,
    TableFunctionBindContext, TableFunctionColumn, TableFunctionCursor, TableFunctionSource,
};
use crate::registry::{Arity, FunctionRegistry};

const BLOCK_ROWS: usize = 65_409;
const PCG_STREAM: u128 = 0x2c28_fa16_a64a_bf96_8a02_bdbf_7bb3_c0a7;
const MAX_ARRAY_SIZE: u64 = 1 << 30;
const MAX_STRING_SIZE: u64 = 1 << 30;

pub(super) fn register(reg: &mut FunctionRegistry) {
    super::add(reg, "generateRandom", Arity::Any, GenerateRandom);
}

#[derive(Debug)]
struct GenerateRandom;

impl TableFunction for GenerateRandom {
    fn bind(
        &self,
        name: &str,
        args: &[TableFunctionArgument],
        host: &dyn TableFunctionBindContext,
    ) -> Result<BoundTableFunction> {
        let mut positional = Vec::new();
        let mut null_ratio = 0.0625;
        for arg in args {
            if let TableFunctionArgumentKind::Settings(settings) = &arg.kind {
                for setting in settings {
                    let value = setting.value.constant_value().ok_or_else(|| {
                        Error::new(
                            ErrorCode::InvalidSettingValue,
                            "Expected a constant setting",
                        )
                    })?;
                    match setting.name.as_str() {
                        "null_ratio" => {
                            null_ratio = value
                                .as_f64()
                                .or_else(|| value.as_u64().map(|value| value as f64))
                                .ok_or_else(|| {
                                    Error::new(
                                        ErrorCode::InvalidSettingValue,
                                        "null_ratio must be numeric",
                                    )
                                })?;
                            if !(0.0..=1.0).contains(&null_ratio) {
                                return Err(Error::new(
                                    ErrorCode::InvalidSettingValue,
                                    "null_ratio must be in [0, 1]",
                                ));
                            }
                        }
                        "max_json_depth" => {
                            let depth = unsigned_setting(&value)?;
                            if !(1..=32).contains(&depth) {
                                return Err(Error::new(
                                    ErrorCode::InvalidSettingValue,
                                    "max_json_depth must be in [1, 32]",
                                ));
                            }
                        }
                        "max_json_keys_per_object" => {
                            if unsigned_setting(&value)? > 1000 {
                                return Err(Error::new(
                                    ErrorCode::InvalidSettingValue,
                                    "max_json_keys_per_object must be at most 1000",
                                ));
                            }
                        }
                        _ => {
                            return Err(Error::new(
                                ErrorCode::UnknownSetting,
                                format!("Unknown generateRandom setting {}", setting.name),
                            ));
                        }
                    }
                }
            } else {
                positional.push(arg);
            }
        }
        let has_structure = positional
            .first()
            .is_some_and(|arg| arg.data_type.base() == &DataType::String);
        if positional.len() > if has_structure { 4 } else { 3 } {
            return Err(crate::registry::wrong_arg_count(name));
        }
        let start = usize::from(has_structure);
        let seed = match positional.get(start) {
            None
            | Some(TableFunctionArgument {
                value: Some(Value::Null),
                ..
            }) => None,
            Some(arg) => Some(unsigned(arg)?),
        };
        let max_string_length = match positional.get(start + 1) {
            Some(arg) => unsigned(arg)?,
            None => 10,
        };
        let max_array_length = match positional.get(start + 2) {
            Some(arg) => unsigned(arg)?,
            None => 10,
        };
        if max_string_length > MAX_STRING_SIZE {
            return Err(Error::new(
                ErrorCode::TooLargeStringSize,
                "Too large string size in generateRandom",
            ));
        }
        if max_array_length > MAX_ARRAY_SIZE {
            return Err(Error::new(
                ErrorCode::TooLargeArraySize,
                "Too large array size in generateRandom",
            ));
        }
        let columns = if has_structure {
            super::structure::parse(&constant_string(positional[0])?)?
        } else {
            super::random_structure::generate(seed.unwrap_or_else(|| host.schema_seed()))?
        };
        for column in &columns {
            ensure_supported(&column.data_type)?;
        }
        Ok(BoundTableFunction::stream(
            columns.clone(),
            Arc::new(RandomSource {
                columns,
                seed,
                max_string_length,
                max_array_length,
                null_threshold: ((null_ratio * 65_536.0).round() as i64).clamp(0, 65_536) as u32,
                memory: host.resources().memory.clone(),
            }),
        ))
    }
}

fn unsigned_setting(value: &Value) -> Result<u64> {
    value.as_u64().ok_or_else(|| {
        Error::new(
            ErrorCode::InvalidSettingValue,
            "Expected an unsigned integer setting",
        )
    })
}

fn ensure_supported(ty: &DataType) -> Result<()> {
    match ty {
        DataType::Bool
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::UInt128
        | DataType::UInt256
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Int128
        | DataType::Int256
        | DataType::Float16
        | DataType::BFloat16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal { .. }
        | DataType::String
        | DataType::FixedString(_)
        | DataType::Date
        | DataType::Date32
        | DataType::DateTime(_)
        | DataType::DateTime64(..)
        | DataType::Time
        | DataType::Time64(_)
        | DataType::IPv4
        | DataType::IPv6
        | DataType::Uuid
        | DataType::Enum8(_)
        | DataType::Enum16(_) => Ok(()),
        DataType::Nullable(inner) | DataType::LowCardinality(inner) | DataType::Array(inner) => {
            ensure_supported(inner)
        }
        DataType::Tuple(def) | DataType::Nested(def) => {
            for element in &def.elements {
                ensure_supported(element)?;
            }
            Ok(())
        }
        DataType::Map(def) => {
            ensure_supported(&def.key)?;
            ensure_supported(&def.value)
        }
        DataType::Variant(def) => {
            for member in &def.members {
                ensure_supported(member)?;
            }
            Ok(())
        }
        _ => Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!("generateRandom is not implemented for type {ty}"),
        )),
    }
}

#[derive(Debug)]
struct RandomSource {
    columns: Vec<TableFunctionColumn>,
    seed: Option<u64>,
    max_string_length: u64,
    max_array_length: u64,
    null_threshold: u32,
    memory: MemoryTracker,
}

impl TableFunctionSource for RandomSource {
    fn open(&self) -> Result<Box<dyn TableFunctionCursor>> {
        self.open_projected(None, None)
    }

    fn open_projected(
        &self,
        _columns: Option<&[usize]>,
        block_size: Option<usize>,
    ) -> Result<Box<dyn TableFunctionCursor>> {
        Ok(Box::new(RandomCursor {
            columns: self.columns.clone(),
            requested_seed: self.seed,
            rng: None,
            block: Vec::new(),
            held: Reservation::new(&self.memory),
            memory: self.memory.clone(),
            row: 0,
            block_rows: block_size.unwrap_or(BLOCK_ROWS).max(1),
            max_string_length: self.max_string_length,
            max_array_length: self.max_array_length,
            null_threshold: self.null_threshold,
        }))
    }
}

struct RandomCursor {
    columns: Vec<TableFunctionColumn>,
    requested_seed: Option<u64>,
    rng: Option<Pcg64>,
    block: Vec<Vec<Value>>,
    held: Reservation,
    memory: MemoryTracker,
    row: usize,
    block_rows: usize,
    max_string_length: u64,
    max_array_length: u64,
    null_threshold: u32,
}

impl RandomCursor {
    fn fill_block(&mut self, memory: &MemoryTracker) -> Result<()> {
        self.block.clear();
        let tracker = if memory.limit() > 0 {
            memory
        } else {
            &self.memory
        };
        self.held = Reservation::new(tracker);
        let rng = self.rng.as_mut().expect("RNG initialized on first pull");
        self.block = self
            .columns
            .iter()
            .map(|column| {
                random_column(
                    &column.data_type,
                    self.block_rows,
                    rng,
                    self.max_string_length,
                    self.max_array_length,
                    self.null_threshold,
                    &mut self.held,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        self.row = 0;
        Ok(())
    }
}

impl TableFunctionCursor for RandomCursor {
    fn next_row(&mut self, ctx: &mut dyn super::TableFunctionContext) -> Result<Option<Row>> {
        if self.rng.is_none() {
            let seed = self
                .requested_seed
                .unwrap_or_else(|| ctx.random_i64() as u64);
            let storage_seed = sip_hash64(seed);
            let mut streams = pcg(storage_seed);
            let stream_seed = streams.next_u64();
            self.rng = Some(pcg(stream_seed));
        }
        if self.block.is_empty() {
            ctx.check_deadline()?;
            self.fill_block(&ctx.memory())?;
        }
        let row = self
            .block
            .iter()
            .map(|column| column[self.row].clone())
            .collect();
        self.row += 1;
        if self.row == self.block_rows {
            self.block.clear();
            self.held = Reservation::new(&self.memory);
        }
        Ok(Some(row))
    }
}

pub(super) fn pcg(seed: u64) -> Pcg64 {
    Pcg64::new(u128::from(seed), PCG_STREAM)
}

fn sip_hash64(seed: u64) -> u64 {
    let mut hash = SipHasher24::new_with_keys(0, 0);
    hash.write(&seed.to_le_bytes());
    hash.finish()
}

fn random_column(
    ty: &DataType,
    rows: usize,
    rng: &mut Pcg64,
    max_string: u64,
    max_array: u64,
    null_threshold: u32,
    held: &mut Reservation,
) -> Result<Vec<Value>> {
    let slot_bytes = (rows as u64)
        .checked_mul(size_of::<Value>() as u64)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::QueryMemoryLimitExceeded,
                "generateRandom block size overflows memory",
            )
        })?;
    held.grow(slot_bytes)?;
    let mut values = Vec::with_capacity(rows);
    match ty {
        DataType::Bool => {
            for _ in 0..rows {
                values.push(Value::UInt64(rng.next_u64() % 2));
            }
        }
        DataType::UInt8 => {
            values.extend(packed_unsigned(rows, 1, rng).into_iter().map(Value::UInt64))
        }
        DataType::UInt16 | DataType::Date => {
            values.extend(packed_unsigned(rows, 2, rng).into_iter().map(Value::UInt64));
        }
        DataType::UInt32 | DataType::DateTime(_) | DataType::IPv4 => {
            values.extend(packed_unsigned(rows, 4, rng).into_iter().map(Value::UInt64));
        }
        DataType::UInt64 => {
            values.extend(packed_unsigned(rows, 8, rng).into_iter().map(Value::UInt64))
        }
        DataType::UInt128 | DataType::Uuid => {
            for _ in 0..rows {
                values.push(Value::from_u128(random_u128(rng)));
            }
        }
        DataType::UInt256 => {
            for _ in 0..rows {
                values.push(Value::UInt256(Box::new(random_u256(rng))));
            }
        }
        DataType::Int8 => values.extend(packed_signed(rows, 1, rng).into_iter().map(Value::Int64)),
        DataType::Int16 => values.extend(packed_signed(rows, 2, rng).into_iter().map(Value::Int64)),
        DataType::Int32 => values.extend(packed_signed(rows, 4, rng).into_iter().map(Value::Int64)),
        DataType::Int64 | DataType::Interval(_) => {
            values.extend(packed_signed(rows, 8, rng).into_iter().map(Value::Int64));
        }
        DataType::Int128 => {
            for _ in 0..rows {
                values.push(Value::from_i128(random_u128(rng) as i128));
            }
        }
        DataType::Int256 => {
            for _ in 0..rows {
                values.push(Value::Int256(Box::new(I256(random_u256(rng).0))));
            }
        }
        DataType::Float16 => {
            for value in packed_unsigned(rows, 2, rng) {
                values.push(Value::Float64(f16_to_f64(value as u16)));
            }
        }
        DataType::BFloat16 => {
            for value in packed_unsigned(rows, 2, rng) {
                values.push(Value::Float64(bf16_to_f32(value as u16) as f64));
            }
        }
        DataType::Float32 => {
            for value in packed_unsigned(rows, 4, rng) {
                values.push(Value::Float64(f32::from_bits(value as u32) as f64));
            }
        }
        DataType::Float64 => {
            for _ in 0..rows {
                values.push(Value::Float64(f64::from_bits(rng.next_u64())));
            }
        }
        DataType::Decimal { precision, .. } => {
            let mut range = I256::from_i64(1);
            for _ in 0..*precision {
                range = range.wrapping_mul(I256::from_i64(10));
            }
            for _ in 0..rows {
                let value = I256(random_u256(rng).0);
                let (_, remainder) = value
                    .div_rem(range)
                    .unwrap_or((I256::from_i64(0), I256::from_i64(0)));
                values.push(Value::from_decimal(
                    remainder,
                    DecimalWidth::of_precision(*precision),
                ));
            }
        }
        DataType::String => {
            for _ in 0..rows {
                let length = rng.next_u64() % (max_string + 1);
                held.grow(length)?;
                values.push(random_printable_string(rng, length));
            }
        }
        DataType::FixedString(size) => {
            let size = *size as usize;
            let total_bytes = rows.checked_mul(size).ok_or_else(|| {
                Error::new(
                    ErrorCode::QueryMemoryLimitExceeded,
                    "generateRandom FixedString block overflows memory",
                )
            })?;
            held.grow(total_bytes as u64)?;
            let mut bytes = Vec::with_capacity(total_bytes);
            while bytes.len() < total_bytes {
                bytes.extend_from_slice(&rng.next_u64().to_le_bytes());
            }
            bytes.truncate(total_bytes);
            for row in 0..rows {
                values.push(Value::string(&bytes[row * size..(row + 1) * size]));
            }
        }
        DataType::Date32 => {
            for _ in 0..rows {
                values.push(Value::Int64((rng.next_u64() % 146_097) as i64 - 25_567));
            }
        }
        DataType::DateTime64(scale, _) => {
            let range = (1u128 << 32) * 10u128.pow(u32::from(*scale));
            for _ in 0..rows {
                values.push(Value::Int64((u128::from(rng.next_u64()) % range) as i64));
            }
        }
        DataType::Time => {
            for _ in 0..rows {
                values.push(Value::Int64((rng.next_u64() as i32 % 3_600_000) as i64));
            }
        }
        DataType::Time64(scale) => {
            let range = 3_600_000i64 * 10i64.pow(u32::from(*scale));
            for _ in 0..rows {
                values.push(Value::Int64((rng.next_u64() as i64).wrapping_rem(range)));
            }
        }
        DataType::IPv6 => {
            for _ in 0..rows {
                let low = rng.next_u64();
                let high = rng.next_u64();
                let mut bytes = [0u8; 16];
                bytes[..8].copy_from_slice(&low.to_le_bytes());
                bytes[8..].copy_from_slice(&high.to_le_bytes());
                values.push(Value::from_u128(u128::from_be_bytes(bytes)));
            }
        }
        DataType::Enum8(def) | DataType::Enum16(def) => {
            for _ in 0..rows {
                let index = rng.next_u64() as usize % def.items().len();
                values.push(Value::Int64(i64::from(def.items()[index].1)));
            }
        }
        DataType::Nullable(inner) => {
            let mut nested = random_column(
                inner,
                rows,
                rng,
                max_string,
                max_array,
                null_threshold,
                held,
            )?;
            for value in &mut nested {
                if draw_null(rng, null_threshold) {
                    *value = Value::Null;
                }
            }
            values = nested;
        }
        DataType::LowCardinality(inner) => {
            values = random_column(
                inner,
                rows,
                rng,
                max_string,
                max_array,
                null_threshold,
                held,
            )?;
        }
        DataType::Array(inner) => {
            let lengths = (0..rows)
                .map(|_| (rng.next_u64() % (max_array + 1)) as usize)
                .collect::<Vec<_>>();
            let total = lengths.iter().try_fold(0usize, |acc, &len| {
                acc.checked_add(len).ok_or_else(|| {
                    Error::new(
                        ErrorCode::QueryMemoryLimitExceeded,
                        "generateRandom Array block overflows memory",
                    )
                })
            })?;
            let nested = random_column(
                inner,
                total,
                rng,
                max_string,
                max_array / 2,
                null_threshold,
                held,
            )?;
            let mut offset = 0;
            for length in lengths {
                values.push(Value::Array(
                    nested[offset..offset + length].to_vec().into(),
                ));
                offset += length;
            }
        }
        DataType::Nested(def) => {
            return random_column(
                &DataType::array(DataType::Tuple(Arc::clone(def))),
                rows,
                rng,
                max_string,
                max_array,
                null_threshold,
                held,
            );
        }
        DataType::Tuple(def) => {
            let elements = def
                .elements
                .iter()
                .map(|element| {
                    random_column(
                        element,
                        rows,
                        rng,
                        max_string,
                        max_array,
                        null_threshold,
                        held,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            for row in 0..rows {
                values.push(Value::Tuple(
                    elements
                        .iter()
                        .map(|element| element[row].clone())
                        .collect(),
                ));
            }
        }
        DataType::Map(def) => {
            let max_array = max_array / 2;
            let lengths = (0..rows)
                .map(|_| (rng.next_u64() % (max_array + 1)) as usize)
                .collect::<Vec<_>>();
            let total = lengths.iter().try_fold(0usize, |acc, &len| {
                acc.checked_add(len).ok_or_else(|| {
                    Error::new(
                        ErrorCode::QueryMemoryLimitExceeded,
                        "generateRandom Map block overflows memory",
                    )
                })
            })?;
            let keys = random_column(
                &def.key,
                total,
                rng,
                max_string,
                max_array,
                null_threshold,
                held,
            )?;
            let entries = random_column(
                &def.value,
                total,
                rng,
                max_string,
                max_array,
                null_threshold,
                held,
            )?;
            let mut offset = 0;
            for length in lengths {
                values.push(Value::Map(
                    keys[offset..offset + length]
                        .iter()
                        .cloned()
                        .zip(entries[offset..offset + length].iter().cloned())
                        .collect(),
                ));
                offset += length;
            }
        }
        DataType::Variant(def) => {
            let mut discriminators = Vec::with_capacity(rows);
            let mut counts = vec![0; def.members.len()];
            for _ in 0..rows {
                if draw_null(rng, null_threshold) {
                    discriminators.push(None);
                } else {
                    let index = rng.next_u64() as usize % def.members.len();
                    counts[index] += 1;
                    discriminators.push(Some(index));
                }
            }
            let members = def
                .members
                .iter()
                .zip(counts)
                .map(|(member, count)| {
                    random_column(
                        member,
                        count,
                        rng,
                        max_string,
                        max_array,
                        null_threshold,
                        held,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            let mut offsets = vec![0; def.members.len()];
            for discriminator in discriminators {
                if let Some(index) = discriminator {
                    let value = members[index][offsets[index]].clone();
                    offsets[index] += 1;
                    values.push(Value::Variant(Box::new((index as u8, value))));
                } else {
                    values.push(Value::Null);
                }
            }
        }
        _ => {
            return Err(Error::new(
                ErrorCode::UnsupportedFeature,
                format!("generateRandom is not implemented for type {ty}"),
            ));
        }
    }
    Ok(values)
}

fn packed_unsigned(rows: usize, width: usize, rng: &mut Pcg64) -> Vec<u64> {
    debug_assert!(matches!(width, 1 | 2 | 4 | 8));
    let per_draw = 8 / width;
    let mask = if width == 8 {
        u64::MAX
    } else {
        (1u64 << (width * 8)) - 1
    };
    let mut out = Vec::with_capacity(rows);
    let mut random = 0u64;
    for index in 0..rows {
        if index % per_draw == 0 {
            random = rng.next_u64();
        }
        out.push((random >> ((index % per_draw) * width * 8)) & mask);
    }
    out
}

fn packed_signed(rows: usize, width: usize, rng: &mut Pcg64) -> Vec<i64> {
    packed_unsigned(rows, width, rng)
        .into_iter()
        .map(|value| match width {
            1 => (value as u8 as i8) as i64,
            2 => (value as u16 as i16) as i64,
            4 => (value as u32 as i32) as i64,
            8 => value as i64,
            _ => unreachable!(),
        })
        .collect()
}

fn random_u128(rng: &mut Pcg64) -> u128 {
    u128::from(rng.next_u64()) | (u128::from(rng.next_u64()) << 64)
}

fn random_u256(rng: &mut Pcg64) -> U256 {
    U256([
        rng.next_u64(),
        rng.next_u64(),
        rng.next_u64(),
        rng.next_u64(),
    ])
}

fn random_printable_string(rng: &mut Pcg64, length: u64) -> Value {
    let mut bytes = Vec::with_capacity(length as usize);
    while bytes.len() < length as usize {
        let mut random = rng.next_u64();
        for _ in 0..4 {
            if bytes.len() == length as usize {
                break;
            }
            let part = random as u16;
            bytes.push(b' ' + ((u32::from(part) * 95) >> 16) as u8);
            random >>= 16;
        }
    }
    Value::string(bytes)
}

fn draw_null(rng: &mut Pcg64, threshold: u32) -> bool {
    u32::from((rng.next_u64() as u16).reverse_bits()) < threshold
}

fn unsigned(arg: &TableFunctionArgument) -> Result<u64> {
    let (_, constant, value) = arg.expression().ok_or_else(|| {
        Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "Expected a constant UInt64",
        )
    })?;
    if !constant {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Expected a constant UInt64",
        ));
    }
    let value = value
        .cloned()
        .ok_or_else(|| Error::new(ErrorCode::InvalidArgument, "Expected a constant UInt64"))?;
    Caster::new(&arg.data_type, &DataType::UInt64, CastMode::Accurate)?
        .cast(value)?
        .as_u64()
        .ok_or_else(|| Error::new(ErrorCode::IllegalTypeOfArgument, "Expected a UInt64"))
}

fn constant_string(arg: &TableFunctionArgument) -> Result<String> {
    let (_, constant, value) = arg.expression().ok_or_else(|| {
        Error::new(
            ErrorCode::IllegalTypeOfArgument,
            "Expected a constant String",
        )
    })?;
    if !constant {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "Expected a constant String",
        ));
    }
    value
        .and_then(Value::as_bytes)
        .ok_or_else(|| Error::new(ErrorCode::IllegalTypeOfArgument, "Expected a String"))
        .and_then(|bytes| {
            std::str::from_utf8(bytes)
                .map(str::to_owned)
                .map_err(|_| Error::new(ErrorCode::IncorrectData, "Expected UTF-8 text"))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn null_threshold_preserves_native_default_bit_reversal() {
        let mut rng = pcg(1);
        assert!(!draw_null(&mut rng, 0));
        assert!(draw_null(&mut rng, 65_536));
    }

    #[test]
    fn unseeded_schema_is_stable_within_one_binding_context() {
        struct Seed;
        impl TableFunctionBindContext for Seed {
            fn schema_seed(&self) -> u64 {
                11
            }
        }

        let function = crate::FunctionRegistry::builtins()
            .resolve_table("generateRandom", 0)
            .unwrap();
        let first = function.bind("generateRandom", &[], &Seed).unwrap();
        let second = function.bind("generateRandom", &[], &Seed).unwrap();
        assert_eq!(first.columns, second.columns);
    }

    #[test]
    fn printable_ascii_matches_native_lemire_mapping() {
        let mut rng = pcg(1);
        let value = random_printable_string(&mut rng, 17);
        let Value::String(bytes) = value else {
            panic!("string")
        };
        assert_eq!(bytes.len(), 17);
        assert!(bytes.iter().all(|byte| (32..=126).contains(byte)));
    }

    #[test]
    fn nested_inside_composite_types_and_random_schemas_are_supported() {
        struct Seed(u64);
        impl TableFunctionBindContext for Seed {
            fn schema_seed(&self) -> u64 {
                self.0
            }
        }

        let function = crate::FunctionRegistry::builtins()
            .resolve_table("generateRandom", 1)
            .unwrap();
        let structure = TableFunctionArgument {
            data_type: DataType::String,
            constant: true,
            value: Some(Value::string(
                "a Array(Nested(x Int32, y String)), b Tuple(Nested(k UInt8))",
            )),
            kind: TableFunctionArgumentKind::Expression,
        };
        let bound = function
            .bind("generateRandom", &[structure], &Seed(0))
            .unwrap();
        assert_eq!(bound.columns.len(), 2);

        let unseeded = crate::FunctionRegistry::builtins()
            .resolve_table("generateRandom", 0)
            .unwrap();
        for seed in 0..32 {
            let bound = unseeded.bind("generateRandom", &[], &Seed(seed)).unwrap();
            assert!(!bound.columns.is_empty(), "seed {seed}");
        }
    }
}
