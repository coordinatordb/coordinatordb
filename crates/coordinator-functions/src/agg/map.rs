/*! Keyed native-width summation over arrays, with  states. */

use std::collections::HashMap;
use std::sync::Arc;

use coordinator_expr::{
    AggregateAccumulator, AggregateFunction, AggregateKernel, BoundAggregate, FnContext,
};
use coordinator_types::{
    Collation, DataType, DecimalWidth, Error, ErrorCode, NullOrder, Result, TupleDef, Value,
    compare_values, value_bytes,
};

use super::state::{in_state, read_var_uint, write_var_uint};
use super::sum::{check_overflow_type, overflow_sum_value};
use crate::registry::{Arity, FunctionRegistry};

pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_aggregate("sumMapWithOverflow", Arity::AtLeast(1), Arc::new(SumMap));
}

#[derive(Debug)]
struct SumMap;

fn array_type(name: &str, ty: &DataType) -> Result<DataType> {
    match ty {
        DataType::Array(element) => Ok(element.as_ref().clone()),
        _ => Err(crate::signature::illegal_aggregate_argument(name, ty)),
    }
}

fn state_type(ty: &DataType, version: Option<u32>) -> DataType {
    if version.unwrap_or(0) == 0 {
        return ty.clone();
    }
    match ty {
        DataType::Nullable(inner) => state_type(inner, version).make_nullable(),
        DataType::Bool
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => DataType::UInt64,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => DataType::Int64,
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
            DataType::Float64
        }
        DataType::Decimal { precision, scale } if *precision <= 18 => DataType::Decimal {
            precision: 38,
            scale: *scale,
        },
        _ => ty.clone(),
    }
}

fn sum_type(ty: &DataType, version: Option<u32>) -> DataType {
    if version.unwrap_or(0) >= 1 {
        state_type(ty, version).remove_nullable().clone()
    } else {
        ty.remove_nullable().clone()
    }
}

fn sum_value(ty: &DataType, value: &Value, version: Option<u32>) -> Result<Value> {
    Ok(if version.unwrap_or(0) >= 1 {
        state_value(ty, value, version)
    } else {
        result_value(ty, value)?
    })
}

fn state_value(ty: &DataType, value: &Value, version: Option<u32>) -> Value {
    if version.unwrap_or(0) == 0 {
        return value.clone();
    }
    match ty {
        _ if value.is_null() => Value::Null,
        DataType::Nullable(inner) => state_value(inner, value, version),
        DataType::Bool
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Value::UInt64(value.as_u64().unwrap_or_default()),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            Value::Int64(value.as_i64().unwrap_or_default())
        }
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
            Value::Float64(value.as_f64().unwrap_or_default())
        }
        DataType::Decimal { precision, .. } if *precision <= 18 => {
            Value::from_decimal(value.as_i256().unwrap_or_default(), DecimalWidth::W128)
        }
        _ => value.clone(),
    }
}

/**
 * Convert an accumulated state value back to `ty`'s physical representation with
 * native-width wrapping semantics.
 *
 * Promoted `Decimal(38, S)` state sums for `Decimal32` and `Decimal64` columns can
 * exceed the narrow target width; wrap them in two's-complement before constructing
 * the result `Value` so `Value::from_decimal`'s width invariant is not violated.
 */
fn result_value(ty: &DataType, value: &Value) -> Result<Value> {
    if value.is_null() {
        return Ok(Value::Null);
    }
    let ty = ty.remove_nullable();
    if let Some(width) = ty.decimal_width() {
        let unscaled = value.as_i256().unwrap_or_default();
        return Ok(match width {
            DecimalWidth::W32 => Value::Int64(i64::from(unscaled.low_i64() as i32)),
            DecimalWidth::W64 => Value::Int64(unscaled.low_i64()),
            DecimalWidth::W128 => Value::from_i128(unscaled.low_i128()),
            DecimalWidth::W256 => Value::Int256(Box::new(unscaled)),
        });
    }
    overflow_sum_value(ty, &ty.default_value(), value)
}

impl SumMap {
    fn bind_version(
        &self,
        name: &str,
        args: &[DataType],
        version: Option<u32>,
    ) -> Result<BoundAggregate> {
        super::bind_skipping_nulls(args, |types| {
            let arguments: Vec<DataType> = if types.len() == 1 {
                let DataType::Tuple(def) = &types[0] else {
                    return Err(crate::signature::illegal_aggregate_argument(
                        name, &types[0],
                    ));
                };
                def.elements.to_vec()
            } else {
                types.to_vec()
            };
            if arguments.len() < 2 {
                return Err(Error::new(
                    ErrorCode::WrongArgumentCount,
                    format!("{name} requires a key array and at least one value array"),
                ));
            }
            let key_type = array_type(name, &arguments[0])?;
            let mut value_types = Vec::with_capacity(arguments.len() - 1);
            let mut state_types = Vec::with_capacity(arguments.len() - 1);
            for ty in &arguments[1..] {
                let state_type = array_type(name, ty)?;
                let value = state_type.remove_nullable().clone();
                check_overflow_type(name, &value)?;
                value_types.push(value);
                state_types.push(state_type);
            }
            let result = DataType::Tuple(
                TupleDef {
                    elements: std::iter::once(DataType::Array(Box::new(key_type.clone()).into()))
                        .chain(
                            value_types
                                .iter()
                                .map(|ty| DataType::Array(Box::new(ty.clone()).into())),
                        )
                        .collect::<Vec<_>>()
                        .into_boxed_slice(),
                    names: None,
                }
                .into(),
            );
            Ok((
                result,
                Arc::new(SumMapKernel {
                    key_type,
                    value_types,
                    state_types,
                    version,
                }),
            ))
        })
    }
}

impl AggregateFunction for SumMap {
    fn bind(&self, name: &str, args: &[DataType], _: Collation) -> Result<BoundAggregate> {
        self.bind_version(name, args, self.state_version())
    }

    fn state_version(&self) -> Option<u32> {
        Some(1)
    }

    fn bind_state_with_params(
        &self,
        name: &str,
        _: &[coordinator_types::AggregateParam],
        args: &[DataType],
        _: Collation,
        version: Option<u32>,
    ) -> Result<BoundAggregate> {
        if version.unwrap_or(0) > 1 {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Unsupported sumMapWithOverflow state version {}",
                    version.unwrap()
                ),
            ));
        }
        self.bind_version(name, args, version)
    }

    fn merges_in_any_order(&self, _: &[DataType], _: Collation) -> bool {
        true
    }
}

#[derive(Debug)]
struct SumMapKernel {
    key_type: DataType,
    value_types: Vec<DataType>,
    state_types: Vec<DataType>,
    version: Option<u32>,
}

impl AggregateKernel for SumMapKernel {
    fn new_accumulator(&self) -> Box<dyn AggregateAccumulator> {
        Box::new(SumMapAcc {
            key_type: self.key_type.clone(),
            value_types: self.value_types.clone(),
            state_types: self.state_types.clone(),
            version: self.version,
            entries: Vec::new(),
            positions: HashMap::new(),
        })
    }
}

struct SumMapAcc {
    key_type: DataType,
    value_types: Vec<DataType>,
    state_types: Vec<DataType>,
    version: Option<u32>,
    entries: Vec<(Value, Vec<Value>)>,
    positions: HashMap<Value, usize>,
}

impl SumMapAcc {
    fn add_column(&mut self, keys: &[Value], column: usize, values: &[Value]) -> Result<()> {
        if keys.len() != values.len() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "Sizes of keys and values arrays do not match",
            ));
        }
        for (key, value) in keys.iter().zip(values) {
            self.add(key, column, value)?;
        }
        Ok(())
    }

    fn add(&mut self, key: &Value, column: usize, value: &Value) -> Result<()> {
        let at = match self.positions.get(key) {
            Some(at) => *at,
            None => {
                let at = self.entries.len();
                self.entries.push((
                    key.clone(),
                    self.state_types
                        .iter()
                        .map(|ty| {
                            if ty.is_nullable() {
                                Value::Null
                            } else {
                                sum_type(ty, self.version).default_value()
                            }
                        })
                        .collect(),
                ));
                self.positions.insert(key.clone(), at);
                at
            }
        };
        if !value.is_null() {
            let ty = &self.state_types[column];
            let value = sum_value(ty, value, self.version)?;
            let current = &self.entries[at].1[column];
            self.entries[at].1[column] = if current.is_null() {
                value
            } else {
                overflow_sum_value(&sum_type(ty, self.version), current, &value)?
            };
        }
        Ok(())
    }

    fn arrays(row: &Value) -> Result<Vec<&[Value]>> {
        match row {
            Value::Tuple(values) => Ok(values
                .iter()
                .map(|value| match value {
                    Value::Array(values) => Ok(values.as_ref()),
                    _ => Err(super::state::corrupt("sumMap tuple member is not an array")),
                })
                .collect::<Result<_>>()?),
            Value::Array(_) => Ok(Vec::new()),
            _ => Err(super::state::corrupt(
                "sumMap argument is not an array or tuple",
            )),
        }
    }

    fn sorted_entries(&self) -> Vec<&(Value, Vec<Value>)> {
        let mut entries: Vec<_> = self.entries.iter().collect();
        entries.sort_unstable_by(|(left, _), (right, _)| {
            compare_values(
                &self.key_type,
                left,
                right,
                NullOrder::Greatest,
                Collation::Binary,
            )
        });
        entries
    }
}

impl AggregateAccumulator for SumMapAcc {
    fn step_block(
        &mut self,
        args: &[coordinator_columns::Column],
        ctx: &mut dyn FnContext,
    ) -> Result<()> {
        use coordinator_columns::{ColumnView, RowSelection};
        if let [keys, weights] = args
            && self.state_types == [DataType::UInt64]
            && let Some(Value::Array(weights)) = weights.constant_value()
            && let [Value::UInt64(weight)] = weights.as_ref()
            && let Some((buffer, RowSelection::Indices(indices))) = keys.buffer()
            && buffer.len() <= indices.len() / 4
            && let view = buffer.view()
            && view.nulls.is_none()
            && let ColumnView::Values(entries) = view.values
            && entries
                .iter()
                .all(|entry| matches!(entry, Value::Array(keys) if keys.len() == 1))
        {
            // Repeated references to a singleton key contribute the same unsigned
            // weight. Multiplication preserves the sum's native wrapping arithmetic.
            let mut counts = vec![0u64; entries.len()];
            for &index in indices.iter() {
                counts[index as usize] += 1;
            }
            for (entry, count) in entries.iter().zip(counts) {
                if count != 0
                    && let Value::Array(keys) = entry
                {
                    self.add(&keys[0], 0, &Value::UInt64(weight.wrapping_mul(count)))?;
                }
            }
            return Ok(());
        }
        self.step_rows(args, ctx)
    }

    fn step(&mut self, args: &[Value], _: &mut dyn FnContext) -> Result<()> {
        if let [Value::Array(keys), Value::Array(values)] = args {
            return self.add_column(keys, 0, values);
        }
        if args.iter().any(Value::is_null) {
            return Ok(());
        }
        if args.len() > 1 {
            let Some(Value::Array(keys)) = args.first() else {
                return Err(super::state::corrupt("sumMap argument is not an array"));
            };
            for (column, value) in args[1..].iter().enumerate() {
                let Value::Array(values) = value else {
                    return Err(super::state::corrupt("sumMap argument is not an array"));
                };
                self.add_column(keys, column, values)?;
            }
            return Ok(());
        }
        let rows = Self::arrays(&args[0])?;
        let keys = rows[0];
        for (column, values) in rows[1..].iter().enumerate() {
            self.add_column(keys, column, values)?;
        }
        Ok(())
    }

    fn finalize(&mut self, _: &mut dyn FnContext) -> Result<Value> {
        let mut entries: Vec<(Value, Vec<Value>)> = self
            .sorted_entries()
            .into_iter()
            .map(|(key, values)| (key.clone(), values.clone()))
            .collect();
        for (_, values) in &mut entries {
            for (column, value) in values.iter_mut().enumerate() {
                if !value.is_null() {
                    *value = result_value(&self.value_types[column], value)?;
                }
            }
        }
        entries.retain(|(_, values)| {
            values
                .iter()
                .zip(&self.value_types)
                .any(|(value, ty)| !value.is_null() && *value != ty.default_value())
        });
        let keys = Value::Array(
            entries
                .iter()
                .map(|(key, _)| key.clone())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        );
        let mut result = Vec::with_capacity(self.value_types.len() + 1);
        result.push(keys);
        for column in 0..self.value_types.len() {
            result.push(Value::Array(
                entries
                    .iter()
                    .map(|(_, values)| {
                        if values[column].is_null() {
                            self.value_types[column].default_value()
                        } else {
                            values[column].clone()
                        }
                    })
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
            ));
        }
        Ok(Value::Tuple(result.into_boxed_slice()))
    }

    fn write_state(&self, out: &mut Vec<u8>) -> Result<()> {
        let entries = self.sorted_entries();
        write_var_uint(entries.len() as u64, out);
        for (key, values) in entries {
            coordinator_fileformat::value_codec::write_value(&self.key_type, key, out)
                .map_err(in_state)?;
            for (ty, value) in self.state_types.iter().zip(values) {
                let state_ty = state_type(ty, self.version);
                coordinator_fileformat::value_codec::write_value(
                    &state_ty,
                    &state_value(ty, value, self.version),
                    out,
                )
                .map_err(in_state)?;
            }
        }
        Ok(())
    }

    fn merge_state(&mut self, input: &mut &[u8]) -> Result<()> {
        let size = read_var_uint(input)?;
        if size > 100_000_000 {
            return Err(super::state::corrupt("too many sumMap keys"));
        }
        let state_types = self.state_types.clone();
        for _ in 0..size {
            let key = coordinator_fileformat::value_codec::read_value(&self.key_type, input)
                .map_err(in_state)?;
            for (column, ty) in state_types.iter().enumerate() {
                let state_ty = state_type(ty, self.version);
                let value = coordinator_fileformat::value_codec::read_value(&state_ty, input)
                    .map_err(in_state)?;
                self.add(&key, column, &value)?;
            }
        }
        Ok(())
    }

    fn heap_bytes(&self) -> usize {
        (self.value_types.capacity() + self.state_types.capacity()) * size_of::<DataType>()
            + self.positions.capacity() * size_of::<(Value, usize)>()
            + self
                .positions
                .keys()
                .map(|key| value_bytes(key) - size_of::<Value>())
                .sum::<usize>()
            + self.entries.capacity() * size_of::<(Value, Vec<Value>)>()
            + self
                .entries
                .iter()
                .map(|(key, values)| {
                    value_bytes(key) - size_of::<Value>()
                        + values.capacity() * size_of::<Value>()
                        + values
                            .iter()
                            .map(|value| value_bytes(value) - size_of::<Value>())
                            .sum::<usize>()
                })
                .sum::<usize>()
    }
}

#[cfg(test)]
mod tests {
    use crate::FunctionRegistry;
    use crate::testing::Ctx;
    use coordinator_types::{Collation, DataType, Value};

    #[test]
    fn sum_map_wraps_values_and_writes_promoted_state() {
        let registry = FunctionRegistry::builtins();
        let function = registry.resolve_aggregate("sumMapWithOverflow", 2).unwrap();
        let bound = function
            .bind(
                "sumMapWithOverflow",
                &[
                    DataType::Array(DataType::String.into()),
                    DataType::Array(DataType::UInt8.into()),
                ],
                Collation::Binary,
            )
            .unwrap();
        let mut acc = bound.kernel.new_accumulator();
        let mut ctx = Ctx::default();
        for (keys, values) in [(vec!["a", "b"], vec![250, 10]), (vec!["a"], vec![10])] {
            let keys = Value::Array(keys.into_iter().map(Value::string).collect());
            let values = Value::Array(values.into_iter().map(Value::UInt64).collect());
            acc.step(&[keys, values], &mut ctx).unwrap();
        }
        assert_eq!(
            acc.finalize(&mut ctx).unwrap(),
            Value::Tuple(Box::new([
                Value::Array(Box::new([Value::string("a"), Value::string("b")])),
                Value::Array(Box::new([Value::UInt64(4), Value::UInt64(10)])),
            ])),
        );
        let mut acc = bound.kernel.new_accumulator();
        for (keys, values) in [(vec!["a", "b"], vec![250, 10]), (vec!["a"], vec![10])] {
            let keys = Value::Array(keys.into_iter().map(Value::string).collect());
            let values = Value::Array(values.into_iter().map(Value::UInt64).collect());
            acc.step(&[keys, values], &mut ctx).unwrap();
        }
        let mut bytes = Vec::new();
        acc.write_state(&mut bytes).unwrap();
        let actual: String = bytes.iter().map(|byte| format!("{byte:02X}")).collect();
        assert_eq!(actual, "020161040100000000000001620A00000000000000");
    }

    #[test]
    fn sum_map_wraps_overflowing_decimal32_and_decimal64() {
        let registry = FunctionRegistry::builtins();
        let function = registry.resolve_aggregate("sumMapWithOverflow", 2).unwrap();
        let mut ctx = Ctx::default();

        // Decimal32 (W32): promoted W128 sum overflows i32::MAX and wraps in two's-complement.
        let bound32 = function
            .bind(
                "sumMapWithOverflow",
                &[
                    DataType::Array(DataType::String.into()),
                    DataType::Array(
                        DataType::Decimal {
                            precision: 9,
                            scale: 2,
                        }
                        .into(),
                    ),
                ],
                Collation::Binary,
            )
            .unwrap();
        let mut acc32 = bound32.kernel.new_accumulator();
        for (keys, values) in [
            (vec!["a", "zero"], vec![2_000_000_000_i64, 2_000_000_000]),
            (vec!["a", "zero"], vec![2_000_000_000, 2_000_000_000]),
            (vec!["zero"], vec![294_967_296]),
        ] {
            let keys = Value::Array(keys.into_iter().map(Value::string).collect());
            let values = Value::Array(values.into_iter().map(Value::Int64).collect());
            acc32.step(&[keys, values], &mut ctx).unwrap();
        }
        let expected32 = Value::Tuple(Box::new([
            Value::Array(Box::new([Value::string("a")])),
            Value::Array(Box::new([Value::Int64(i64::from(
                4_000_000_000_i64 as i32,
            ))])),
        ]));
        assert_eq!(acc32.finalize(&mut ctx).unwrap(), expected32);

        let mut state32 = Vec::new();
        acc32.write_state(&mut state32).unwrap();
        let mut merged32 = bound32.kernel.new_accumulator();
        merged32.merge_state(&mut &state32[..]).unwrap();
        assert_eq!(merged32.finalize(&mut ctx).unwrap(), expected32);

        // Decimal64 (W64): promoted W128 sum overflows i64::MAX and wraps in two's-complement.
        let bound64 = function
            .bind(
                "sumMapWithOverflow",
                &[
                    DataType::Array(DataType::String.into()),
                    DataType::Array(
                        DataType::Decimal {
                            precision: 18,
                            scale: 2,
                        }
                        .into(),
                    ),
                ],
                Collation::Binary,
            )
            .unwrap();
        let mut acc64 = bound64.kernel.new_accumulator();
        let half = 5_000_000_000_000_000_000_i64;
        for _ in 0..2 {
            let keys = Value::Array(Box::new([Value::string("b")]));
            let values = Value::Array(Box::new([Value::Int64(half)]));
            acc64.step(&[keys, values], &mut ctx).unwrap();
        }
        let expected64 = Value::Tuple(Box::new([
            Value::Array(Box::new([Value::string("b")])),
            Value::Array(Box::new([Value::Int64(half.wrapping_add(half))])),
        ]));
        assert_eq!(acc64.finalize(&mut ctx).unwrap(), expected64);

        let mut state64 = Vec::new();
        acc64.write_state(&mut state64).unwrap();
        let mut merged64 = bound64.kernel.new_accumulator();
        merged64.merge_state(&mut &state64[..]).unwrap();
        assert_eq!(merged64.finalize(&mut ctx).unwrap(), expected64);
    }
}
