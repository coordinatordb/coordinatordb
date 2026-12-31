/*!
 * Vectorized block-level expression evaluator and type inference.
 *
 * Specialized fast paths live in cohesive submodules under `block_eval/`; this root module
 * hosts the main [`eval_block`] dispatcher, entrypoints, type inference, and fallback path.
 */

use std::cmp::Ordering;
use std::sync::Arc;

use coordinator_columns::{
    Block, Column, ColumnBuffer, ColumnView, ColumnViewWithNulls, RowSelection,
};
use coordinator_types::{
    ArithSource, ArithmeticOp, CastMode, Caster, Collation, CompareSource, ComparisonOp, DataType,
    Dispatch, Error, LogicalOp, Result, Value, and3, compare_bytes, or3,
};

use crate::context::EvalContext;
use crate::datetime::now_value;
use crate::ir::{EvalExpr, InSet, NowKind, SubqueryId};

mod arithmetic;
mod arrays;
mod cast;
mod comparison;
mod conditionals;
mod f64_program;
mod in_list;
mod json_template;
mod maps;
mod numeric;
mod prewhere;
mod string_filter;
mod strings;

#[cfg(test)]
mod tests;

pub use comparison::float_range;
pub use f64_program::reduce_dense_f64_sum_count;
pub use prewhere::{
    eval_block_prewhere, eval_block_prewhere_selection, eval_column_prewhere_selection,
    eval_simple_filter_selection,
};
pub use strings::constant_string_prefix;

use arithmetic::{arithmetic, eval_f64_additive_chain, native_arith, scaled_unsigned_float};
use arrays::fixed_array_reduction;
use cast::{
    cast_numeric, fused_masked_unsigned_cast, fused_scaled_float_to_int, parse_unsigned_case,
};
use comparison::{
    comparison, connective, float_bounds, holds, logic, null_test, push_truth, unsigned_or_mask,
};
use conditionals::{case_block, coalesce_numeric_block, masked_numeric};
use f64_program::{count_dense_f64_predicate, eval_dense_f64_div_nullif, eval_dense_f64_predicate};
use in_list::{in_list_mask, typed_in_list, typed_tuple_in_list};
use json_template::{
    constructed_json_extract_int, constructed_json_field, constructed_json_has_path,
    constructed_json_length, constructed_json_valid,
};
use maps::constructed_map_element;
use numeric::{
    FloatInput, NumberKind, UIntInput, dense_f64, dense_float_with_nulls, exact_f64_literal,
    map_float, map_uint, number_kind, remainder_comparison, uint_at, uint_input,
};
use strings::{
    concat, concat_string_lengths, constant_string_affix, constructed_uuid_from_padded_uint,
    fused_concat_padded_uint, fused_standalone_padded_uint, hex_slice, split_element,
};

/** Evaluate an expression using the result type carried by its bound IR nodes. */
pub fn eval_block_auto(
    expr: &EvalExpr,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Column> {
    let ty = expression_type(expr, block)?;
    if matches!(ty, DataType::Bool | DataType::UInt8)
        && block.rows() >= 256
        && let Some(mask) = string_filter::evaluate(expr, &ty, block, ctx)?
    {
        return Ok(mask);
    }
    eval_block(expr, &ty, block, ctx)
}

/** Count true rows directly when comparing a dense floating column to an exact
 * scalar bound. Other expressions keep the regular evaluator's NULL and error semantics. */
pub fn count_block_true(
    expr: &EvalExpr,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<usize> {
    if let EvalExpr::Compare {
        op,
        null_safe: false,
        left,
        right,
        call,
    } = expr
        && let (EvalExpr::Column(register), EvalExpr::Literal(literal)) =
            (left.as_ref(), right.as_ref())
        && call.arg_types()[0] == DataType::Float64
        && (call.arg_types()[1].is_integer() || call.arg_types()[1] == DataType::Float64)
        && let Some(bound) = exact_f64_literal(literal)
        && let Some((buffer, selection)) = block.column(*register)?.buffer()
        && buffer.data_type() == &DataType::Float64
        && let ColumnView::Float64(values) = buffer.view().values
        && let Some(values) = selection.contiguous(values)
    {
        use ComparisonOp::*;
        return Ok(match op {
            Equals => values.iter().filter(|&&x| x == bound).count(),
            NotEquals => values.iter().filter(|&&x| x != bound).count(),
            Less => values.iter().filter(|&&x| x < bound).count(),
            Greater => values.iter().filter(|&&x| x > bound).count(),
            LessOrEquals => values.iter().filter(|&&x| x <= bound).count(),
            GreaterOrEquals => values.iter().filter(|&&x| x >= bound).count(),
        });
    }
    if let Some(count) = count_dense_f64_predicate(expr, block) {
        return Ok(count);
    }
    if let Some(selection) = eval_simple_filter_selection(expr, block) {
        return Ok(selection.len(block.rows()));
    }
    Ok(eval_block_auto(expr, block, ctx)?.count_true())
}
/** Evaluate a bound expression into one column without rows on supported hot paths. */
pub fn eval_block(
    expr: &EvalExpr,
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Column> {
    let rows = block.rows();
    match expr {
        EvalExpr::Column(register) => block.column(*register).cloned(),
        EvalExpr::Literal(value) => Ok(Column::constant(ty.clone(), value.clone(), rows)),
        EvalExpr::Array(items)
            if let Some(EvalExpr::Column(register)) = items.first()
                && items[1..]
                    .iter()
                    .all(|item| matches!(item, EvalExpr::Column(i) if i == register))
                && let DataType::Array(element) = ty
                && let column = block.column(*register)?
                && column.data_type() == element.as_ref() =>
        {
            let array = |value: Value| Value::Array(vec![value; items.len()].into_boxed_slice());
            if let Some(value) = column.constant_value() {
                return Ok(Column::constant(ty.clone(), array(value.clone()), rows));
            }
            let mut values = ColumnBuffer::new(ty);
            if element.is_string_or_fixed_string()
                && let Some(indices) = column.map_string_cycles(|_, bytes| {
                    let index = values.len() as u32;
                    values.push(array(Value::string(bytes)))?;
                    Ok(index)
                })?
            {
                // Repeated strings share the entire constructed array and its allocation.
                return Ok(Column::new(Arc::new(values)).selected(RowSelection::indices(indices)));
            }
            values.reserve(rows);
            for row in 0..rows {
                values.push(array(column.value(row)?))?;
            }
            Ok(Column::new(Arc::new(values)))
        }
        EvalExpr::Array(items)
            if let DataType::Array(element) = ty
                && items.len() > 1
                && items
                    .iter()
                    .all(|item| matches!(item, EvalExpr::Column(_) | EvalExpr::Literal(_))) =>
        {
            // The binder has converted every item to the array element type.
            // These inputs can be read directly without materializing unrelated columns.
            let inputs = items
                .iter()
                .map(|item| eval_block(item, element, block, ctx))
                .collect::<Result<Vec<_>>>()?;
            let mut values = ColumnBuffer::new(ty);
            values.reserve(rows);
            for row in 0..rows {
                let items = inputs
                    .iter()
                    .map(|input| input.value(row))
                    .collect::<Result<Vec<_>>>()?;
                values.push(Value::Array(items.into_boxed_slice()))?;
            }
            Ok(Column::new(Arc::new(values)))
        }
        EvalExpr::Now(kind) => Ok(Column::constant(
            ty.clone(),
            now_value(*kind, ctx.now_unix_millis()),
            rows,
        )),
        EvalExpr::Arith {
            op: ArithmeticOp::Plus | ArithmeticOp::Minus,
            call,
            left,
            right,
        } if let DataType::DateTime(zone) = ty
            && let [
                source,
                DataType::Interval(
                    coordinator_types::IntervalKind::Second
                    | coordinator_types::IntervalKind::Minute
                    | coordinator_types::IntervalKind::Hour,
                ),
            ] = call.arg_types()
            && source == ty
            && let (EvalExpr::Column(register), EvalExpr::Literal(delta)) =
                (left.as_ref(), right.as_ref())
            && let Some((buffer, selection)) = block.column(*register)?.buffer()
            && let ColumnView::UInt32(seconds) = buffer.view().values =>
        {
            // Seconds, minutes and hours shift epoch time uniformly through zone changes.
            // The bound operator supplies the signed offset and the DateTime wrap rule.
            let offset = call
                .apply(&[Value::UInt64(0), delta.clone()])?
                .as_u64()
                .expect("DateTime shift") as u32;
            let values = match selection.contiguous(seconds) {
                Some(times) => times.iter().map(|t| t.wrapping_add(offset)).collect(),
                None => (0..rows)
                    .map(|row| seconds[selection.source_row(row)].wrapping_add(offset))
                    .collect(),
            };
            Ok(Column::new(Arc::new(ColumnBuffer::from_datetime(
                values,
                zone.clone(),
            ))))
        }
        EvalExpr::Arith {
            op: ArithmeticOp::Minus,
            call,
            left,
            right,
        } if *ty == DataType::Int32 && call.arg_types() == [DataType::Date, DataType::Date] => {
            let left = eval_block(left, &DataType::Date, block, ctx)?;
            let right = eval_block(right, &DataType::Date, block, ctx)?;
            let days = if let (Some((a, sa)), Some((b, sb))) = (left.buffer(), right.buffer())
                && let (ColumnView::UInt16(x), ColumnView::UInt16(y)) =
                    (a.view().values, b.view().values)
                && let (Some(x), Some(y)) = (sa.contiguous(x), sb.contiguous(y))
            {
                x.iter()
                    .zip(y)
                    .map(|(&x, &y)| i32::from(x) - i32::from(y))
                    .collect()
            } else {
                (0..rows)
                    .map(|row| {
                        left.as_u64(row).expect("Date") as i32
                            - right.as_u64(row).expect("Date") as i32
                    })
                    .collect()
            };
            Ok(Column::new(Arc::new(ColumnBuffer::from_i32(days))))
        }
        EvalExpr::Arith {
            op: ArithmeticOp::Modulo,
            call,
            left,
            right,
        } if matches!(
            ty,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        ) && call.arg_types()[0] == DataType::Int64
            && matches!(
                call.arg_types()[1],
                DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
            )
            && let EvalExpr::Literal(divisor) = right.as_ref()
            && let Some(divisor) = divisor
                .as_u64()
                .or_else(|| divisor.as_i64()?.try_into().ok())
            && divisor != 0 =>
        {
            let operand = eval_block(left, &DataType::Int64, block, ctx)?;
            let pow2_mask = divisor.is_power_of_two().then_some(divisor - 1);
            let divide = fastdivide::DividerU64::divide_by(divisor);
            let remainder = |n: i64| {
                let magnitude = n.unsigned_abs();
                let r = match pow2_mask {
                    Some(mask) => (magnitude & mask) as i64,
                    None => (magnitude - divide.divide(magnitude) * divisor) as i64,
                };
                if n < 0 { -r } else { r }
            };
            let dense =
                operand
                    .buffer()
                    .and_then(|(buffer, selection)| match buffer.view().values {
                        ColumnView::Int64(values) => selection.contiguous(values),
                        _ => None,
                    });
            let output = match (ty, dense) {
                (DataType::Int8, Some(v)) => {
                    ColumnBuffer::from_i8(v.iter().map(|&n| remainder(n) as i8).collect())
                }
                (DataType::Int8, None) => ColumnBuffer::from_i8(
                    (0..rows)
                        .map(|i| remainder(operand.as_i64(i).expect("Int64 operand")) as i8)
                        .collect(),
                ),
                (DataType::Int16, Some(v)) => {
                    ColumnBuffer::from_i16(v.iter().map(|&n| remainder(n) as i16).collect())
                }
                (DataType::Int16, None) => ColumnBuffer::from_i16(
                    (0..rows)
                        .map(|i| remainder(operand.as_i64(i).expect("Int64 operand")) as i16)
                        .collect(),
                ),
                (DataType::Int32, Some(v)) => {
                    ColumnBuffer::from_i32(v.iter().map(|&n| remainder(n) as i32).collect())
                }
                (DataType::Int32, None) => ColumnBuffer::from_i32(
                    (0..rows)
                        .map(|i| remainder(operand.as_i64(i).expect("Int64 operand")) as i32)
                        .collect(),
                ),
                (_, Some(v)) => ColumnBuffer::from_i64(v.iter().copied().map(remainder).collect()),
                (_, None) => ColumnBuffer::from_i64(
                    (0..rows)
                        .map(|i| remainder(operand.as_i64(i).expect("Int64 operand")))
                        .collect(),
                ),
            };
            Ok(Column::new(Arc::new(output)))
        }
        EvalExpr::Arith {
            op: ArithmeticOp::Multiply,
            call,
            left,
            right,
        } if matches!(
            ty,
            DataType::Decimal {
                precision: 10..=18,
                ..
            }
        ) && call.arg_types().iter().all(|t| {
            matches!(
                t,
                DataType::Decimal {
                    precision: 1..=18,
                    ..
                }
            )
        }) =>
        {
            let a = eval_block(left, &call.arg_types()[0], block, ctx)?;
            let b = eval_block(right, &call.arg_types()[1], block, ctx)?;
            let product = |x: i64, y: i64| match x.checked_mul(y) {
                Some(value) => Ok(value),
                None => call
                    .apply(&[Value::Int64(x), Value::Int64(y)])
                    .map(|v| v.as_i64().expect("Decimal64 product")),
            };
            let mut values = Vec::with_capacity(rows);
            let constant = b
                .constant_value()
                .and_then(Value::as_i64)
                .map(|k| (&a, k))
                .or_else(|| a.constant_value().and_then(Value::as_i64).map(|k| (&b, k)));
            if let Some((column, factor)) = constant
                && let Some((buffer, selection)) = column.buffer()
                && let ColumnView::Int64(mantissas) = buffer.view().values
                && let Some(mantissas) = selection.contiguous(mantissas)
            {
                if factor == 1 {
                    values.extend_from_slice(mantissas);
                } else {
                    // Checking the endpoints proves every product in a block fits.
                    // If either endpoint overflows, report the first error in row order.
                    let (low, high) = mantissas
                        .iter()
                        .copied()
                        .fold((i64::MAX, i64::MIN), |(low, high), x| {
                            (low.min(x), high.max(x))
                        });
                    if low.checked_mul(factor).is_some() && high.checked_mul(factor).is_some() {
                        values.extend(mantissas.iter().map(|x| x.wrapping_mul(factor)));
                    } else {
                        for &value in mantissas {
                            values.push(product(value, factor)?);
                        }
                    }
                }
            } else {
                for row in 0..rows {
                    values.push(product(
                        a.as_i64(row).expect("decimal mantissa"),
                        b.as_i64(row).expect("decimal mantissa"),
                    )?);
                }
            }
            Ok(Column::new(Arc::new(ColumnBuffer::from_decimal64(
                ty, values,
            )?)))
        }
        EvalExpr::Arith {
            op,
            call,
            left,
            right,
        } if native_arith(*op, call.arg_types(), ty) => {
            if *op == ArithmeticOp::Divide
                && ty.is_nullable()
                && ty.remove_nullable() == &DataType::Float64
                && let EvalExpr::NullIf {
                    left: subject,
                    right: bound,
                    call: equality,
                } = right.as_ref()
                && equality.arg_types()[0] == DataType::Float64
                && (equality.arg_types()[1] == DataType::Float64
                    || equality.arg_types()[1].is_integer())
                && let EvalExpr::Literal(lit) = bound.as_ref()
                && let Some(bound_val) = exact_f64_literal(lit)
            {
                if let Some(col) = eval_dense_f64_div_nullif(left, subject, bound_val, block)? {
                    return Ok(col);
                }
                if call.arg_types()[0] == DataType::Float64 {
                    let num = eval_block(left, &DataType::Float64, block, ctx)?;
                    let den = eval_block(subject, &DataType::Float64, block, ctx)?;
                    if let (Some((a, None)), Some((b, None))) =
                        (dense_float_with_nulls(&num), dense_float_with_nulls(&den))
                    {
                        let nulls = b.iter().map(|&v| u8::from(v == bound_val)).collect();
                        let values = a.iter().zip(b).map(|(&x, &y)| x / y).collect();
                        return Ok(Column::new(Arc::new(
                            ColumnBuffer::from_f64(values).with_numeric_nulls(nulls)?,
                        )));
                    }
                }
            }
            if *op == ArithmeticOp::Multiply
                && *ty == DataType::UInt64
                && let Some(product) = scaled_unsigned_float(left, right, block)
            {
                return Ok(product);
            }
            if *ty == DataType::Float64
                && matches!(*op, ArithmeticOp::Plus | ArithmeticOp::Minus)
                && let Some(fused) = eval_f64_additive_chain(expr, block)?
            {
                return Ok(fused);
            }
            let left = eval_block(left, &call.arg_types()[0], block, ctx)?;
            let right = eval_block(right, &call.arg_types()[1], block, ctx)?;
            arithmetic(*op, call, left, right, ty, rows)
        }
        EvalExpr::Cast { caster, operand } => {
            let operand = eval_block(operand, caster.from_type(), block, ctx)?;
            if matches!(caster.mode(), CastMode::Cast | CastMode::KeepNullable) {
                if let Some(result) = cast_numeric(caster, &operand, ty)? {
                    return Ok(result);
                }
                if ty == &DataType::Float64
                    && let Some(input) = uint_input(&operand)
                {
                    let values = map_uint(input, rows, |value| value as f64);
                    return Ok(Column::new(Arc::new(ColumnBuffer::from_f64(values))));
                }
                if matches!(ty, DataType::Date | DataType::Date32)
                    && let DataType::DateTime(tz) = caster.from_type()
                    && coordinator_types::time::TimeZone::or_session(tz.as_ref()).is_utc()
                    && let Some((buffer, selection)) = operand.buffer()
                    && let view = buffer.view()
                    && view.nulls.is_none()
                    && let ColumnView::UInt32(seconds) = view.values
                {
                    const SECONDS_PER_DAY: u32 = 86_400;
                    if *ty == DataType::Date {
                        let day = |s: u32| (s / SECONDS_PER_DAY) as u16;
                        let days: Vec<u16> = if let Some(slice) = selection.contiguous(seconds) {
                            slice.iter().copied().map(day).collect()
                        } else if let RowSelection::Indices(indices) = selection
                            && indices.repeated_ranges().is_none()
                        {
                            indices.iter().map(|&r| day(seconds[r as usize])).collect()
                        } else {
                            (0..rows)
                                .map(|r| day(seconds[selection.source_row(r)]))
                                .collect()
                        };
                        return Ok(Column::new(Arc::new(ColumnBuffer::from_dates(days))));
                    }
                    let day = |s: u32| (s / SECONDS_PER_DAY) as i32;
                    let days: Vec<i32> = if let Some(slice) = selection.contiguous(seconds) {
                        slice.iter().copied().map(day).collect()
                    } else if let RowSelection::Indices(indices) = selection
                        && indices.repeated_ranges().is_none()
                    {
                        indices.iter().map(|&r| day(seconds[r as usize])).collect()
                    } else {
                        (0..rows)
                            .map(|r| day(seconds[selection.source_row(r)]))
                            .collect()
                    };
                    return Ok(Column::new(Arc::new(ColumnBuffer::from_date32(days))));
                }
            }
            let mut output = ColumnBuffer::new(ty);
            output.reserve(rows);
            for row in 0..rows {
                output.push(caster.cast(operand.value(row)?)?)?;
            }
            Ok(Column::new(Arc::new(output)))
        }
        EvalExpr::Concat { left, right } => {
            let left_type = expression_type(left, block).unwrap_or_else(|_| ty.clone());
            let right_type = expression_type(right, block).unwrap_or_else(|_| ty.clone());
            let left = eval_block(left, &left_type, block, ctx)?;
            let right = eval_block(right, &right_type, block, ctx)?;
            concat(&left, &right, ty, rows)
        }
        EvalExpr::Compare {
            op,
            null_safe,
            call,
            left,
            right,
        } => {
            if let (EvalExpr::Tuple(items), EvalExpr::Literal(Value::Tuple(values))) =
                (left.as_ref(), right.as_ref())
                && matches!(ty, DataType::UInt8 | DataType::Bool)
                && let [DataType::Tuple(lhs), DataType::Tuple(rhs)] = call.arg_types()
                && items.len() == values.len()
                && items.len() == lhs.elements.len()
                && items.len() == rhs.elements.len()
            {
                let terms = items
                    .iter()
                    .zip(values.iter())
                    .zip(lhs.elements.iter().zip(&rhs.elements))
                    .map(|((expr, value), (a, b))| {
                        let EvalExpr::Column(r) = expr else {
                            return None;
                        };
                        let uint = |t: &DataType| {
                            matches!(
                                t,
                                DataType::UInt8
                                    | DataType::UInt16
                                    | DataType::UInt32
                                    | DataType::UInt64
                            )
                        };
                        if !(uint(a) && uint(b)
                            || a == b && matches!(a, DataType::Date | DataType::DateTime(_)))
                        {
                            return None;
                        }
                        let column = block.column(*r).ok()?;
                        let (buf, selection) = column.buffer()?;
                        (column.data_type() == a).then_some((
                            UIntInput::View(buf.view().values, selection),
                            value.as_u64()?,
                        ))
                    })
                    .collect::<Option<Vec<_>>>();
                if let Some(terms) = terms
                    && let Some(((first, bound), rest)) = terms.split_first()
                {
                    // Read the remaining columns only for ties on the leading key.
                    let less = u8::from(holds(*op, Some(Ordering::Less)));
                    let greater = u8::from(holds(*op, Some(Ordering::Greater)));
                    let mut mask = map_uint(first.clone(), rows, |x| {
                        if x < *bound {
                            less
                        } else if x > *bound {
                            greater
                        } else {
                            2
                        }
                    });
                    for (chunk_index, chunk) in mask.chunks_mut(128).enumerate() {
                        if chunk.contains(&2) {
                            for (offset, flag) in chunk.iter_mut().enumerate() {
                                if *flag == 2 {
                                    let row = chunk_index * 128 + offset;
                                    let order = rest
                                        .iter()
                                        .map(|(col, bound)| uint_at(col, row).cmp(bound))
                                        .find(|order| !order.is_eq())
                                        .unwrap_or(Ordering::Equal);
                                    *flag = u8::from(holds(*op, Some(order)));
                                }
                            }
                        }
                    }
                    return Ok(Column::new(Arc::new(ColumnBuffer::from_u8(ty, mask)?)));
                }
            }
            if matches!(ty, DataType::Bool | DataType::UInt8)
                && let EvalExpr::Arith {
                    op: ArithmeticOp::Modulo,
                    call: remainder,
                    left: source,
                    right: divisor,
                } = left.as_ref()
                && let (
                    EvalExpr::Column(register),
                    EvalExpr::Literal(Value::UInt64(divisor)),
                    EvalExpr::Literal(Value::UInt64(bound)),
                ) = (source.as_ref(), divisor.as_ref(), right.as_ref())
                && *divisor != 0
                && match remainder.result_type() {
                    DataType::UInt8 => *divisor - 1 <= u8::MAX as u64,
                    DataType::UInt16 => *divisor - 1 <= u16::MAX as u64,
                    DataType::UInt32 => *divisor - 1 <= u32::MAX as u64,
                    DataType::UInt64 => true,
                    _ => false,
                }
                && let Some(input) = uint_input(block.column(*register)?)
            {
                // A non-null unsigned remainder is zero modulo one and always below its divisor.
                if *divisor == 1 || *bound >= *divisor {
                    let matches = holds(*op, Some(0u64.cmp(bound)));
                    return Ok(Column::constant(
                        ty.clone(),
                        Value::UInt64(u64::from(matches)),
                        rows,
                    ));
                }
                let mask = remainder_comparison(input, *divisor, *op, *bound, rows);
                return Ok(Column::new(Arc::new(ColumnBuffer::from_u8(ty, mask)?)));
            }
            if matches!(ty, DataType::Bool | DataType::UInt8)
                && let Some(col) = eval_dense_f64_predicate(expr, ty, block, false)?
            {
                return Ok(col);
            }
            let left = eval_block(left, &call.arg_types()[0], block, ctx)?;
            let right = eval_block(right, &call.arg_types()[1], block, ctx)?;
            comparison(*op, *null_safe, call, &left, &right, ty, rows)
        }
        EvalExpr::And(left, right) | EvalExpr::Or(left, right) => {
            let or = matches!(expr, EvalExpr::Or(..));
            if matches!(ty, DataType::Bool | DataType::UInt8)
                && let Some(col) = eval_dense_f64_predicate(expr, ty, block, true)?
            {
                return Ok(col);
            }
            if matches!(ty, DataType::Bool | DataType::UInt8)
                && let Some((EvalExpr::Column(a), first)) = constant_string_affix(left)
                && let Some((EvalExpr::Column(b), second)) = constant_string_affix(right)
                && a == b
                && let column = block.column(*a)?
                && matches!(
                    column.data_type(),
                    DataType::String | DataType::FixedString(_)
                )
            {
                // Both predicates are total on this non-null column. Read each
                // label once, preserving the connective's short-circuit rule.
                let test = |value: &[u8]| {
                    u8::from(if or {
                        first.matches(value) || second.matches(value)
                    } else {
                        first.matches(value) && second.matches(value)
                    })
                };
                let mask = match column.map_string_cycles(|_, value| Ok(test(value)))? {
                    Some(flags) => flags,
                    None => {
                        let read = column.string_reader();
                        (0..rows)
                            .map(|row| test(read(row).expect("non-null string predicate")))
                            .collect()
                    }
                };
                return Ok(Column::new(Arc::new(ColumnBuffer::from_u8(ty, mask)?)));
            }
            if or
                && matches!(ty, DataType::Bool | DataType::UInt8)
                && let Some(mask) = unsigned_or_mask(expr, block)
            {
                return Ok(Column::new(Arc::new(ColumnBuffer::from_u8(ty, mask)?)));
            }
            if matches!(ty, DataType::Bool | DataType::UInt8)
                && let Some((register, lo, hi)) = float_bounds(left, right)
                && let Some((buffer, selection)) = block.column(register)?.buffer()
                && !buffer.data_type().holds_null()
                && let ColumnView::Float64(values) = buffer.view().values
            {
                let input = FloatInput::Buffer(values, selection);
                let mask = if or {
                    map_float(input, rows, |v| u8::from((lo <= v) | (v <= hi)))
                } else {
                    map_float(input, rows, |v| u8::from((lo <= v) & (v <= hi)))
                };
                return Ok(Column::new(Arc::new(ColumnBuffer::from_u8(ty, mask)?)));
            }
            connective(or, left, right, ty, block, ctx)
        }
        EvalExpr::Logic { op, call, args } => {
            let columns = args
                .iter()
                .zip(call.arg_types())
                .map(|(expr, ty)| eval_block(expr, ty, block, ctx))
                .collect::<Result<Vec<_>>>()?;
            logic(*op, &columns, ty, rows)
        }
        EvalExpr::IsNull(operand) => {
            let Ok(operand_type) = expression_type(operand, block) else {
                return eval_fallback(expr, ty, block, ctx);
            };
            let operand = eval_block(operand, &operand_type, block, ctx)?;
            null_test(&operand, false, ty)
        }
        EvalExpr::NotNull(operand) => {
            let Ok(operand_type) = expression_type(operand, block) else {
                return eval_fallback(expr, ty, block, ctx);
            };
            let operand = eval_block(operand, &operand_type, block, ctx)?;
            null_test(&operand, true, ty)
        }
        EvalExpr::InList {
            negated,
            subject,
            set,
            items,
            ..
        } if items.is_empty() && matches!(subject.as_ref(), EvalExpr::Tuple(_)) => {
            if let EvalExpr::Tuple(subjects) = subject.as_ref()
                && let Some(result) = typed_tuple_in_list(subjects, set, *negated, ty, block, ctx)?
            {
                return Ok(result);
            }
            eval_fallback(expr, ty, block, ctx)
        }
        EvalExpr::InList {
            negated,
            subject,
            set,
            items,
            ..
        } if items.is_empty()
            && matches!(
                subject.as_ref(),
                EvalExpr::Column(_)
                    | EvalExpr::Func { .. }
                    | EvalExpr::Arith { .. }
                    | EvalExpr::Cast { .. }
            ) =>
        {
            let Ok(subject_type) = expression_type(subject, block) else {
                return eval_fallback(expr, ty, block, ctx);
            };
            let subject = eval_block(subject, &subject_type, block, ctx)?;
            if let Some(result) = typed_in_list(&subject, set, *negated, ty)? {
                return Ok(result);
            }
            let mut output = ColumnBuffer::new(ty);
            output.reserve(rows);
            for row in 0..rows {
                let value = subject.value(row)?;
                let matches =
                    (!value.is_null()).then(|| crate::eval::contains(set, &value) != *negated);
                push_truth(&mut output, matches)?;
            }
            Ok(Column::new(Arc::new(output)))
        }
        EvalExpr::Between {
            negated,
            subject,
            low,
            high,
            ge,
            le,
        } => {
            let subject_type = ge.arg_types()[0].clone();
            let subject = eval_block(subject, &subject_type, block, ctx)?;
            let low = eval_block(low, &ge.arg_types()[1], block, ctx)?;
            let high = eval_block(high, &le.arg_types()[1], block, ctx)?;
            if matches!(ty, DataType::UInt8 | DataType::Bool)
                && matches!(
                    subject_type,
                    DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
                )
                && number_kind(low.data_type()) == Some(NumberKind::Unsigned)
                && number_kind(high.data_type()) == Some(NumberKind::Unsigned)
                && let Some(lower) = low.constant_value().and_then(Value::as_u64)
                && let Some(upper) = high.constant_value().and_then(Value::as_u64)
                && let Some(values) = uint_input(&subject)
            {
                let mask = map_uint(values, rows, |value| {
                    u8::from((value >= lower && value <= upper) != *negated)
                });
                return Ok(Column::new(Arc::new(ColumnBuffer::from_u8(ty, mask)?)));
            }
            let above_type = comparison_bool_type(ge.result_type());
            let below_type = comparison_bool_type(le.result_type());
            let above = comparison(
                ComparisonOp::GreaterOrEquals,
                false,
                ge,
                &subject,
                &low,
                &above_type,
                rows,
            )?;
            let below = comparison(
                ComparisonOp::LessOrEquals,
                false,
                le,
                &subject,
                &high,
                &below_type,
                rows,
            )?;
            let mut output = ColumnBuffer::new(ty);
            output.reserve(rows);
            for row in 0..rows {
                let value = and3(above.truth(row), below.truth(row));
                push_truth(&mut output, value.map(|value| value != *negated))?;
            }
            Ok(Column::new(Arc::new(output)))
        }
        EvalExpr::NullIf { left, right, call } => {
            let left_type = call.arg_types()[0].clone();
            let left = eval_block(left, &left_type, block, ctx)?;
            if left_type == DataType::UInt8
                && ty.remove_nullable() == &DataType::UInt8
                && ty.is_nullable()
                && let EvalExpr::Literal(Value::UInt64(bound)) = right.as_ref()
                && matches!(
                    call.arg_types()[1],
                    DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
                )
                && let Column::Buffer {
                    values,
                    selection: RowSelection::All,
                } = &left
                && let ColumnView::UInt8(bytes) = values.view().values
            {
                // Keep the evaluated byte column when it belongs to this expression. The
                // equality result is already the null map of NULLIF.
                let nulls = bytes
                    .iter()
                    .map(|&v| u8::from(u64::from(v) == *bound))
                    .collect();
                let Column::Buffer { values, .. } = left else {
                    unreachable!()
                };
                let values = Arc::unwrap_or_clone(values);
                return Ok(Column::new(Arc::new(values.with_numeric_nulls(nulls)?)));
            }
            if left_type == DataType::Float64
                && ty.remove_nullable() == &DataType::Float64
                && ty.is_nullable()
                && let EvalExpr::Literal(lit) = right.as_ref()
                && (call.arg_types()[1] == DataType::Float64 || call.arg_types()[1].is_integer())
                && let Some(bound) = exact_f64_literal(lit)
                && let Some((slice, None)) = dense_float_with_nulls(&left)
            {
                let nulls = slice.iter().map(|&v| u8::from(v == bound)).collect();
                if let Column::Buffer {
                    values,
                    selection: RowSelection::All,
                } = left
                {
                    let values = Arc::unwrap_or_clone(values);
                    return Ok(Column::new(Arc::new(values.with_numeric_nulls(nulls)?)));
                }
                return Ok(Column::new(Arc::new(
                    ColumnBuffer::from_f64(slice.to_vec()).with_numeric_nulls(nulls)?,
                )));
            }
            let right = eval_block(right, &call.arg_types()[1], block, ctx)?;
            let equal = comparison(
                ComparisonOp::Equals,
                false,
                call,
                &left,
                &right,
                call.result_type(),
                rows,
            )?;
            if let Some(masked) = masked_numeric(&left, &equal, ty, true)? {
                return Ok(masked);
            }
            let mut output = ColumnBuffer::new(ty);
            output.reserve(rows);
            for row in 0..rows {
                if equal.truth(row) == Some(true) {
                    output.push_default();
                } else {
                    output.push_column_row(&left, row)?;
                }
            }
            Ok(Column::new(Arc::new(output)))
        }
        EvalExpr::ScalarSubquery(id)
        | EvalExpr::InSubquery { id, .. }
        | EvalExpr::InSubqueryRow { id, .. }
            if ctx.subquery_uses_row(*id) =>
        {
            eval_fallback(expr, ty, block, ctx)
        }
        EvalExpr::InSubquery {
            negated,
            subject,
            id,
        } => {
            let Ok(subject_type) = expression_type(subject, block) else {
                return eval_fallback(expr, ty, block, ctx);
            };
            let subject = eval_block(subject, &subject_type, block, ctx)?;
            if let Some(found) = ctx.eval_in_subquery_column(*id, &subject, *negated, ty)? {
                return Ok(found);
            }
            let mut output = ColumnBuffer::new(ty);
            output.reserve(rows);
            for row in 0..rows {
                let probe = subject.value(row)?;
                let found = ctx.eval_in_subquery(*id, &probe, &[])?;
                push_truth(&mut output, found.map(|found| found != *negated))?;
            }
            Ok(Column::new(Arc::new(output)))
        }
        EvalExpr::InSubqueryRow {
            negated,
            subjects,
            id,
        } => {
            let Ok(subject_types) = subjects
                .iter()
                .map(|subject| expression_type(subject, block))
                .collect::<Result<Vec<_>>>()
            else {
                return eval_fallback(expr, ty, block, ctx);
            };
            let columns = subjects
                .iter()
                .zip(&subject_types)
                .map(|(subject, subject_ty)| eval_block(subject, subject_ty, block, ctx))
                .collect::<Result<Vec<_>>>()?;
            if let Some(result) = ctx.eval_in_subquery_columns(*id, &columns, *negated, ty)? {
                return Ok(result);
            }
            let mut output = ColumnBuffer::new(ty);
            output.reserve(rows);
            let mut probe = Vec::with_capacity(columns.len());
            for row in 0..rows {
                probe.clear();
                for column in &columns {
                    probe.push(column.value(row)?);
                }
                let found = ctx.eval_in_subquery_row(*id, &probe, &[])?;
                push_truth(&mut output, found.map(|found| found != *negated))?;
            }
            Ok(Column::new(Arc::new(output)))
        }
        EvalExpr::ScalarSubquery(id) => {
            let value = ctx.eval_scalar_subquery(*id, &[])?;
            Ok(Column::constant(ty.clone(), value, rows))
        }
        EvalExpr::Case {
            operand,
            whens,
            else_expr,
            ..
        } => case_block(
            operand.as_deref(),
            whens,
            else_expr.as_deref(),
            ty,
            block,
            ctx,
        ),
        EvalExpr::Like {
            prepared: Some(matcher),
            subject,
            call,
            ..
        } if matches!(subject.as_ref(), EvalExpr::Column(_))
            && call.arg_types()[0].base().is_string_or_fixed_string() =>
        {
            let column = eval_block(subject, &call.arg_types()[0], block, ctx)?;
            if matches!(ty, DataType::UInt8 | DataType::Bool)
                && matches!(
                    column.data_type(),
                    DataType::String | DataType::FixedString(_)
                )
            {
                let matches =
                    |bytes: &[u8]| u8::from(matcher.matches(bytes) != call.source().negated);
                let flags = match column.map_string_cycles(|_, bytes| Ok(matches(bytes)))? {
                    Some(flags) => flags,
                    None => matcher
                        .substring_mask(&column, call.source().negated)
                        .unwrap_or_else(|| {
                            let read = column.string_reader();
                            (0..rows)
                                .map(|i| matches(read(i).expect("binary pattern input")))
                                .collect()
                        }),
                };
                return Ok(Column::new(Arc::new(ColumnBuffer::from_u8(ty, flags)?)));
            }
            let mut output = ColumnBuffer::new(ty);
            output.reserve(rows);
            for row in 0..rows {
                if column.is_null(row) {
                    output.push_default();
                } else {
                    let bytes = column
                        .as_bytes(row)
                        .ok_or_else(|| Error::internal("missing string bytes"))?;
                    push_truth(
                        &mut output,
                        Some(matcher.matches(bytes) != call.source().negated),
                    )?;
                }
            }
            Ok(Column::new(Arc::new(output)))
        }
        EvalExpr::Coalesce(items) => {
            if matches!(ty, DataType::Float64 | DataType::UInt64 | DataType::Int64)
                && let Some(column) = coalesce_numeric_block(items, ty, block, ctx)?
            {
                return Ok(column);
            }
            let mut remaining = (0..rows as u32).collect::<Vec<_>>();
            let mut positions = vec![(usize::MAX, 0); rows];
            let mut branches = Vec::with_capacity(items.len());
            for item in items {
                if remaining.is_empty() {
                    break;
                }
                let item_type = match expression_type(item, block) {
                    Ok(item_ty) => item_ty,
                    Err(_) if matches!(item, EvalExpr::Literal(_)) => ty.make_nullable(),
                    Err(_) => return eval_fallback(expr, ty, block, ctx),
                };
                let selected = if remaining.len() == rows {
                    block.clone()
                } else {
                    block.selected(RowSelection::indices(remaining.clone()))?
                };
                let column = eval_block(item, &item_type, &selected, ctx)?;
                let mut next = Vec::new();
                for (position, &row) in remaining.iter().enumerate() {
                    if column.is_null(position) {
                        next.push(row);
                    } else {
                        positions[row as usize] = (branches.len(), position);
                    }
                }
                if branches.is_empty() && next.is_empty() && column.data_type() == ty {
                    return Ok(column);
                }
                branches.push(column);
                remaining = next;
            }
            let mut output = ColumnBuffer::new(ty);
            output.reserve(rows);
            for (branch, position) in positions {
                if branch == usize::MAX {
                    output.push_default();
                } else {
                    let column = &branches[branch];
                    if column.data_type() == ty {
                        output.push_column_row(column, position)?;
                    } else {
                        // A nullable branch can supply a non-nullable COALESCE result.
                        output.push(column.value(position)?)?;
                    }
                }
            }
            Ok(Column::new(Arc::new(output)))
        }
        EvalExpr::HigherOrderFunc { .. } => {
            if let Some(column) = fixed_array_reduction(expr, true, ty, block, ctx)? {
                return Ok(column);
            }
            if let Some(column) = arrays::predicate(expr, ty, block)? {
                return Ok(column);
            }
            eval_fallback(expr, ty, block, ctx)
        }
        EvalExpr::Func { kernel, args, .. } => {
            if let Some(column) = fused_masked_unsigned_cast(kernel.as_ref(), args, ty, block)? {
                return Ok(column);
            }
            if let Some(column) = fused_scaled_float_to_int(kernel.as_ref(), args, ty, block)? {
                return Ok(column);
            }
            if let [arg] = args.as_slice()
                && *ty == DataType::Float64
                && matches!(kernel.signature(), Some(("abs", [DataType::Float64], _)))
            {
                let input = eval_block(arg, &DataType::Float64, block, ctx)?;
                match input.into_unique_f64_vec() {
                    Ok(mut values) => {
                        for value in &mut values {
                            *value = value.abs();
                        }
                        return Ok(Column::new(Arc::new(ColumnBuffer::from_f64(values))));
                    }
                    Err(input) => {
                        if let Some(values) = dense_f64(&input) {
                            let output = values.iter().map(|value| value.abs()).collect();
                            return Ok(Column::new(Arc::new(ColumnBuffer::from_f64(output))));
                        }
                        return kernel.call_block(&[input], rows, ty, ctx);
                    }
                }
            }
            if let [
                EvalExpr::Arith {
                    op: op @ (ArithmeticOp::Multiply | ArithmeticOp::Divide),
                    left,
                    right,
                    call,
                },
            ] = args.as_slice()
                && *ty == DataType::Float64
                && let Some((
                    name @ ("round" | "round_even" | "roundbankers" | "floor" | "ceil" | "ceiling"
                    | "trunc" | "truncate"),
                    [DataType::Float64],
                    _,
                )) = kernel.signature()
                && let (EvalExpr::Column(register), EvalExpr::Literal(factor)) =
                    (left.as_ref(), right.as_ref())
                && let [DataType::Float64, factor_type] = call.arg_types()
                && number_kind(factor_type).is_some()
                && let Some(factor) = exact_f64_literal(factor)
                && (*op == ArithmeticOp::Multiply || factor != 0.0)
                && let column = block.column(*register)?
                && column.data_type() == &DataType::Float64
                && let Some(values) = dense_f64(column)
            {
                // Keep the Float64 scaled value in registers until rounding it, avoiding an
                // intermediate 8-byte-per-row allocation for both `*` and `/`.
                let rounded = match (*op, name) {
                    (ArithmeticOp::Multiply, "round") => {
                        values.iter().map(|&v| (v * factor).round()).collect()
                    }
                    (ArithmeticOp::Multiply, "round_even" | "roundbankers") => values
                        .iter()
                        .map(|&v| (v * factor).round_ties_even())
                        .collect(),
                    (ArithmeticOp::Multiply, "floor") => {
                        values.iter().map(|&v| (v * factor).floor()).collect()
                    }
                    (ArithmeticOp::Multiply, "ceil" | "ceiling") => {
                        values.iter().map(|&v| (v * factor).ceil()).collect()
                    }
                    (ArithmeticOp::Multiply, _) => {
                        values.iter().map(|&v| (v * factor).trunc()).collect()
                    }
                    (ArithmeticOp::Divide, "round") => {
                        values.iter().map(|&v| (v / factor).round()).collect()
                    }
                    (ArithmeticOp::Divide, "round_even" | "roundbankers") => values
                        .iter()
                        .map(|&v| (v / factor).round_ties_even())
                        .collect(),
                    (ArithmeticOp::Divide, "floor") => {
                        values.iter().map(|&v| (v / factor).floor()).collect()
                    }
                    (ArithmeticOp::Divide, "ceil" | "ceiling") => {
                        values.iter().map(|&v| (v / factor).ceil()).collect()
                    }
                    (ArithmeticOp::Divide, _) => {
                        values.iter().map(|&v| (v / factor).trunc()).collect()
                    }
                    _ => unreachable!(),
                };
                return Ok(Column::new(Arc::new(ColumnBuffer::from_f64(rounded))));
            }
            if let Some((name, _, _)) = kernel.signature() {
                if name.eq_ignore_ascii_case("json_extract_int")
                    && *ty == DataType::Int64
                    && args.len() >= 2
                    && let Some(column) =
                        constructed_json_extract_int(&args[0], &args[1..], block, ctx)?
                {
                    return Ok(column);
                }
                if name == "json_has_path"
                    && *ty == DataType::UInt8
                    && args.len() >= 2
                    && let Some(column) =
                        constructed_json_has_path(&args[0], &args[1..], block, ctx)?
                {
                    return Ok(column);
                }
                if name == "json_length"
                    && *ty == DataType::UInt64
                    && !args.is_empty()
                    && let Some(column) = constructed_json_length(&args[0], &args[1..], block, ctx)?
                {
                    return Ok(column);
                }
                if name == "is_valid_json"
                    && *ty == DataType::UInt8
                    && let [doc] = args.as_slice()
                    && let Some(column) = constructed_json_valid(doc, block, ctx)?
                {
                    return Ok(column);
                }
                if name == "to_uuid"
                    && *ty == DataType::Uuid
                    && let [doc] = args.as_slice()
                    && let Some(column) = constructed_uuid_from_padded_uint(doc, block, ctx)?
                {
                    return Ok(column);
                }
                if name == "concat"
                    && *ty == DataType::String
                    && let Some(column) = fused_concat_padded_uint(args, block, ctx)?
                {
                    return Ok(column);
                }
                if matches!(name, "left_pad" | "right_pad")
                    && *ty == DataType::String
                    && let Some(column) = fused_standalone_padded_uint(name, args, block, ctx)?
                {
                    return Ok(column);
                }
            }
            if let [
                EvalExpr::Func {
                    kernel: inner,
                    args: inputs,
                    ..
                },
                EvalExpr::Literal(Value::String(key)),
            ] = args.as_slice()
                && let Some((name, _, _)) = kernel.signature()
                && let Some((constructor, types, _)) = inner.signature()
            {
                if constructor == "concat"
                    && matches!(name, "json_extract_string" | "json_extract_float")
                    && let Some(column) = constructed_json_field(name, inputs, key, block)?
                {
                    return Ok(column);
                }
                if constructor == "map"
                    && name == "map_contains_key"
                    && *ty == DataType::UInt8
                    && let Some((_, [DataType::Map(map), DataType::String], _)) = kernel.signature()
                    && map.key == DataType::String
                    && inputs.len() == types.len()
                    && inputs
                        .as_chunks::<2>()
                        .0
                        .iter()
                        .zip(types.as_chunks::<2>().0)
                        .all(|(args, ts)| {
                            ts[0] == map.key
                                && ts[1] == map.value
                                && matches!(&args[1], EvalExpr::Literal(_) | EvalExpr::Column(_))
                        })
                {
                    let mut mask = vec![0; rows];
                    for pair in inputs.as_chunks::<2>().0 {
                        let key_column = eval_block(&pair[0], &DataType::String, block, ctx)?;
                        if let Some(value) = key_column.constant_value() {
                            if value.as_bytes() == Some(key) {
                                mask.fill(1);
                            }
                        } else {
                            let read = key_column.string_reader();
                            for (row, found) in mask.iter_mut().enumerate() {
                                *found |= u8::from(read(row) == Some(key));
                            }
                        }
                    }
                    return Ok(Column::new(Arc::new(ColumnBuffer::from_u8(ty, mask)?)));
                }
            }
            if let [
                EvalExpr::Case {
                    operand: None,
                    whens,
                    else_expr: Some(otherwise),
                    ..
                },
            ] = args.as_slice()
                && let [arm] = whens.as_slice()
                && arm.cmp.is_none()
                && let Some(column) =
                    parse_unsigned_case(kernel.as_ref(), arm, otherwise, ty, block, ctx)?
            {
                return Ok(column);
            }
            if matches!(
                args.as_slice(),
                [
                    EvalExpr::Func { .. },
                    EvalExpr::Literal(_),
                    EvalExpr::Literal(_)
                ]
            ) && let Some(output) = hex_slice(kernel.as_ref(), args, ty, block, ctx)?
            {
                return Ok(output);
            }
            if let Some(column) = arrays::reduce(kernel.as_ref(), args, ty, block, ctx)? {
                return Ok(column);
            }
            if let [arg] = args.as_slice()
                && *ty == DataType::UInt64
                && let Some(utf8) = kernel.signature().and_then(|(name, types, _)| {
                    if types == [DataType::String] {
                        if name.eq_ignore_ascii_case("length_utf8") {
                            Some(true)
                        } else if name.eq_ignore_ascii_case("length")
                            || name.eq_ignore_ascii_case("octet_length")
                            || name.eq_ignore_ascii_case("byte_size")
                        {
                            Some(false)
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                })
                && let Some(lengths) = concat_string_lengths(arg, block, utf8)?
            {
                return Ok(lengths);
            }
            if let [
                EvalExpr::Func {
                    kernel: inner,
                    args: inputs,
                    ..
                },
            ] = args.as_slice()
                && kernel.is_string_length()
                && let Some(slice) = inner.slice_length()
                && let Some((_, types, _)) = inner.signature()
            {
                let columns = inputs
                    .iter()
                    .zip(types)
                    .map(|(e, t)| eval_block(e, t, block, ctx))
                    .collect::<Result<Vec<_>>>()?;
                return slice.block_lengths(&columns);
            }
            if let [mapped @ EvalExpr::HigherOrderFunc { .. }] = args.as_slice()
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| name.eq_ignore_ascii_case("array_sum"))
                && let Some(column) = fixed_array_reduction(mapped, false, ty, block, ctx)?
            {
                return Ok(column);
            }
            if let Some(column) = constructed_map_element(kernel.as_ref(), args, ty, block, ctx)? {
                return Ok(column);
            }
            if let Some(column) = split_element(kernel.as_ref(), args, ty, block, ctx)? {
                return Ok(column);
            }
            let signature = kernel.signature().map(|(_, types, _)| types);
            let args = args
                .iter()
                .enumerate()
                .map(|(i, arg)| match signature.and_then(|types| types.get(i)) {
                    Some(ty) => eval_block(arg, ty, block, ctx),
                    None => eval_block_auto(arg, block, ctx),
                })
                .collect::<Result<Vec<_>>>()?;
            if let Some((_, prefix)) = constant_string_prefix(expr)
                && let Some((buffer, selection)) = args[0].buffer()
            {
                if args[0].data_type() == &DataType::String
                    && matches!(ty, DataType::UInt8 | DataType::Bool)
                    && let Some(mask) = args[0]
                        .map_string_cycles(|_, text| Ok(u8::from(text.starts_with(prefix))))?
                {
                    return Ok(Column::new(Arc::new(ColumnBuffer::from_u8(ty, mask)?)));
                }
                let view = buffer.view();
                if matches!(
                    view.values,
                    ColumnView::Strings { .. } | ColumnView::Fixed { .. }
                ) {
                    let mask = in_list_mask(&view, selection, rows, false, ty, |row| {
                        view.values
                            .as_bytes(row)
                            .is_some_and(|text| text.starts_with(prefix))
                    })?;
                    return Ok(Column::new(Arc::new(mask)));
                }
            }
            kernel.call_block(&args, rows, ty, ctx)
        }
        _ => eval_fallback(expr, ty, block, ctx),
    }
}
fn eval_fallback(
    expr: &EvalExpr,
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Column> {
    let mut output = ColumnBuffer::new(ty);
    output.reserve(block.rows());
    let mut scratch = vec![Value::Null; block.schema().len()];
    for row in 0..block.rows() {
        block.fill_row(row, &mut scratch)?;
        output.push(crate::eval::eval(expr, &scratch, ctx)?)?;
    }
    Ok(Column::new(Arc::new(output)))
}

pub fn expression_type(expr: &EvalExpr, block: &Block) -> Result<DataType> {
    match expr {
        EvalExpr::Column(register) => block
            .schema()
            .types()
            .get(*register)
            .cloned()
            .ok_or_else(|| Error::internal("column register index out of range")),
        EvalExpr::Literal(value) => literal_value_type(value),
        EvalExpr::Now(kind) => Ok(match kind {
            NowKind::Date => DataType::Date,
            NowKind::Time => DataType::Time,
            NowKind::Timestamp => DataType::DateTime(None),
        }),
        EvalExpr::Unary { call, .. } => Ok(call.result_type().clone()),
        EvalExpr::Arith { call, .. } => Ok(call.result_type().clone()),
        EvalExpr::Compare {
            null_safe, call, ..
        } => Ok(if *null_safe {
            DataType::UInt8
        } else {
            call.result_type().clone()
        }),
        EvalExpr::Between { ge, le, .. } => Ok(
            if ge.result_type().holds_null() || le.result_type().holds_null() {
                DataType::UInt8.make_nullable()
            } else {
                DataType::UInt8
            },
        ),
        EvalExpr::Logic { call, .. } => Ok(call.result_type().clone()),
        EvalExpr::Like { call, .. } => Ok(call.result_type().clone()),
        EvalExpr::Concat { left, right } => Ok(
            if expression_type(left, block).map_or(true, |ty| ty.holds_null())
                || expression_type(right, block).map_or(true, |ty| ty.holds_null())
            {
                DataType::String.make_nullable()
            } else {
                DataType::String
            },
        ),
        EvalExpr::And(left, right) | EvalExpr::Or(left, right) => Ok(
            if expression_type(left, block).map_or(true, |ty| ty.holds_null())
                || expression_type(right, block).map_or(true, |ty| ty.holds_null())
            {
                DataType::UInt8.make_nullable()
            } else {
                DataType::UInt8
            },
        ),
        EvalExpr::IsNull(_) | EvalExpr::NotNull(_) | EvalExpr::Exists { .. } => Ok(DataType::UInt8),
        EvalExpr::InSubquery { subject, .. } => {
            let subject = expression_type(subject, block)?;
            Ok(
                if matches!(
                    subject.remove_low_cardinality_recursive(),
                    DataType::Nullable(_)
                ) {
                    DataType::UInt8.make_nullable()
                } else {
                    DataType::UInt8
                },
            )
        }
        EvalExpr::InSubqueryRow { subjects, .. } => {
            let nullable = subjects.iter().try_fold(false, |nullable, subject| {
                Ok::<_, Error>(
                    nullable
                        || matches!(
                            expression_type(subject, block)?.remove_low_cardinality_recursive(),
                            DataType::Nullable(_)
                        ),
                )
            })?;
            Ok(if nullable {
                DataType::UInt8.make_nullable()
            } else {
                DataType::UInt8
            })
        }
        EvalExpr::Cast { caster, .. } => Ok(caster.result_type().clone()),
        EvalExpr::InList { return_type, .. }
        | EvalExpr::Case { return_type, .. }
        | EvalExpr::HigherOrderFunc { return_type, .. } => Ok(return_type.clone()),
        EvalExpr::Func { kernel, .. } => kernel
            .result_type()
            .cloned()
            .ok_or_else(|| Error::internal("bound scalar function has no block result type")),
        // Binding retains only reachable arguments. The last one carries the result nullability.
        EvalExpr::Coalesce(items) => items
            .last()
            .ok_or_else(|| Error::internal("empty coalesce"))
            .and_then(|item| expression_type(item, block)),
        EvalExpr::NullIf { call, .. } => Ok(call.arg_types()[0].make_nullable()),
        EvalExpr::Tuple(items) => {
            let elements = items
                .iter()
                .map(|item| expression_type(item, block))
                .collect::<Result<Vec<_>>>()?;
            DataType::tuple(elements, None)
        }
        EvalExpr::Array(items) => {
            let elem = match items.first() {
                Some(first) => expression_type(first, block)?,
                None => DataType::Nothing,
            };
            Ok(DataType::Array(Arc::new(elem)))
        }
        _ => Err(Error::internal(
            "expression type is not carried by its IR node",
        )),
    }
}

fn comparison_bool_type(ty: &DataType) -> DataType {
    if ty.holds_null() {
        DataType::UInt8.make_nullable()
    } else {
        DataType::UInt8
    }
}

fn literal_value_type(value: &Value) -> Result<DataType> {
    match value {
        Value::Null => Ok(DataType::Nothing.make_nullable()),
        Value::UInt64(_) => Ok(DataType::UInt64),
        Value::Int64(_) => Ok(DataType::Int64),
        Value::UInt128(_) => Ok(DataType::UInt128),
        Value::Int128(_) => Ok(DataType::Int128),
        Value::UInt256(_) => Ok(DataType::UInt256),
        Value::Int256(_) => Ok(DataType::Int256),
        Value::Float64(_) => Ok(DataType::Float64),
        Value::String(_) => Ok(DataType::String),
        Value::Tuple(items) => {
            let elements = items
                .iter()
                .map(literal_value_type)
                .collect::<Result<Vec<_>>>()?;
            DataType::tuple(elements, None)
        }
        Value::Array(items) => {
            let elem = match items.first() {
                Some(first) => literal_value_type(first)?,
                None => DataType::Nothing,
            };
            Ok(DataType::Array(Arc::new(elem)))
        }
        _ => Err(Error::internal(
            "literal type is not carried by its IR node",
        )),
    }
}
