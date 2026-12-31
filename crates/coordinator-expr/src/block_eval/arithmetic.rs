/*!
 * Dense and native block arithmetic kernels, including in-place Float64 chains.
 */

use super::numeric::{
    FloatInput, NumberKind, UIntInput, binary_float, binary_uint, dense_f64,
    dense_float_with_nulls, float_constant, float_input, map_remainders, number, number_kind,
    uint_at, uint_input,
};
use super::*;

/**
 * Reuse a uniquely-owned temporary `Float64` buffer in place for non-null binary float
 * arithmetic (`+`, `-`, `*`, `/`), avoiding per-node scratch allocations in expression chains.
 */
fn inplace_f64_arithmetic(
    op: ArithmeticOp,
    ty: &DataType,
    left: Column,
    right: Column,
) -> std::result::Result<Column, (Column, Column)> {
    if *ty != DataType::Float64
        || !matches!(
            op,
            ArithmeticOp::Plus
                | ArithmeticOp::Minus
                | ArithmeticOp::Multiply
                | ArithmeticOp::Divide
        )
        || left.data_type().holds_null()
        || right.data_type().holds_null()
    {
        return Err((left, right));
    }
    let left = match left.into_unique_f64_vec() {
        Ok(mut values) => {
            if let Some(constant) = float_constant(&right) {
                match op {
                    ArithmeticOp::Plus => values.iter_mut().for_each(|x| *x += constant),
                    ArithmeticOp::Minus => values.iter_mut().for_each(|x| *x -= constant),
                    ArithmeticOp::Multiply => values.iter_mut().for_each(|x| *x *= constant),
                    ArithmeticOp::Divide => values.iter_mut().for_each(|x| *x /= constant),
                    _ => unreachable!(),
                }
                return Ok(Column::new(Arc::new(ColumnBuffer::from_f64(values))));
            }
            if let Some(rhs) = dense_f64(&right) {
                match op {
                    ArithmeticOp::Plus => {
                        for (x, &y) in values.iter_mut().zip(rhs) {
                            *x += y;
                        }
                    }
                    ArithmeticOp::Minus => {
                        for (x, &y) in values.iter_mut().zip(rhs) {
                            *x -= y;
                        }
                    }
                    ArithmeticOp::Multiply => {
                        for (x, &y) in values.iter_mut().zip(rhs) {
                            *x *= y;
                        }
                    }
                    ArithmeticOp::Divide => {
                        for (x, &y) in values.iter_mut().zip(rhs) {
                            *x /= y;
                        }
                    }
                    _ => unreachable!(),
                }
                return Ok(Column::new(Arc::new(ColumnBuffer::from_f64(values))));
            }
            Column::new(Arc::new(ColumnBuffer::from_f64(values)))
        }
        Err(left) => left,
    };
    let right = match right.into_unique_f64_vec() {
        Ok(mut values) => {
            if let Some(constant) = float_constant(&left) {
                match op {
                    ArithmeticOp::Plus => values.iter_mut().for_each(|y| *y += constant),
                    ArithmeticOp::Minus => values.iter_mut().for_each(|y| *y = constant - *y),
                    ArithmeticOp::Multiply => values.iter_mut().for_each(|y| *y *= constant),
                    ArithmeticOp::Divide => values.iter_mut().for_each(|y| *y = constant / *y),
                    _ => unreachable!(),
                }
                return Ok(Column::new(Arc::new(ColumnBuffer::from_f64(values))));
            }
            if let Some(lhs) = dense_f64(&left) {
                match op {
                    ArithmeticOp::Plus => {
                        for (y, &x) in values.iter_mut().zip(lhs) {
                            *y += x;
                        }
                    }
                    ArithmeticOp::Minus => {
                        for (y, &x) in values.iter_mut().zip(lhs) {
                            *y = x - *y;
                        }
                    }
                    ArithmeticOp::Multiply => {
                        for (y, &x) in values.iter_mut().zip(lhs) {
                            *y *= x;
                        }
                    }
                    ArithmeticOp::Divide => {
                        for (y, &x) in values.iter_mut().zip(lhs) {
                            *y = x / *y;
                        }
                    }
                    _ => unreachable!(),
                }
                return Ok(Column::new(Arc::new(ColumnBuffer::from_f64(values))));
            }
            Column::new(Arc::new(ColumnBuffer::from_f64(values)))
        }
        Err(right) => right,
    };
    Err((left, right))
}
fn dense_arithmetic(
    op: ArithmeticOp,
    ty: &DataType,
    left: &Column,
    right: &Column,
    rows: usize,
) -> Result<Option<Column>> {
    if ty == &DataType::Int64
        && left.data_type() == &DataType::UInt64
        && let Some((buffer, selection)) = left.buffer()
        && let ColumnView::UInt64(values) = buffer.view().values
    {
        let operation = match op {
            ArithmeticOp::Minus => i64::wrapping_sub,
            ArithmeticOp::Plus => i64::wrapping_add,
            ArithmeticOp::Multiply => i64::wrapping_mul,
            _ => return Ok(None),
        };
        let numbers = if let Some(k) = right
            .constant_value()
            .and_then(|v| v.as_i64().or_else(|| v.as_u64().map(|v| v as i64)))
        {
            match selection.contiguous(values) {
                Some(values) => values.iter().map(|&n| operation(n as i64, k)).collect(),
                None => (0..rows)
                    .map(|r| operation(values[selection.source_row(r)] as i64, k))
                    .collect(),
            }
        } else if let Some((b, bsel)) = right.buffer()
            && !right.data_type().holds_null()
            && let ColumnView::Int32(b) = b.view().values
            && let (Some(values), Some(b)) = (selection.contiguous(values), bsel.contiguous(b))
        {
            values
                .iter()
                .zip(b)
                .map(|(&x, &y)| operation(x as i64, i64::from(y)))
                .collect()
        } else {
            return Ok(None);
        };
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_i64(numbers)))));
    }
    if ty == &DataType::Int64
        && left.data_type() == ty
        && let Some((a, sa)) = left.buffer()
        && let ColumnView::Int64(x) = a.view().values
    {
        let operation = match op {
            ArithmeticOp::Minus => i64::wrapping_sub,
            ArithmeticOp::Plus => i64::wrapping_add,
            ArithmeticOp::Multiply => i64::wrapping_mul,
            _ => return Ok(None),
        };
        let values = if let Some(k) = right
            .constant_value()
            .and_then(|v| v.as_i64().or_else(|| v.as_u64().map(|v| v as i64)))
        {
            match sa.contiguous(x) {
                Some(x) => x.iter().map(|&n| operation(n, k)).collect(),
                None => (0..rows)
                    .map(|r| operation(x[sa.source_row(r)], k))
                    .collect(),
            }
        } else if right.data_type() == ty
            && let Some((b, sb)) = right.buffer()
            && let ColumnView::Int64(y) = b.view().values
        {
            match (sa.contiguous(x), sb.contiguous(y)) {
                (Some(x), Some(y)) => x.iter().zip(y).map(|(&a, &b)| operation(a, b)).collect(),
                _ => (0..rows)
                    .map(|r| operation(x[sa.source_row(r)], y[sb.source_row(r)]))
                    .collect(),
            }
        } else {
            return Ok(None);
        };
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_i64(values)))));
    }
    // Narrow signed/unsigned column combined with a constant (e.g., `(id - 1) % 4 + 1`,
    // `CAST(floor(value / 100) AS INTEGER) - 5`, or `to_int16(floor(value / 50)) - 10`).
    if matches!(ty, DataType::Int16 | DataType::Int32 | DataType::Int64)
        && !left.data_type().holds_null()
        && let Some(k) = right
            .constant_value()
            .and_then(|v| v.as_i64().or_else(|| v.as_u64().map(|u| u as i64)))
        && let Some((a, sa)) = left.buffer()
        && a.view().nulls.is_none()
    {
        let operation = match op {
            ArithmeticOp::Minus => i64::wrapping_sub,
            ArithmeticOp::Plus => i64::wrapping_add,
            ArithmeticOp::Multiply => i64::wrapping_mul,
            _ => return Ok(None),
        };
        macro_rules! narrow_signed_const {
            ($slice:expr) => {{
                match (ty, sa.contiguous($slice)) {
                    (DataType::Int16, Some(xs)) => ColumnBuffer::from_i16(
                        xs.iter().map(|&n| operation(n as i64, k) as i16).collect(),
                    ),
                    (DataType::Int16, None) => ColumnBuffer::from_i16(
                        (0..rows)
                            .map(|r| operation($slice[sa.source_row(r)] as i64, k) as i16)
                            .collect(),
                    ),
                    (DataType::Int32, Some(xs)) => ColumnBuffer::from_i32(
                        xs.iter().map(|&n| operation(n as i64, k) as i32).collect(),
                    ),
                    (DataType::Int32, None) => ColumnBuffer::from_i32(
                        (0..rows)
                            .map(|r| operation($slice[sa.source_row(r)] as i64, k) as i32)
                            .collect(),
                    ),
                    (DataType::Int64, Some(xs)) => {
                        ColumnBuffer::from_i64(xs.iter().map(|&n| operation(n as i64, k)).collect())
                    }
                    (DataType::Int64, None) => ColumnBuffer::from_i64(
                        (0..rows)
                            .map(|r| operation($slice[sa.source_row(r)] as i64, k))
                            .collect(),
                    ),
                    _ => unreachable!(),
                }
            }};
        }
        let buffer = match a.view().values {
            ColumnView::Int8(xs) => Some(narrow_signed_const!(xs)),
            ColumnView::Int16(xs) => Some(narrow_signed_const!(xs)),
            ColumnView::Int32(xs) => Some(narrow_signed_const!(xs)),
            ColumnView::UInt8(xs) => Some(narrow_signed_const!(xs)),
            ColumnView::UInt16(xs) => Some(narrow_signed_const!(xs)),
            ColumnView::UInt32(xs) => Some(narrow_signed_const!(xs)),
            _ => None,
        };
        if let Some(buffer) = buffer {
            return Ok(Some(Column::new(Arc::new(buffer))));
        }
    }
    if ty.remove_nullable() == &DataType::Float64 {
        let (left, right, nulls) = if ty.is_nullable() {
            // Compute with the physical values once and combine the input null maps.
            // Masked floating-point operations cannot raise arithmetic errors.
            let (Some((a, an)), Some((b, bn))) =
                (dense_float_with_nulls(left), dense_float_with_nulls(right))
            else {
                return Ok(None);
            };
            let nulls = match (an, bn) {
                (Some(a), Some(b)) => a.iter().zip(b).map(|(x, y)| x | y).collect(),
                (Some(flags), None) | (None, Some(flags)) => flags.to_vec(),
                (None, None) => vec![0; rows],
            };
            (
                FloatInput::Buffer(a, &RowSelection::All),
                FloatInput::Buffer(b, &RowSelection::All),
                Some(nulls),
            )
        } else {
            let (Some(a), Some(b)) = (float_input(left), float_input(right)) else {
                return Ok(None);
            };
            (a, b, None)
        };
        let values = match op {
            ArithmeticOp::Plus => binary_float(left, right, rows, |a, b| a + b),
            ArithmeticOp::Minus => binary_float(left, right, rows, |a, b| a - b),
            ArithmeticOp::Multiply => binary_float(left, right, rows, |a, b| a * b),
            ArithmeticOp::Divide => binary_float(left, right, rows, |a, b| a / b),
            ArithmeticOp::Modulo => binary_float(left, right, rows, |a, b| a - (a / b).trunc() * b),
            _ => return Ok(None),
        };
        let buffer = ColumnBuffer::from_f64(values);
        let buffer = match nulls {
            Some(flags) => buffer.with_numeric_nulls(flags)?,
            None => buffer,
        };
        return Ok(Some(Column::new(Arc::new(buffer))));
    }
    if matches!(
        ty,
        DataType::Bool | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
    ) {
        let (Some(left), Some(right)) = (uint_input(left), uint_input(right)) else {
            return Ok(None);
        };
        if op == ArithmeticOp::Modulo
            && let UIntInput::Constant(divisor) = &right
            && *divisor != 0
        {
            let values = map_remainders(left, *divisor, rows, |value| value);
            return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_unsigned(
                ty, values,
            )?))));
        }
        if op == ArithmeticOp::Modulo && (0..rows).any(|row| uint_at(&right, row) == 0) {
            return Ok(None);
        }
        let values = match op {
            ArithmeticOp::Plus => binary_uint(left, right, rows, u64::wrapping_add),
            ArithmeticOp::Minus => binary_uint(left, right, rows, u64::wrapping_sub),
            ArithmeticOp::Multiply => binary_uint(left, right, rows, u64::wrapping_mul),
            ArithmeticOp::Modulo => binary_uint(left, right, rows, |a, b| a % b),
            ArithmeticOp::BitAnd => binary_uint(left, right, rows, |a, b| a & b),
            ArithmeticOp::BitOr => binary_uint(left, right, rows, |a, b| a | b),
            ArithmeticOp::BitXor => binary_uint(left, right, rows, |a, b| a ^ b),
            _ => return Ok(None),
        };
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_unsigned(
            ty, values,
        )?))));
    }
    Ok(None)
}

pub(super) fn native_arith(op: ArithmeticOp, args: &[DataType], result: &DataType) -> bool {
    if args.len() != 2 || args.iter().any(|ty| number_kind(ty).is_none()) {
        return false;
    }
    let Some(result) = number_kind(result) else {
        return false;
    };
    match op {
        ArithmeticOp::Plus | ArithmeticOp::Minus | ArithmeticOp::Multiply => true,
        ArithmeticOp::Divide => result == NumberKind::Float,
        ArithmeticOp::Modulo => {
            result == NumberKind::Float
                || (result == NumberKind::Unsigned
                    && args
                        .iter()
                        .all(|ty| number_kind(ty) == Some(NumberKind::Unsigned)))
        }
        ArithmeticOp::BitAnd | ArithmeticOp::BitOr | ArithmeticOp::BitXor => {
            result != NumberKind::Float
        }
        ArithmeticOp::IntDiv | ArithmeticOp::BitShiftLeft | ArithmeticOp::BitShiftRight => false,
    }
}

/** Multiply a converted Float64 column in one pass. A widening unsigned cast
 * preserves every input bit. Nonfinite inputs use the ordinary conversion
 * kernel so it retains control over their errors. */
/**
 * Fuse a left-associated chain of 3 or more non-null `Float64` `Plus`/`Minus` column terms
 * (`c0 + c1 - c2 + ...`) into a single in-place accumulation buffer, preserving exact
 * left-to-right IEEE-754 evaluation order while avoiding intermediate `ColumnBuffer` allocations.
 */
pub(super) fn eval_f64_additive_chain(expr: &EvalExpr, block: &Block) -> Result<Option<Column>> {
    let mut terms: Vec<(usize, bool)> = Vec::new();
    let mut cur = expr;
    while let EvalExpr::Arith {
        op: op @ (ArithmeticOp::Plus | ArithmeticOp::Minus),
        call,
        left,
        right,
    } = cur
    {
        if call.arg_types() != [DataType::Float64, DataType::Float64]
            || call.result_type() != &DataType::Float64
        {
            return Ok(None);
        }
        let EvalExpr::Column(rcol) = right.as_ref() else {
            return Ok(None);
        };
        terms.push((*rcol, *op == ArithmeticOp::Minus));
        cur = left.as_ref();
    }
    let EvalExpr::Column(first_col) = cur else {
        return Ok(None);
    };
    if terms.len() < 2 {
        return Ok(None);
    }
    terms.reverse();
    let Some((first_slice, None)) = dense_float_with_nulls(block.column(*first_col)?) else {
        return Ok(None);
    };
    let mut slices: Vec<(&[f64], bool)> = Vec::with_capacity(terms.len());
    for &(col, is_sub) in &terms {
        let Some((slice, None)) = dense_float_with_nulls(block.column(col)?) else {
            return Ok(None);
        };
        slices.push((slice, is_sub));
    }
    let mut acc = first_slice.to_vec();
    for (slice, is_sub) in slices {
        if is_sub {
            for (dst, &src) in acc.iter_mut().zip(slice) {
                *dst -= src;
            }
        } else {
            for (dst, &src) in acc.iter_mut().zip(slice) {
                *dst += src;
            }
        }
    }
    Ok(Some(Column::new(Arc::new(ColumnBuffer::from_f64(acc)))))
}

pub(super) fn scaled_unsigned_float(
    left: &EvalExpr,
    right: &EvalExpr,
    block: &Block,
) -> Option<Column> {
    let (value, factor) = match (left, right) {
        (value, EvalExpr::Literal(factor)) | (EvalExpr::Literal(factor), value) => {
            (value, factor.as_u64()?)
        }
        _ => return None,
    };
    let EvalExpr::Func { kernel, args, .. } = value else {
        return None;
    };
    let mut signature = kernel.signature()?;
    let [operand] = args.as_slice() else {
        return None;
    };
    let mut input = operand;
    if matches!(signature, ("to_uint64", [DataType::UInt32], _)) {
        let EvalExpr::Func { kernel, args, .. } = input else {
            return None;
        };
        signature = kernel.signature()?;
        let [inner] = args.as_slice() else {
            return None;
        };
        input = inner;
    }
    let narrow = match signature {
        ("to_uint32", [DataType::Float64], _) => true,
        ("to_uint64", [DataType::Float64], _) => false,
        _ => return None,
    };
    let EvalExpr::Column(index) = input else {
        return None;
    };
    let (buffer, selection) = block.column(*index).ok()?.buffer()?;
    let view = buffer.view();
    let ColumnView::Float64(values) = view.values else {
        return None;
    };
    if view.nulls.is_some() {
        return None;
    }
    let convert = |value: f64| {
        let converted = if narrow {
            u64::from(value as u32)
        } else {
            value as u64
        };
        converted.wrapping_mul(factor)
    };
    let products = if let Some(values) = selection.contiguous(values) {
        if !values.iter().all(|v| v.is_finite()) {
            return None;
        }
        values.iter().copied().map(convert).collect()
    } else {
        (0..selection.len(values.len()))
            .map(|row| {
                let value = values[selection.source_row(row)];
                value.is_finite().then(|| convert(value))
            })
            .collect::<Option<Vec<_>>>()?
    };
    Some(Column::new(Arc::new(ColumnBuffer::from_u64(products))))
}
pub(super) fn arithmetic(
    op: ArithmeticOp,
    call: &Dispatch<ArithSource>,
    left: Column,
    right: Column,
    ty: &DataType,
    rows: usize,
) -> Result<Column> {
    let (left, right) = match inplace_f64_arithmetic(op, ty, left, right) {
        std::result::Result::Ok(output) => return Ok(output),
        std::result::Result::Err(pair) => pair,
    };
    let (left, right) = (&left, &right);
    if let Some(output) = dense_arithmetic(op, ty, left, right, rows)? {
        return Ok(output);
    }
    let result_kind = number_kind(ty).expect("native arithmetic result");
    let single = matches!(ty.remove_nullable(), DataType::Float32);
    let bits = integer_bits(ty);
    let mut output = ColumnBuffer::new(ty);
    output.reserve(rows);
    for row in 0..rows {
        let (Some(a), Some(b)) = (number(left, row), number(right, row)) else {
            output.push_default();
            continue;
        };
        if result_kind == NumberKind::Float {
            let (a, b) = (a.float(), b.float());
            let value = if single {
                let (a, b) = (a as f32, b as f32);
                (match op {
                    ArithmeticOp::Plus => a + b,
                    ArithmeticOp::Minus => a - b,
                    ArithmeticOp::Multiply => a * b,
                    ArithmeticOp::Divide => a / b,
                    ArithmeticOp::Modulo => a - (a / b).trunc() * b,
                    _ => unreachable!(),
                }) as f64
            } else {
                match op {
                    ArithmeticOp::Plus => a + b,
                    ArithmeticOp::Minus => a - b,
                    ArithmeticOp::Multiply => a * b,
                    ArithmeticOp::Divide => a / b,
                    ArithmeticOp::Modulo => a - (a / b).trunc() * b,
                    _ => unreachable!(),
                }
            };
            output.push_f64(value)?;
            continue;
        }
        if op == ArithmeticOp::Modulo && b.unsigned() == 0 {
            let values = [left.value(row)?, right.value(row)?];
            let error = call.apply(&values).expect_err("zero divisor must fail");
            return Err(error);
        }
        let value = match op {
            ArithmeticOp::Plus => a.unsigned().wrapping_add(b.unsigned()),
            ArithmeticOp::Minus => a.unsigned().wrapping_sub(b.unsigned()),
            ArithmeticOp::Multiply => a.unsigned().wrapping_mul(b.unsigned()),
            ArithmeticOp::Modulo => a.unsigned() % b.unsigned(),
            ArithmeticOp::BitAnd => a.unsigned() & b.unsigned(),
            ArithmeticOp::BitOr => a.unsigned() | b.unsigned(),
            ArithmeticOp::BitXor => a.unsigned() ^ b.unsigned(),
            _ => unreachable!(),
        };
        push_integer(&mut output, result_kind, bits, value)?;
    }
    Ok(Column::new(Arc::new(output)))
}

fn integer_bits(ty: &DataType) -> u32 {
    match ty.remove_low_cardinality_recursive().remove_nullable() {
        DataType::Bool | DataType::UInt8 | DataType::Int8 => 8,
        DataType::UInt16 | DataType::Int16 | DataType::Float16 | DataType::BFloat16 => 16,
        DataType::UInt32 | DataType::Int32 | DataType::Float32 => 32,
        _ => 64,
    }
}

fn push_integer(output: &mut ColumnBuffer, kind: NumberKind, bits: u32, value: u64) -> Result<()> {
    match kind {
        NumberKind::Unsigned => {
            let mask = if bits == 64 {
                u64::MAX
            } else {
                (1u64 << bits) - 1
            };
            output.push_u64(value & mask)
        }
        NumberKind::Signed => {
            let shift = 64 - bits;
            output.push_i64(((value << shift) as i64) >> shift)
        }
        NumberKind::Float => output.push_f64(value as f64),
    }
}
