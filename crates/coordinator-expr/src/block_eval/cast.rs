/*!
 * Fast block numeric casts and fused conversion/parsing paths.
 */

use super::numeric::{exact_f64_literal, map_uint, number_kind, uint_input};
use super::*;

/** Cast native 64-bit values directly. Exceptional inputs use the bound caster. */
pub(super) fn cast_numeric(
    caster: &Caster,
    input: &Column,
    ty: &DataType,
) -> Result<Option<Column>> {
    let Some((buffer, selection)) = input.buffer() else {
        return Ok(None);
    };
    let from = buffer.data_type();
    if caster.from_type() != from
        || !matches!(
            from.remove_nullable(),
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float64
        )
        || !matches!(
            ty.remove_nullable(),
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float64
        )
        || (from.is_nullable() && !ty.is_nullable())
    {
        return Ok(None);
    }
    if ty == from && caster.is_identity() {
        return Ok(Some(input.clone()));
    }

    let view = buffer.view();
    let rows = || (0..input.len()).map(|i| selection.source_row(i));
    let out = match (&view.values, ty.remove_nullable()) {
        (ColumnView::Int8(values), DataType::Int64) => {
            ColumnBuffer::from_i64(rows().map(|i| i64::from(values[i])).collect())
        }
        (ColumnView::Int16(values), DataType::Int64) => {
            ColumnBuffer::from_i64(rows().map(|i| i64::from(values[i])).collect())
        }
        (ColumnView::Int32(values), DataType::Int64) => {
            ColumnBuffer::from_i64(rows().map(|i| i64::from(values[i])).collect())
        }
        (ColumnView::UInt8(values), DataType::Int64) => {
            ColumnBuffer::from_i64(rows().map(|i| i64::from(values[i])).collect())
        }
        (ColumnView::UInt16(values), DataType::Int64) => {
            ColumnBuffer::from_i64(rows().map(|i| i64::from(values[i])).collect())
        }
        (ColumnView::UInt32(values), DataType::Int64) => {
            ColumnBuffer::from_i64(rows().map(|i| i64::from(values[i])).collect())
        }
        (ColumnView::UInt8(values), DataType::Int32) => {
            ColumnBuffer::from_i32(rows().map(|i| i32::from(values[i])).collect())
        }
        (ColumnView::UInt16(values), DataType::Int32) => {
            ColumnBuffer::from_i32(rows().map(|i| i32::from(values[i])).collect())
        }
        (ColumnView::Int64(values), DataType::Int64) => {
            ColumnBuffer::from_i64(rows().map(|i| values[i]).collect())
        }
        (ColumnView::Int64(values), DataType::UInt64) => ColumnBuffer::from_unsigned(
            &DataType::UInt64,
            rows().map(|i| values[i] as u64).collect(),
        )?,
        (ColumnView::Int64(values), DataType::Float64) => {
            ColumnBuffer::from_f64(rows().map(|i| values[i] as f64).collect())
        }
        (ColumnView::UInt64(values), DataType::Int64) => {
            ColumnBuffer::from_i64(rows().map(|i| values[i] as i64).collect())
        }
        (ColumnView::UInt64(values), DataType::UInt64) => {
            ColumnBuffer::from_unsigned(&DataType::UInt64, rows().map(|i| values[i]).collect())?
        }
        (ColumnView::UInt64(values), DataType::Float64) => {
            ColumnBuffer::from_f64(rows().map(|i| values[i] as f64).collect())
        }
        (ColumnView::Float64(values), DataType::Float64) => {
            ColumnBuffer::from_f64(rows().map(|i| values[i]).collect())
        }
        (
            ColumnView::Float64(values),
            target @ (DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64),
        ) => {
            if let Some(slice) = selection.contiguous(values)
                && view.nulls.is_none()
            {
                if !slice.iter().all(|v| v.is_finite()) {
                    return Ok(None);
                }
                match target {
                    DataType::Int8 => {
                        ColumnBuffer::from_i8(slice.iter().map(|&v| (v as i32) as i8).collect())
                    }
                    DataType::Int16 => {
                        ColumnBuffer::from_i16(slice.iter().map(|&v| (v as i32) as i16).collect())
                    }
                    DataType::Int32 => {
                        ColumnBuffer::from_i32(slice.iter().map(|&v| v as i32).collect())
                    }
                    DataType::Int64 => {
                        ColumnBuffer::from_i64(slice.iter().map(|&v| v as i64).collect())
                    }
                    DataType::UInt8 => ColumnBuffer::from_u8(
                        target,
                        slice.iter().map(|&v| (v as i32) as u8).collect(),
                    )?,
                    DataType::UInt16 => ColumnBuffer::from_u16(
                        target,
                        slice.iter().map(|&v| (v as i32) as u16).collect(),
                    )?,
                    DataType::UInt32 => {
                        ColumnBuffer::from_u32(target, slice.iter().map(|&v| v as u32).collect())?
                    }
                    DataType::UInt64 => ColumnBuffer::from_unsigned(
                        target,
                        slice.iter().map(|&v| v as u64).collect(),
                    )?,
                    _ => unreachable!(),
                }
            } else {
                if rows()
                    .any(|i| !values[i].is_finite() && view.nulls.is_none_or(|nulls| nulls[i] == 0))
                {
                    return Ok(None);
                }
                match target {
                    DataType::Int8 => {
                        ColumnBuffer::from_i8(rows().map(|i| (values[i] as i32) as i8).collect())
                    }
                    DataType::Int16 => {
                        ColumnBuffer::from_i16(rows().map(|i| (values[i] as i32) as i16).collect())
                    }
                    DataType::Int32 => {
                        ColumnBuffer::from_i32(rows().map(|i| values[i] as i32).collect())
                    }
                    DataType::Int64 => {
                        ColumnBuffer::from_i64(rows().map(|i| values[i] as i64).collect())
                    }
                    DataType::UInt8 => ColumnBuffer::from_u8(
                        target,
                        rows().map(|i| (values[i] as i32) as u8).collect(),
                    )?,
                    DataType::UInt16 => ColumnBuffer::from_u16(
                        target,
                        rows().map(|i| (values[i] as i32) as u16).collect(),
                    )?,
                    DataType::UInt32 => {
                        ColumnBuffer::from_u32(target, rows().map(|i| values[i] as u32).collect())?
                    }
                    DataType::UInt64 => ColumnBuffer::from_unsigned(
                        target,
                        rows().map(|i| values[i] as u64).collect(),
                    )?,
                    _ => unreachable!(),
                }
            }
        }
        _ => return Ok(None),
    };
    let out = if ty.is_nullable() {
        let nulls = view.nulls.map_or_else(
            || vec![0; input.len()],
            |nulls| rows().map(|i| nulls[i]).collect(),
        );
        out.with_numeric_nulls(nulls)?
    } else {
        out
    };
    Ok(Some(Column::new(Arc::new(out))))
}
/** An unsigned integer survives a decimal text round trip unchanged. For a
 * conditional mixing formatted integers and text, parse only the text branch. */
pub(super) fn parse_unsigned_case(
    kernel: &dyn crate::ScalarKernel,
    arm: &crate::ir::CaseWhen,
    otherwise: &EvalExpr,
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let Some((name @ ("to_uint64_or_null" | "to_uint64_or_zero"), [DataType::String], _)) =
        kernel.signature()
    else {
        return Ok(None);
    };
    let nullable = name == "to_uint64_or_null";
    if ty.remove_nullable() != &DataType::UInt64 || ty.is_nullable() != nullable {
        return Ok(None);
    }
    let operands = |text: &EvalExpr, numeric: &EvalExpr| -> Option<_> {
        let EvalExpr::Column(t) = text else {
            return None;
        };
        let EvalExpr::Func { kernel, args, .. } = numeric else {
            return None;
        };
        let Some((
            "to_string",
            [DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64],
            _,
        )) = kernel.signature()
        else {
            return None;
        };
        let [EvalExpr::Column(n)] = args.as_slice() else {
            return None;
        };
        let (t, n) = (block.column(*t).ok()?, block.column(*n).ok()?);
        (t.data_type() == &DataType::String
            && n.data_type().is_unsigned_integer()
            && n.data_type().number_size()? <= 8)
            .then_some((t, n))
    };
    let (text, numeric, on_true) = if let Some((t, n)) = operands(&arm.then, otherwise) {
        (t, n, true)
    } else if let Some((t, n)) = operands(otherwise, &arm.then) {
        (t, n, false)
    } else {
        return Ok(None);
    };
    let Some(input) = uint_input(numeric) else {
        return Ok(None);
    };
    let condition = eval_block_auto(&arm.when, block, ctx)?;
    let mut out = map_uint(input, block.rows(), |value| value);
    let mut nulls = if nullable {
        vec![0; block.rows()]
    } else {
        Vec::new()
    };
    let read = text.string_reader();
    let mut parse = |row| {
        let value = read(row).and_then(coordinator_types::checked_unsigned);
        out[row] = value.unwrap_or(0);
        if nullable {
            nulls[row] = u8::from(value.is_none());
        }
    };
    if let Some((buffer, positions)) = condition.buffer()
        && let ColumnViewWithNulls {
            values: ColumnView::UInt8(mask),
            nulls: None,
        } = buffer.view()
        && let Some(dense) = positions.contiguous(mask)
    {
        for (row, &bit) in dense.iter().enumerate() {
            if (bit != 0) == on_true {
                parse(row);
            }
        }
    } else {
        for row in 0..block.rows() {
            if (condition.truth(row) == Some(true)) == on_true {
                parse(row);
            }
        }
    }
    let values = ColumnBuffer::from_u64(out);
    let values = if nullable {
        values.with_numeric_nulls(nulls)?
    } else {
        values
    };
    Ok(Some(Column::new(Arc::new(values))))
}
/**
 * Fuse `to_ipv4`/`to_uint32`/`to_uint64` over `(optional to_uint32/to_uint64)` over
 * `base + bit_and(col, mask)` (or `base | bit_and`, `base ^ bit_and`, or bare `bit_and(col, mask)`)
 * into a single pass without intermediate 64-bit/32-bit block allocations.
 */
pub(super) fn fused_masked_unsigned_cast(
    kernel: &dyn crate::ScalarKernel,
    args: &[EvalExpr],
    ty: &DataType,
    block: &Block,
) -> Result<Option<Column>> {
    let [arg] = args else {
        return Ok(None);
    };
    let Some((outer_name, _, _)) = kernel.signature() else {
        return Ok(None);
    };
    if !matches!(
        (outer_name, ty),
        ("to_ipv4", DataType::IPv4)
            | ("to_uint32", DataType::UInt32)
            | ("to_uint64", DataType::UInt64)
    ) {
        return Ok(None);
    }
    let mut inner = arg;
    if let EvalExpr::Func {
        kernel: k_in,
        args: a_in,
        ..
    } = inner
        && let [only] = a_in.as_slice()
        && let Some((name_in, _, _)) = k_in.signature()
        && matches!(name_in, "to_uint32" | "to_uint64")
    {
        // Do not drop an inner 32-bit truncation when the outer target is 64-bit UInt64.
        if name_in == "to_uint32" && *ty == DataType::UInt64 {
            return Ok(None);
        }
        inner = only;
    }

    let is_unsigned_int = |t: &DataType| {
        matches!(
            t,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        )
    };
    let extract_bit_and = |expr: &EvalExpr| -> Option<(usize, u64)> {
        match expr {
            EvalExpr::Func { kernel, args, .. }
                if kernel.signature().is_some_and(|(n, types, _)| {
                    n.eq_ignore_ascii_case("bit_and") && types.iter().all(is_unsigned_int)
                }) =>
            {
                match args.as_slice() {
                    [EvalExpr::Column(reg), EvalExpr::Literal(lit)]
                    | [EvalExpr::Literal(lit), EvalExpr::Column(reg)] => {
                        Some((*reg, lit.as_u64()?))
                    }
                    _ => None,
                }
            }
            EvalExpr::Arith {
                op: ArithmeticOp::BitAnd,
                call,
                left,
                right,
            } if call.arg_types().iter().all(is_unsigned_int)
                && is_unsigned_int(call.result_type()) =>
            {
                match (left.as_ref(), right.as_ref()) {
                    (EvalExpr::Column(reg), EvalExpr::Literal(lit))
                    | (EvalExpr::Literal(lit), EvalExpr::Column(reg)) => {
                        Some((*reg, lit.as_u64()?))
                    }
                    _ => None,
                }
            }
            _ => None,
        }
    };

    #[derive(Clone, Copy)]
    enum Combine {
        Plus,
        BitOr,
        BitXor,
    }
    let (reg, mask, base, combine) = if let Some((reg, mask)) = extract_bit_and(inner) {
        (reg, mask, 0u64, Combine::Plus)
    } else if let EvalExpr::Arith {
        op: op @ (ArithmeticOp::Plus | ArithmeticOp::BitOr | ArithmeticOp::BitXor),
        call,
        left,
        right,
    } = inner
    {
        // Preserve narrower integer wrapping semantics: `Plus` must not wrap narrower than
        // the fused output width (64-bit for UInt64; at least 32-bit for UInt32/IPv4).
        if !call.arg_types().iter().all(is_unsigned_int) {
            return Ok(None);
        }
        let width_ok = if *op == ArithmeticOp::Plus {
            if *ty == DataType::UInt64 {
                *call.result_type() == DataType::UInt64
            } else {
                matches!(call.result_type(), DataType::UInt32 | DataType::UInt64)
            }
        } else {
            is_unsigned_int(call.result_type())
        };
        if !width_ok {
            return Ok(None);
        }
        let combine = match op {
            ArithmeticOp::Plus => Combine::Plus,
            ArithmeticOp::BitOr => Combine::BitOr,
            ArithmeticOp::BitXor => Combine::BitXor,
            _ => unreachable!(),
        };
        if let EvalExpr::Literal(lit) = left.as_ref()
            && let Some(base) = lit.as_u64()
            && let Some((reg, mask)) = extract_bit_and(right.as_ref())
        {
            (reg, mask, base, combine)
        } else if let EvalExpr::Literal(lit) = right.as_ref()
            && let Some(base) = lit.as_u64()
            && let Some((reg, mask)) = extract_bit_and(left.as_ref())
        {
            (reg, mask, base, combine)
        } else {
            return Ok(None);
        }
    } else {
        return Ok(None);
    };

    let col = block.column(reg)?;
    if !is_unsigned_int(col.data_type()) {
        return Ok(None);
    }
    let Some((buffer, selection)) = col.buffer() else {
        return Ok(None);
    };
    let view = buffer.view();
    if view.nulls.is_some() {
        return Ok(None);
    }

    #[inline]
    fn apply(v: u64, mask: u64, base: u64, combine: Combine) -> u64 {
        let masked = v & mask;
        match combine {
            Combine::Plus => base.wrapping_add(masked),
            Combine::BitOr => base | masked,
            Combine::BitXor => base ^ masked,
        }
    }

    let n = selection.len(buffer.len());
    macro_rules! eval_u32 {
        ($slice:expr) => {{
            let mut out = Vec::with_capacity(n);
            if let Some(dense) = selection.contiguous($slice) {
                for &v in dense {
                    out.push(apply(u64::from(v), mask, base, combine) as u32);
                }
            } else {
                for row in 0..n {
                    let v = $slice[selection.source_row(row)];
                    out.push(apply(u64::from(v), mask, base, combine) as u32);
                }
            }
            Column::new(Arc::new(ColumnBuffer::from_u32(ty, out)?))
        }};
    }
    macro_rules! eval_u64 {
        ($slice:expr) => {{
            let mut out = Vec::with_capacity(n);
            if let Some(dense) = selection.contiguous($slice) {
                for &v in dense {
                    out.push(apply(u64::from(v), mask, base, combine));
                }
            } else {
                for row in 0..n {
                    let v = $slice[selection.source_row(row)];
                    out.push(apply(u64::from(v), mask, base, combine));
                }
            }
            Column::new(Arc::new(ColumnBuffer::from_u64(out)))
        }};
    }
    let out = if *ty == DataType::UInt64 {
        match view.values {
            ColumnView::UInt64(v) => eval_u64!(v),
            ColumnView::UInt32(v) => eval_u64!(v),
            ColumnView::UInt16(v) => eval_u64!(v),
            ColumnView::UInt8(v) => eval_u64!(v),
            _ => return Ok(None),
        }
    } else {
        match view.values {
            ColumnView::UInt64(v) => eval_u32!(v),
            ColumnView::UInt32(v) => eval_u32!(v),
            ColumnView::UInt16(v) => eval_u32!(v),
            ColumnView::UInt8(v) => eval_u32!(v),
            _ => return Ok(None),
        }
    };
    Ok(Some(out))
}

/**
 * Fuse `to_uint8..64` / `to_int8..64` over `Float64_col / const` or `Float64_col * const`
 * into a single pass without allocating an intermediate `Float64` column.
 */
pub(super) fn fused_scaled_float_to_int(
    kernel: &dyn crate::ScalarKernel,
    args: &[EvalExpr],
    ty: &DataType,
    block: &Block,
) -> Result<Option<Column>> {
    let Some((name, [DataType::Float64], _)) = kernel.signature() else {
        return Ok(None);
    };
    if !matches!(
        (name, ty),
        ("to_uint8", DataType::UInt8)
            | ("to_uint16", DataType::UInt16)
            | ("to_uint32", DataType::UInt32)
            | ("to_uint64", DataType::UInt64)
            | ("to_int8", DataType::Int8)
            | ("to_int16", DataType::Int16)
            | ("to_int32", DataType::Int32)
            | ("to_int64", DataType::Int64)
    ) {
        return Ok(None);
    }
    let [
        EvalExpr::Arith {
            op: op @ (ArithmeticOp::Multiply | ArithmeticOp::Divide),
            left,
            right,
            call,
        },
    ] = args
    else {
        return Ok(None);
    };
    let (EvalExpr::Column(reg), EvalExpr::Literal(factor_lit)) = (left.as_ref(), right.as_ref())
    else {
        return Ok(None);
    };
    let [DataType::Float64, factor_ty] = call.arg_types() else {
        return Ok(None);
    };
    if number_kind(factor_ty).is_none() {
        return Ok(None);
    }
    let Some(factor) = exact_f64_literal(factor_lit) else {
        return Ok(None);
    };
    if !factor.is_finite() || (*op == ArithmeticOp::Divide && factor == 0.0) {
        return Ok(None);
    }
    let col = block.column(*reg)?;
    if col.data_type() != &DataType::Float64 {
        return Ok(None);
    }
    let Some((buffer, selection)) = col.buffer() else {
        return Ok(None);
    };
    let view = buffer.view();
    if view.nulls.is_some() {
        return Ok(None);
    }
    let ColumnView::Float64(values) = view.values else {
        return Ok(None);
    };
    let is_div = *op == ArithmeticOp::Divide;
    let n = selection.len(values.len());

    fn convert<T>(
        values: &[f64],
        selection: &RowSelection,
        n: usize,
        is_div: bool,
        factor: f64,
        cast: impl Fn(f64) -> T,
    ) -> Option<Vec<T>> {
        let mut out = Vec::with_capacity(n);
        if let Some(dense) = selection.contiguous(values) {
            if is_div {
                for &v in dense {
                    let s = v / factor;
                    if !s.is_finite() {
                        return None;
                    }
                    out.push(cast(s));
                }
            } else {
                for &v in dense {
                    let s = v * factor;
                    if !s.is_finite() {
                        return None;
                    }
                    out.push(cast(s));
                }
            }
        } else if is_div {
            for row in 0..n {
                let s = values[selection.source_row(row)] / factor;
                if !s.is_finite() {
                    return None;
                }
                out.push(cast(s));
            }
        } else {
            for row in 0..n {
                let s = values[selection.source_row(row)] * factor;
                if !s.is_finite() {
                    return None;
                }
                out.push(cast(s));
            }
        }
        Some(out)
    }

    let buf = match ty {
        DataType::UInt8 => {
            let Some(v) = convert(values, selection, n, is_div, factor, |x| (x as i32) as u8)
            else {
                return Ok(None);
            };
            ColumnBuffer::from_u8(ty, v)?
        }
        DataType::UInt16 => {
            let Some(v) = convert(values, selection, n, is_div, factor, |x| (x as i32) as u16)
            else {
                return Ok(None);
            };
            ColumnBuffer::from_u16(ty, v)?
        }
        DataType::UInt32 => {
            let Some(v) = convert(values, selection, n, is_div, factor, |x| x as u32) else {
                return Ok(None);
            };
            ColumnBuffer::from_u32(ty, v)?
        }
        DataType::UInt64 => {
            let Some(v) = convert(values, selection, n, is_div, factor, |x| x as u64) else {
                return Ok(None);
            };
            ColumnBuffer::from_u64(v)
        }
        DataType::Int8 => {
            let Some(v) = convert(values, selection, n, is_div, factor, |x| (x as i32) as i8)
            else {
                return Ok(None);
            };
            ColumnBuffer::from_i8(v)
        }
        DataType::Int16 => {
            let Some(v) = convert(values, selection, n, is_div, factor, |x| (x as i32) as i16)
            else {
                return Ok(None);
            };
            ColumnBuffer::from_i16(v)
        }
        DataType::Int32 => {
            let Some(v) = convert(values, selection, n, is_div, factor, |x| x as i32) else {
                return Ok(None);
            };
            ColumnBuffer::from_i32(v)
        }
        DataType::Int64 => {
            let Some(v) = convert(values, selection, n, is_div, factor, |x| x as i64) else {
                return Ok(None);
            };
            ColumnBuffer::from_i64(v)
        }
        _ => return Ok(None),
    };
    Ok(Some(Column::new(Arc::new(buf))))
}
