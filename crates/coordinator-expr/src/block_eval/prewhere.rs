/*!
 * PREWHERE and simple filter [`RowSelection`] evaluation over dense column slices.
 */

use super::comparison::{eval_f64_cmp, flip_comparison, float_range};
use super::numeric::exact_f64_literal;
use super::*;

struct PrewhereContext;

impl crate::FnContext for PrewhereContext {
    fn now_unix_millis(&self) -> i64 {
        unreachable!("the planner rejects clock-dependent PREWHERE expressions")
    }

    fn random_i64(&mut self) -> i64 {
        unreachable!("the planner rejects random PREWHERE expressions")
    }

    fn fill_random(&mut self, _: &mut [u8]) {
        unreachable!("the planner rejects random PREWHERE expressions")
    }
}

impl EvalContext for PrewhereContext {
    fn eval_scalar_subquery(&mut self, _: SubqueryId, _: &[Value]) -> Result<Value> {
        Err(Error::internal("PREWHERE cannot evaluate a subquery"))
    }

    fn eval_exists(&mut self, _: SubqueryId, _: &[Value]) -> Result<bool> {
        Err(Error::internal("PREWHERE cannot evaluate a subquery"))
    }

    fn eval_in_subquery(&mut self, _: SubqueryId, _: &Value, _: &[Value]) -> Result<Option<bool>> {
        Err(Error::internal("PREWHERE cannot evaluate a subquery"))
    }
}

/** Evaluate a planner-approved storage predicate without a SQL session. */
pub fn eval_block_prewhere(expr: &EvalExpr, block: &Block) -> Result<Column> {
    eval_block_auto(expr, block, &mut PrewhereContext)
}
fn select_u64_slice(values: &[u64], op: ComparisonOp, target: u64) -> RowSelection {
    let mut rows = Vec::new();
    match op {
        ComparisonOp::Equals => {
            let (chunks, tail) = values.as_chunks::<16>();
            for (ci, chunk) in chunks.iter().enumerate() {
                let mut hit = false;
                for &v in chunk {
                    hit |= v == target;
                }
                if hit {
                    let base = ci * 16;
                    for (j, &v) in chunk.iter().enumerate() {
                        if v == target {
                            rows.push((base + j) as u32);
                        }
                    }
                }
            }
            let base = chunks.len() * 16;
            for (j, &v) in tail.iter().enumerate() {
                if v == target {
                    rows.push((base + j) as u32);
                }
            }
        }
        ComparisonOp::NotEquals => {
            for (i, &v) in values.iter().enumerate() {
                if v != target {
                    rows.push(i as u32);
                }
            }
        }
        ComparisonOp::Less => {
            for (i, &v) in values.iter().enumerate() {
                if v < target {
                    rows.push(i as u32);
                }
            }
        }
        ComparisonOp::LessOrEquals => {
            for (i, &v) in values.iter().enumerate() {
                if v <= target {
                    rows.push(i as u32);
                }
            }
        }
        ComparisonOp::Greater => {
            for (i, &v) in values.iter().enumerate() {
                if v > target {
                    rows.push(i as u32);
                }
            }
        }
        ComparisonOp::GreaterOrEquals => {
            for (i, &v) in values.iter().enumerate() {
                if v >= target {
                    rows.push(i as u32);
                }
            }
        }
    }
    if rows.len() == values.len() {
        RowSelection::All
    } else {
        RowSelection::indices(rows)
    }
}

macro_rules! select_ord_slice {
    ($values:expr, $op:expr, $target:expr, $as_ty:ty) => {{
        let values = $values;
        let target = $target;
        let n = values.len();
        let rows: Vec<u32> = match $op {
            ComparisonOp::Equals => {
                let mut rows = Vec::new();
                let (chunks, tail) = values.as_chunks::<8>();
                for (ci, chunk) in chunks.iter().enumerate() {
                    if ((chunk[0] as $as_ty) == target)
                        | ((chunk[1] as $as_ty) == target)
                        | ((chunk[2] as $as_ty) == target)
                        | ((chunk[3] as $as_ty) == target)
                        | ((chunk[4] as $as_ty) == target)
                        | ((chunk[5] as $as_ty) == target)
                        | ((chunk[6] as $as_ty) == target)
                        | ((chunk[7] as $as_ty) == target)
                    {
                        let base = ci * 8;
                        for (j, &v) in chunk.iter().enumerate() {
                            if (v as $as_ty) == target {
                                rows.push((base + j) as u32);
                            }
                        }
                    }
                }
                let base = chunks.len() * 8;
                for (j, &v) in tail.iter().enumerate() {
                    if (v as $as_ty) == target {
                        rows.push((base + j) as u32);
                    }
                }
                rows
            }
            ComparisonOp::NotEquals => {
                let mut rows: Vec<u32> = Vec::with_capacity(n);
                let dst = rows.as_mut_ptr();
                let mut len = 0usize;
                for (i, &v) in values.iter().enumerate() {
                    let keep = (v as $as_ty) != target;
                    // SAFETY: `len <= i < n == rows.capacity()`.
                    unsafe {
                        *dst.add(len) = i as u32;
                    }
                    len += usize::from(keep);
                }
                // SAFETY: `0..len` indices have been initialized.
                unsafe {
                    rows.set_len(len);
                }
                rows
            }
            ComparisonOp::Less => {
                let mut rows: Vec<u32> = Vec::with_capacity(n);
                let dst = rows.as_mut_ptr();
                let mut len = 0usize;
                for (i, &v) in values.iter().enumerate() {
                    let keep = (v as $as_ty) < target;
                    // SAFETY: `len <= i < n == rows.capacity()`.
                    unsafe {
                        *dst.add(len) = i as u32;
                    }
                    len += usize::from(keep);
                }
                // SAFETY: `0..len` indices have been initialized.
                unsafe {
                    rows.set_len(len);
                }
                rows
            }
            ComparisonOp::LessOrEquals => {
                let mut rows: Vec<u32> = Vec::with_capacity(n);
                let dst = rows.as_mut_ptr();
                let mut len = 0usize;
                for (i, &v) in values.iter().enumerate() {
                    let keep = (v as $as_ty) <= target;
                    // SAFETY: `len <= i < n == rows.capacity()`.
                    unsafe {
                        *dst.add(len) = i as u32;
                    }
                    len += usize::from(keep);
                }
                // SAFETY: `0..len` indices have been initialized.
                unsafe {
                    rows.set_len(len);
                }
                rows
            }
            ComparisonOp::Greater => {
                let mut rows: Vec<u32> = Vec::with_capacity(n);
                let dst = rows.as_mut_ptr();
                let mut len = 0usize;
                for (i, &v) in values.iter().enumerate() {
                    let keep = (v as $as_ty) > target;
                    // SAFETY: `len <= i < n == rows.capacity()`.
                    unsafe {
                        *dst.add(len) = i as u32;
                    }
                    len += usize::from(keep);
                }
                // SAFETY: `0..len` indices have been initialized.
                unsafe {
                    rows.set_len(len);
                }
                rows
            }
            ComparisonOp::GreaterOrEquals => {
                let mut rows: Vec<u32> = Vec::with_capacity(n);
                let dst = rows.as_mut_ptr();
                let mut len = 0usize;
                for (i, &v) in values.iter().enumerate() {
                    let keep = (v as $as_ty) >= target;
                    // SAFETY: `len <= i < n == rows.capacity()`.
                    unsafe {
                        *dst.add(len) = i as u32;
                    }
                    len += usize::from(keep);
                }
                // SAFETY: `0..len` indices have been initialized.
                unsafe {
                    rows.set_len(len);
                }
                rows
            }
        };
        if rows.len() == n {
            RowSelection::All
        } else if rows.is_empty() {
            RowSelection::indices(Vec::new())
        } else {
            RowSelection::indices(rows)
        }
    }};
}

macro_rules! select_ord_selection {
    ($values:expr, $selection:expr, $op:expr, $target:expr, $as_ty:ty) => {{
        let values = $values;
        let target = $target;
        match $selection.contiguous(values) {
            Some(slice) => select_ord_slice!(slice, $op, target, $as_ty),
            None => match $selection {
                RowSelection::Indices(indices) => {
                    let n = indices.len();
                    let mut rows: Vec<u32> = Vec::with_capacity(n);
                    let dst = rows.as_mut_ptr();
                    let mut len = 0usize;
                    match $op {
                        ComparisonOp::Equals => {
                            for (pos, &idx) in indices.iter().enumerate() {
                                let keep = (values[idx as usize] as $as_ty) == target;
                                // SAFETY: `len <= pos < n == rows.capacity()`.
                                unsafe {
                                    *dst.add(len) = pos as u32;
                                }
                                len += usize::from(keep);
                            }
                        }
                        ComparisonOp::NotEquals => {
                            for (pos, &idx) in indices.iter().enumerate() {
                                let keep = (values[idx as usize] as $as_ty) != target;
                                // SAFETY: `len <= pos < n == rows.capacity()`.
                                unsafe {
                                    *dst.add(len) = pos as u32;
                                }
                                len += usize::from(keep);
                            }
                        }
                        ComparisonOp::Less => {
                            for (pos, &idx) in indices.iter().enumerate() {
                                let keep = (values[idx as usize] as $as_ty) < target;
                                // SAFETY: `len <= pos < n == rows.capacity()`.
                                unsafe {
                                    *dst.add(len) = pos as u32;
                                }
                                len += usize::from(keep);
                            }
                        }
                        ComparisonOp::LessOrEquals => {
                            for (pos, &idx) in indices.iter().enumerate() {
                                let keep = (values[idx as usize] as $as_ty) <= target;
                                // SAFETY: `len <= pos < n == rows.capacity()`.
                                unsafe {
                                    *dst.add(len) = pos as u32;
                                }
                                len += usize::from(keep);
                            }
                        }
                        ComparisonOp::Greater => {
                            for (pos, &idx) in indices.iter().enumerate() {
                                let keep = (values[idx as usize] as $as_ty) > target;
                                // SAFETY: `len <= pos < n == rows.capacity()`.
                                unsafe {
                                    *dst.add(len) = pos as u32;
                                }
                                len += usize::from(keep);
                            }
                        }
                        ComparisonOp::GreaterOrEquals => {
                            for (pos, &idx) in indices.iter().enumerate() {
                                let keep = (values[idx as usize] as $as_ty) >= target;
                                // SAFETY: `len <= pos < n == rows.capacity()`.
                                unsafe {
                                    *dst.add(len) = pos as u32;
                                }
                                len += usize::from(keep);
                            }
                        }
                    }
                    // SAFETY: `0..len` indices have been initialized.
                    unsafe {
                        rows.set_len(len);
                    }
                    if len == n {
                        RowSelection::All
                    } else if len == 0 {
                        RowSelection::indices(Vec::new())
                    } else {
                        RowSelection::indices(rows)
                    }
                }
                _ => return None,
            },
        }
    }};
}

macro_rules! select_between_selection {
    ($values:expr, $selection:expr, $lo:expr, $hi:expr, $negated:expr, $as_ty:ty) => {{
        let values = $values;
        let lo = $lo;
        let hi = $hi;
        let negated = $negated;
        match $selection.contiguous(values) {
            Some(slice) => {
                let n = slice.len();
                let mut rows: Vec<u32> = Vec::with_capacity(n);
                let dst = rows.as_mut_ptr();
                let mut len = 0usize;
                if !negated {
                    for (i, &v) in slice.iter().enumerate() {
                        let x = v as $as_ty;
                        let keep = (x >= lo) & (x <= hi);
                        // SAFETY: `len <= i < n == rows.capacity()`.
                        unsafe {
                            *dst.add(len) = i as u32;
                        }
                        len += usize::from(keep);
                    }
                } else {
                    for (i, &v) in slice.iter().enumerate() {
                        let x = v as $as_ty;
                        let keep = !((x >= lo) & (x <= hi));
                        // SAFETY: `len <= i < n == rows.capacity()`.
                        unsafe {
                            *dst.add(len) = i as u32;
                        }
                        len += usize::from(keep);
                    }
                }
                // SAFETY: `0..len` indices have been initialized.
                unsafe {
                    rows.set_len(len);
                }
                if len == n {
                    RowSelection::All
                } else if len == 0 {
                    RowSelection::indices(Vec::new())
                } else {
                    RowSelection::indices(rows)
                }
            }
            None => match $selection {
                RowSelection::Indices(indices) => {
                    let n = indices.len();
                    let mut rows: Vec<u32> = Vec::with_capacity(n);
                    let dst = rows.as_mut_ptr();
                    let mut len = 0usize;
                    if !negated {
                        for (pos, &idx) in indices.iter().enumerate() {
                            let x = values[idx as usize] as $as_ty;
                            let keep = (x >= lo) & (x <= hi);
                            // SAFETY: `len <= pos < n == rows.capacity()`.
                            unsafe {
                                *dst.add(len) = pos as u32;
                            }
                            len += usize::from(keep);
                        }
                    } else {
                        for (pos, &idx) in indices.iter().enumerate() {
                            let x = values[idx as usize] as $as_ty;
                            let keep = !((x >= lo) & (x <= hi));
                            // SAFETY: `len <= pos < n == rows.capacity()`.
                            unsafe {
                                *dst.add(len) = pos as u32;
                            }
                            len += usize::from(keep);
                        }
                    }
                    // SAFETY: `0..len` indices have been initialized.
                    unsafe {
                        rows.set_len(len);
                    }
                    if len == n {
                        RowSelection::All
                    } else if len == 0 {
                        RowSelection::indices(Vec::new())
                    } else {
                        RowSelection::indices(rows)
                    }
                }
                _ => return None,
            },
        }
    }};
}

/**
 * Evaluate a single-column `BETWEEN` / `NOT BETWEEN` range comparison against non-NULL
 * literals directly over a raw storage buffer in one pass without allocating intermediate
 * boolean masks.
 */
fn eval_column_between_selection(
    expr: &EvalExpr,
    register: usize,
    buffer: &ColumnBuffer,
    selection: &RowSelection,
) -> Option<RowSelection> {
    let EvalExpr::Between {
        negated,
        subject,
        low,
        high,
        ge,
        le,
    } = expr
    else {
        return None;
    };
    let (EvalExpr::Column(col_reg), EvalExpr::Literal(lo_lit), EvalExpr::Literal(hi_lit)) =
        (subject.as_ref(), low.as_ref(), high.as_ref())
    else {
        return None;
    };
    if *col_reg != register || lo_lit.is_null() || hi_lit.is_null() {
        return None;
    }
    let col_ty = &ge.arg_types()[0];
    let lo_ty = ge.arg_types()[1].remove_nullable();
    let hi_ty = le.arg_types()[1].remove_nullable();
    let view = buffer.view();
    if view.nulls.is_some() {
        return None;
    }
    match view.values {
        ColumnView::Float64(values)
            if *col_ty == DataType::Float64
                && (lo_ty.is_integer() || *lo_ty == DataType::Float64)
                && (hi_ty.is_integer() || *hi_ty == DataType::Float64) =>
        {
            let lo = exact_f64_literal(lo_lit)?;
            let hi = exact_f64_literal(hi_lit)?;
            Some(select_between_selection!(
                values, selection, lo, hi, *negated, f64
            ))
        }
        ColumnView::UInt64(values)
            if col_ty.is_unsigned_integer() && lo_ty.is_integer() && hi_ty.is_integer() =>
        {
            let lo = lo_lit.as_u64()?;
            let hi = hi_lit.as_u64()?;
            Some(select_between_selection!(
                values, selection, lo, hi, *negated, u64
            ))
        }
        ColumnView::UInt32(values)
            if ((col_ty.is_unsigned_integer() && lo_ty.is_integer() && hi_ty.is_integer())
                || (matches!(col_ty, DataType::DateTime(_))
                    && (matches!(lo_ty, DataType::DateTime(_)) || lo_ty.is_integer())
                    && (matches!(hi_ty, DataType::DateTime(_)) || hi_ty.is_integer()))
                || (*col_ty == DataType::IPv4
                    && *lo_ty == DataType::IPv4
                    && *hi_ty == DataType::IPv4)) =>
        {
            let lo = lo_lit.as_u64()?;
            let hi = hi_lit.as_u64()?;
            Some(select_between_selection!(
                values, selection, lo, hi, *negated, u64
            ))
        }
        ColumnView::UInt16(values)
            if ((col_ty.is_unsigned_integer() && lo_ty.is_integer() && hi_ty.is_integer())
                || (*col_ty == DataType::Date
                    && (*lo_ty == DataType::Date || lo_ty.is_integer())
                    && (*hi_ty == DataType::Date || hi_ty.is_integer()))) =>
        {
            let lo = lo_lit.as_u64()?;
            let hi = hi_lit.as_u64()?;
            Some(select_between_selection!(
                values, selection, lo, hi, *negated, u64
            ))
        }
        ColumnView::Int64(values)
            if ((matches!(
                col_ty,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            ) && lo_ty.is_integer()
                && hi_ty.is_integer())
                || matches!(
                    (col_ty, lo_ty, hi_ty),
                    (
                        DataType::DateTime64(s, _),
                        DataType::DateTime64(a, _),
                        DataType::DateTime64(b, _)
                    ) if s == a && s == b
                )) =>
        {
            let lo = lo_lit
                .as_i64()
                .or_else(|| lo_lit.as_u64().and_then(|v| i64::try_from(v).ok()))?;
            let hi = hi_lit
                .as_i64()
                .or_else(|| hi_lit.as_u64().and_then(|v| i64::try_from(v).ok()))?;
            Some(select_between_selection!(
                values, selection, lo, hi, *negated, i64
            ))
        }
        ColumnView::Int32(values)
            if ((matches!(
                col_ty,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            ) && lo_ty.is_integer()
                && hi_ty.is_integer())
                || (*col_ty == DataType::Date32
                    && (*lo_ty == DataType::Date32 || lo_ty.is_integer())
                    && (*hi_ty == DataType::Date32 || hi_ty.is_integer()))) =>
        {
            let lo = lo_lit
                .as_i64()
                .or_else(|| lo_lit.as_u64().and_then(|v| i64::try_from(v).ok()))?;
            let hi = hi_lit
                .as_i64()
                .or_else(|| hi_lit.as_u64().and_then(|v| i64::try_from(v).ok()))?;
            Some(select_between_selection!(
                values, selection, lo, hi, *negated, i64
            ))
        }
        _ => None,
    }
}

/**
 * Evaluate a single-column numeric, temporal, or IPv4 PREWHERE/WHERE comparison directly
 * over a raw storage buffer into a [`RowSelection`] without allocating a boolean byte mask
 * or wrapping a `Block`. Handles both contiguous slices and `RowSelection::Indices` so
 * multi-stage `AND` filters avoid materializing intermediate boolean masks on every stage.
 */
pub fn eval_column_prewhere_selection(
    expr: &EvalExpr,
    register: usize,
    buffer: &ColumnBuffer,
    selection: &RowSelection,
) -> Option<RowSelection> {
    if matches!(expr, EvalExpr::Between { .. }) {
        return eval_column_between_selection(expr, register, buffer, selection);
    }
    if let Some((reg, lo, hi)) = float_range(expr) {
        if reg != register {
            return None;
        }
        let view = buffer.view();
        if view.nulls.is_some() {
            return None;
        }
        if let ColumnView::Float64(values) = view.values {
            return Some(select_between_selection!(
                values, selection, lo, hi, false, f64
            ));
        }
        return None;
    }
    if let EvalExpr::And(left, right) = expr {
        let left_sel = eval_column_prewhere_selection(left, register, buffer, selection)?;
        let physical = buffer.len();
        let cur_len = selection.len(physical);
        if left_sel.len(cur_len) == 0 {
            return Some(RowSelection::indices(Vec::new()));
        }
        if matches!(left_sel, RowSelection::All) {
            return eval_column_prewhere_selection(right, register, buffer, selection);
        }
        let narrowed = selection.select(&left_sel, physical);
        let right_sel = eval_column_prewhere_selection(right, register, buffer, &narrowed)?;
        return Some(left_sel.select(&right_sel, cur_len));
    }
    if let EvalExpr::Or(..) = expr {
        return eval_column_or_selection(expr, register, buffer, selection);
    }
    let EvalExpr::Compare {
        op,
        null_safe: false,
        left,
        right,
        call,
    } = expr
    else {
        return None;
    };
    let (col_reg, literal, op, side) = match (left.as_ref(), right.as_ref()) {
        (EvalExpr::Column(reg), EvalExpr::Literal(lit)) => (*reg, lit, *op, 0),
        (EvalExpr::Literal(lit), EvalExpr::Column(reg)) => (*reg, lit, flip_comparison(*op), 1),
        _ => return None,
    };
    if col_reg != register {
        return None;
    }
    if literal.is_null() {
        // Non-null-safe comparison against NULL is always falsy in WHERE/PREWHERE.
        return Some(RowSelection::indices(Vec::new()));
    }
    let col_ty = &call.arg_types()[side];
    let lit_ty = call.arg_types()[1 - side].remove_nullable();
    let view = buffer.view();
    if view.nulls.is_some() {
        return None;
    }
    match view.values {
        ColumnView::UInt64(values) if col_ty.is_unsigned_integer() && lit_ty.is_integer() => {
            match literal {
                Value::UInt64(v) => Some(match selection.contiguous(values) {
                    Some(slice) => select_u64_slice(slice, op, *v),
                    None => select_ord_selection!(values, selection, op, *v, u64),
                }),
                Value::Int64(v) if *v >= 0 => Some(match selection.contiguous(values) {
                    Some(slice) => select_u64_slice(slice, op, *v as u64),
                    None => select_ord_selection!(values, selection, op, *v as u64, u64),
                }),
                Value::Int64(_) => Some(match op {
                    ComparisonOp::NotEquals
                    | ComparisonOp::Greater
                    | ComparisonOp::GreaterOrEquals => RowSelection::All,
                    _ => RowSelection::indices(Vec::new()),
                }),
                _ => None,
            }
        }
        ColumnView::UInt32(values)
            if (col_ty.is_unsigned_integer() && lit_ty.is_integer())
                || (matches!(col_ty, DataType::DateTime(_))
                    && (matches!(lit_ty, DataType::DateTime(_)) || lit_ty.is_integer()))
                || (*col_ty == DataType::IPv4 && *lit_ty == DataType::IPv4) =>
        {
            match literal {
                Value::UInt64(v) => Some(select_ord_selection!(values, selection, op, *v, u64)),
                Value::Int64(v) if *v >= 0 => {
                    Some(select_ord_selection!(values, selection, op, *v as u64, u64))
                }
                Value::Int64(_) => Some(match op {
                    ComparisonOp::NotEquals
                    | ComparisonOp::Greater
                    | ComparisonOp::GreaterOrEquals => RowSelection::All,
                    _ => RowSelection::indices(Vec::new()),
                }),
                _ => None,
            }
        }
        ColumnView::UInt16(values)
            if (col_ty.is_unsigned_integer() && lit_ty.is_integer())
                || (*col_ty == DataType::Date
                    && (*lit_ty == DataType::Date || lit_ty.is_integer())) =>
        {
            match literal {
                Value::UInt64(v) => Some(select_ord_selection!(values, selection, op, *v, u64)),
                Value::Int64(v) if *v >= 0 => {
                    Some(select_ord_selection!(values, selection, op, *v as u64, u64))
                }
                Value::Int64(_) => Some(match op {
                    ComparisonOp::NotEquals
                    | ComparisonOp::Greater
                    | ComparisonOp::GreaterOrEquals => RowSelection::All,
                    _ => RowSelection::indices(Vec::new()),
                }),
                _ => None,
            }
        }
        ColumnView::Int64(values)
            if (matches!(
                col_ty,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            ) && lit_ty.is_integer())
                || matches!(
                    (col_ty, lit_ty),
                    (DataType::DateTime64(scale, _), DataType::DateTime64(other, _))
                        if scale == other
                ) =>
        {
            match literal {
                Value::Int64(v) => Some(select_ord_selection!(values, selection, op, *v, i64)),
                Value::UInt64(v) => match i64::try_from(*v) {
                    Ok(v) => Some(select_ord_selection!(values, selection, op, v, i64)),
                    Err(_) => Some(match op {
                        ComparisonOp::NotEquals
                        | ComparisonOp::Less
                        | ComparisonOp::LessOrEquals => RowSelection::All,
                        _ => RowSelection::indices(Vec::new()),
                    }),
                },
                _ => None,
            }
        }
        ColumnView::Int32(values)
            if (matches!(
                col_ty,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            ) && lit_ty.is_integer())
                || (*col_ty == DataType::Date32
                    && (*lit_ty == DataType::Date32 || lit_ty.is_integer())) =>
        {
            match literal {
                Value::Int64(v) => Some(select_ord_selection!(values, selection, op, *v, i64)),
                Value::UInt64(v) => match i64::try_from(*v) {
                    Ok(v) => Some(select_ord_selection!(values, selection, op, v, i64)),
                    Err(_) => Some(match op {
                        ComparisonOp::NotEquals
                        | ComparisonOp::Less
                        | ComparisonOp::LessOrEquals => RowSelection::All,
                        _ => RowSelection::indices(Vec::new()),
                    }),
                },
                _ => None,
            }
        }
        ColumnView::Float64(values)
            if *col_ty == DataType::Float64
                && (lit_ty.is_integer() || *lit_ty == DataType::Float64) =>
        {
            let target = exact_f64_literal(literal)?;
            Some(select_ord_selection!(values, selection, op, target, f64))
        }
        ColumnView::Strings { ends, bytes }
            if *col_ty == DataType::String
                && *lit_ty == DataType::String
                && call.source().collation.whole == coordinator_types::Collation::Binary
                && matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals) =>
        {
            let target = literal.as_bytes()?;
            let want_eq = op == ComparisonOp::Equals;
            select_binary_strings(buffer, ends, bytes, selection, |s| (s == target) == want_eq)
        }
        ColumnView::Dictionary {
            keys,
            codes,
            nullable: false,
        } if *col_ty == DataType::String
            && *lit_ty == DataType::String
            && call.source().collation.whole == coordinator_types::Collation::Binary
            && matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals) =>
        {
            let ColumnView::Strings { ends, bytes } = keys.as_ref() else {
                return None;
            };
            let target = literal.as_bytes()?;
            let want_eq = op == ComparisonOp::Equals;
            let dict_len = ends.len();
            let mut key_matches = vec![false; dict_len];
            let mut start = 0usize;
            let mut any_match = false;
            let mut all_match = true;
            for (k, slot) in key_matches.iter_mut().enumerate() {
                let end = ends.end(k);
                let hit = (&bytes[start..end] == target) == want_eq;
                *slot = hit;
                any_match |= hit;
                all_match &= hit;
                start = end;
            }
            if !any_match {
                return Some(RowSelection::indices(Vec::new()));
            }
            if all_match {
                return Some(RowSelection::All);
            }
            let total = selection.len(buffer.len());
            let mut rows = Vec::new();
            for pos in 0..total {
                let code = codes.get(selection.source_row(pos));
                if key_matches.get(code).copied().unwrap_or(false) {
                    rows.push(pos as u32);
                }
            }
            Some(if rows.len() == total {
                RowSelection::All
            } else {
                RowSelection::indices(rows)
            })
        }
        _ => None,
    }
}

/**
 * Evaluate a binary string predicate directly against a `ColumnView::Strings` buffer,
 * checking each repeating phase once when [`ColumnBuffer::string_cycles`] is present.
 */
fn select_binary_strings(
    buffer: &ColumnBuffer,
    ends: coordinator_columns::OffsetsView<'_>,
    bytes: &[u8],
    selection: &RowSelection,
    mut matches_slice: impl FnMut(&[u8]) -> bool,
) -> Option<RowSelection> {
    if let Some(cycles) = buffer.string_cycles() {
        let total = selection.len(buffer.len());
        let mut rows = Vec::new();
        if let [cycle] = cycles
            && cycle.start == 0
            && cycle.end == buffer.len()
            && cycle.period > 0
            && cycle.period <= 64
        {
            let mut mask = 0u64;
            let mut start = 0usize;
            for p in 0..cycle.period {
                let end = ends.end(p);
                if matches_slice(&bytes[start..end]) {
                    mask |= 1u64 << p;
                }
                start = end;
            }
            if mask == 0 {
                return Some(RowSelection::indices(Vec::new()));
            }
            let full_mask = if cycle.period == 64 {
                u64::MAX
            } else {
                (1u64 << cycle.period) - 1
            };
            if mask == full_mask {
                return Some(RowSelection::All);
            }
            let period = cycle.period;
            match selection {
                RowSelection::All => {
                    let n = buffer.len();
                    let mut phase = 0usize;
                    for i in 0..n {
                        if (mask >> phase) & 1 != 0 {
                            rows.push(i as u32);
                        }
                        phase += 1;
                        if phase == period {
                            phase = 0;
                        }
                    }
                }
                RowSelection::Range { start, end } => {
                    let s = *start as usize;
                    let e = *end as usize;
                    let mut phase = s % period;
                    for pos in 0..(e - s) {
                        if (mask >> phase) & 1 != 0 {
                            rows.push(pos as u32);
                        }
                        phase += 1;
                        if phase == period {
                            phase = 0;
                        }
                    }
                }
                RowSelection::Indices(indices) => {
                    for (pos, &idx) in indices.iter().enumerate() {
                        if (mask >> ((idx as usize) % period)) & 1 != 0 {
                            rows.push(pos as u32);
                        }
                    }
                }
            }
            return Some(if rows.len() == total {
                RowSelection::All
            } else {
                RowSelection::indices(rows)
            });
        }
    }
    let mut rows = Vec::new();
    let total = match selection {
        RowSelection::All => {
            let n = buffer.len();
            let mut start = 0usize;
            for i in 0..n {
                let end = ends.end(i);
                if matches_slice(&bytes[start..end]) {
                    rows.push(i as u32);
                }
                start = end;
            }
            n
        }
        RowSelection::Range { start, end } => {
            let s = *start as usize;
            let e = *end as usize;
            let mut byte_start = if s == 0 { 0 } else { ends.end(s - 1) };
            for (pos, i) in (s..e).enumerate() {
                let byte_end = ends.end(i);
                if matches_slice(&bytes[byte_start..byte_end]) {
                    rows.push(pos as u32);
                }
                byte_start = byte_end;
            }
            e - s
        }
        RowSelection::Indices(indices) => {
            for (pos, &idx) in indices.iter().enumerate() {
                let i = idx as usize;
                let byte_start = if i == 0 { 0 } else { ends.end(i - 1) };
                let byte_end = ends.end(i);
                if matches_slice(&bytes[byte_start..byte_end]) {
                    rows.push(pos as u32);
                }
            }
            indices.len()
        }
    };
    Some(if rows.len() == total {
        RowSelection::All
    } else {
        RowSelection::indices(rows)
    })
}

fn collect_or_arms<'a>(expr: &'a EvalExpr, out: &mut Vec<&'a EvalExpr>) {
    if let EvalExpr::Or(left, right) = expr {
        collect_or_arms(left, out);
        collect_or_arms(right, out);
    } else {
        out.push(expr);
    }
}

fn single_column_ref(expr: &EvalExpr) -> Option<usize> {
    let mut found: Option<usize> = None;
    fn visit(expr: &EvalExpr, found: &mut Option<usize>) -> bool {
        match expr {
            EvalExpr::Compare {
                null_safe: false,
                left,
                right,
                ..
            } => {
                let reg = match (left.as_ref(), right.as_ref()) {
                    (EvalExpr::Column(r), EvalExpr::Literal(_))
                    | (EvalExpr::Literal(_), EvalExpr::Column(r)) => *r,
                    _ => return false,
                };
                match *found {
                    None => *found = Some(reg),
                    Some(prev) if prev == reg => {}
                    Some(_) => return false,
                }
                true
            }
            EvalExpr::Between {
                subject, low, high, ..
            } => {
                let (EvalExpr::Column(reg), EvalExpr::Literal(_), EvalExpr::Literal(_)) =
                    (subject.as_ref(), low.as_ref(), high.as_ref())
                else {
                    return false;
                };
                match *found {
                    None => *found = Some(*reg),
                    Some(prev) if prev == *reg => {}
                    Some(_) => return false,
                }
                true
            }
            EvalExpr::And(a, b) | EvalExpr::Or(a, b) => visit(a, found) && visit(b, found),
            _ => false,
        }
    }
    if visit(expr, &mut found) { found } else { None }
}

/**
 * Evaluate a single-column `OR` disjunction directly into a [`RowSelection`].
 *
 * Uses a single cycled/linear scan for binary string equality lists (`col = 'a' OR col = 'b'`),
 * a single fused slice pass for `Float64` range disjunctions (`val < 150 OR val >= 850`),
 * and sorted-index union for general single-column `OR` predicates.
 */
fn eval_column_or_selection(
    expr: &EvalExpr,
    register: usize,
    buffer: &ColumnBuffer,
    selection: &RowSelection,
) -> Option<RowSelection> {
    let view = buffer.view();
    if view.nulls.is_some() {
        return None;
    }
    let mut arms = Vec::new();
    collect_or_arms(expr, &mut arms);
    if arms.len() < 2 {
        return None;
    }
    if let ColumnView::Strings { ends, bytes } = view.values {
        let mut targets: Vec<&[u8]> = Vec::with_capacity(arms.len());
        let mut all_str_eq = true;
        for arm in &arms {
            let EvalExpr::Compare {
                op: ComparisonOp::Equals,
                null_safe: false,
                left,
                right,
                call,
            } = arm
            else {
                all_str_eq = false;
                break;
            };
            let (col_reg, lit, side) = match (left.as_ref(), right.as_ref()) {
                (EvalExpr::Column(r), EvalExpr::Literal(l)) => (*r, l, 0),
                (EvalExpr::Literal(l), EvalExpr::Column(r)) => (*r, l, 1),
                _ => {
                    all_str_eq = false;
                    break;
                }
            };
            if col_reg != register
                || call.arg_types()[side] != DataType::String
                || *call.arg_types()[1 - side].remove_nullable() != DataType::String
                || call.source().collation.whole != coordinator_types::Collation::Binary
            {
                all_str_eq = false;
                break;
            }
            if !lit.is_null() {
                let Some(b) = lit.as_bytes() else {
                    all_str_eq = false;
                    break;
                };
                targets.push(b);
            }
        }
        if all_str_eq {
            if targets.is_empty() {
                return Some(RowSelection::indices(Vec::new()));
            }
            return select_binary_strings(buffer, ends, bytes, selection, |s| targets.contains(&s));
        }
    }
    if let ColumnView::Float64(values) = view.values {
        let mut checks: Vec<(ComparisonOp, f64)> = Vec::with_capacity(arms.len());
        let mut all_f64 = true;
        for arm in &arms {
            let EvalExpr::Compare {
                op,
                null_safe: false,
                left,
                right,
                call,
            } = arm
            else {
                all_f64 = false;
                break;
            };
            let (col_reg, lit, op, side) = match (left.as_ref(), right.as_ref()) {
                (EvalExpr::Column(r), EvalExpr::Literal(l)) => (*r, l, *op, 0),
                (EvalExpr::Literal(l), EvalExpr::Column(r)) => (*r, l, flip_comparison(*op), 1),
                _ => {
                    all_f64 = false;
                    break;
                }
            };
            let col_ty = &call.arg_types()[side];
            let lit_ty = call.arg_types()[1 - side].remove_nullable();
            if col_reg != register
                || *col_ty != DataType::Float64
                || !(lit_ty.is_integer() || *lit_ty == DataType::Float64)
            {
                all_f64 = false;
                break;
            }
            if !lit.is_null() {
                let Some(t) = exact_f64_literal(lit) else {
                    all_f64 = false;
                    break;
                };
                checks.push((op, t));
            }
        }
        if all_f64 {
            if checks.is_empty() {
                return Some(RowSelection::indices(Vec::new()));
            }
            let total = selection.len(buffer.len());
            let mut rows = Vec::new();
            if let Some(slice) = selection.contiguous(values) {
                if let [(op0, t0), (op1, t1)] = checks.as_slice() {
                    let (op0, t0, op1, t1) = (*op0, *t0, *op1, *t1);
                    for (i, &v) in slice.iter().enumerate() {
                        if eval_f64_cmp(v, op0, t0) || eval_f64_cmp(v, op1, t1) {
                            rows.push(i as u32);
                        }
                    }
                } else {
                    for (i, &v) in slice.iter().enumerate() {
                        if checks.iter().any(|&(op, t)| eval_f64_cmp(v, op, t)) {
                            rows.push(i as u32);
                        }
                    }
                }
            } else {
                for pos in 0..total {
                    let v = values[selection.source_row(pos)];
                    if checks.iter().any(|&(op, t)| eval_f64_cmp(v, op, t)) {
                        rows.push(pos as u32);
                    }
                }
            }
            return Some(if rows.len() == total {
                RowSelection::All
            } else {
                RowSelection::indices(rows)
            });
        }
    }
    let total = selection.len(buffer.len());
    let mut merged: Vec<u32> = Vec::new();
    for arm in arms {
        let sel = eval_column_prewhere_selection(arm, register, buffer, selection)?;
        match sel {
            RowSelection::All => return Some(RowSelection::All),
            RowSelection::Range { start, end } => {
                if start == 0 && end as usize == total {
                    return Some(RowSelection::All);
                }
                let range_vec: Vec<u32> = (start..end).collect();
                merged = union_sorted_u32(&merged, &range_vec);
            }
            RowSelection::Indices(idx) => {
                if !idx.is_empty() {
                    if merged.is_empty() {
                        merged = idx.to_vec();
                    } else {
                        merged = union_sorted_u32(&merged, &idx);
                    }
                }
            }
        }
        if merged.len() == total {
            return Some(RowSelection::All);
        }
    }
    Some(RowSelection::indices(merged))
}
fn union_sorted_u32(a: &[u32], b: &[u32]) -> Vec<u32> {
    let mut out = Vec::with_capacity(a.len() + b.len());
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => {
                out.push(a[i]);
                i += 1;
            }
            std::cmp::Ordering::Greater => {
                out.push(b[j]);
                j += 1;
            }
            std::cmp::Ordering::Equal => {
                out.push(a[i]);
                i += 1;
                j += 1;
            }
        }
    }
    out.extend_from_slice(&a[i..]);
    out.extend_from_slice(&b[j..]);
    out
}

/**
 * Evaluate a planner-approved storage predicate directly into a [`RowSelection`],
 * skipping intermediate boolean byte masks on simple contiguous numeric comparisons.
 */
pub fn eval_block_prewhere_selection(expr: &EvalExpr, block: &Block) -> Result<RowSelection> {
    if let Some((reg, _, _)) = float_range(expr)
        && let Some((buffer, selection)) = block.column(reg)?.buffer()
        && let Some(selected) = eval_column_prewhere_selection(expr, reg, buffer, selection)
    {
        return Ok(selected);
    }
    if let EvalExpr::And(left, right) = expr {
        let rows = block.rows();
        let left_sel = eval_block_prewhere_selection(left, block)?;
        let kept = left_sel.len(rows);
        if kept == 0 {
            return Ok(RowSelection::indices(Vec::new()));
        }
        if matches!(left_sel, RowSelection::All) {
            return eval_block_prewhere_selection(right, block);
        }
        let filtered = block.selected(left_sel.clone())?;
        let right_sel = eval_block_prewhere_selection(right, &filtered)?;
        return Ok(left_sel.select(&right_sel, rows));
    }
    if let EvalExpr::Compare { left, right, .. } = expr {
        let reg = match (left.as_ref(), right.as_ref()) {
            (EvalExpr::Column(reg), EvalExpr::Literal(_))
            | (EvalExpr::Literal(_), EvalExpr::Column(reg)) => Some(*reg),
            _ => None,
        };
        if let Some(reg) = reg
            && let Some((buffer, selection)) = block.column(reg)?.buffer()
            && let Some(selected) = eval_column_prewhere_selection(expr, reg, buffer, selection)
        {
            return Ok(selected);
        }
    }
    if let EvalExpr::Between {
        subject, low, high, ..
    } = expr
        && let (EvalExpr::Column(reg), EvalExpr::Literal(_), EvalExpr::Literal(_)) =
            (subject.as_ref(), low.as_ref(), high.as_ref())
        && let Some((buffer, selection)) = block.column(*reg)?.buffer()
        && let Some(selected) = eval_column_prewhere_selection(expr, *reg, buffer, selection)
    {
        return Ok(selected);
    }
    if let EvalExpr::Or(..) = expr
        && let Some(reg) = single_column_ref(expr)
        && let Some((buffer, selection)) = block.column(reg)?.buffer()
        && let Some(selected) = eval_column_prewhere_selection(expr, reg, buffer, selection)
    {
        return Ok(selected);
    }
    Ok(eval_block_prewhere(expr, block)?.true_selection())
}

/**
 * Evaluate a simple column-vs-literal filter (or `AND` conjunction of them) directly into a
 * [`RowSelection`] without allocating intermediate boolean or nullable mask columns.
 *
 * Returns `None` when any sub-expression cannot use the direct slice fast path, preserving
 * full three-valued and error-reporting semantics via the regular block evaluator.
 */
pub fn eval_simple_filter_selection(expr: &EvalExpr, block: &Block) -> Option<RowSelection> {
    match expr {
        EvalExpr::Compare { left, right, .. } => {
            let reg = match (left.as_ref(), right.as_ref()) {
                (EvalExpr::Column(reg), EvalExpr::Literal(_))
                | (EvalExpr::Literal(_), EvalExpr::Column(reg)) => *reg,
                _ => return None,
            };
            let (buffer, selection) = block.column(reg).ok()?.buffer()?;
            eval_column_prewhere_selection(expr, reg, buffer, selection)
        }
        EvalExpr::Between {
            subject, low, high, ..
        } => {
            let (EvalExpr::Column(reg), EvalExpr::Literal(_), EvalExpr::Literal(_)) =
                (subject.as_ref(), low.as_ref(), high.as_ref())
            else {
                return None;
            };
            let (buffer, selection) = block.column(*reg).ok()?.buffer()?;
            eval_column_prewhere_selection(expr, *reg, buffer, selection)
        }
        EvalExpr::And(left, right) => {
            if let Some((reg, _, _)) = float_range(expr)
                && let Some((buffer, selection)) = block.column(reg).ok()?.buffer()
                && let Some(selected) = eval_column_prewhere_selection(expr, reg, buffer, selection)
            {
                return Some(selected);
            }
            // Only short-circuit when the right side is also a pure column-vs-literal
            // comparison so deferred errors on arbitrary RHS expressions remain observable.
            if !is_simple_column_literal_conjunction(right) {
                return None;
            }
            let rows = block.rows();
            let left_sel = eval_simple_filter_selection(left, block)?;
            if left_sel.len(rows) == 0 {
                return Some(RowSelection::indices(Vec::new()));
            }
            if matches!(left_sel, RowSelection::All) {
                return eval_simple_filter_selection(right, block);
            }
            let filtered = block.selected(left_sel.clone()).ok()?;
            let right_sel = eval_simple_filter_selection(right, &filtered)?;
            Some(left_sel.select(&right_sel, rows))
        }
        EvalExpr::Or(..) => {
            let reg = single_column_ref(expr)?;
            let (buffer, selection) = block.column(reg).ok()?.buffer()?;
            eval_column_prewhere_selection(expr, reg, buffer, selection)
        }
        _ => None,
    }
}

fn is_simple_column_literal_conjunction(expr: &EvalExpr) -> bool {
    match expr {
        EvalExpr::Compare {
            null_safe: false,
            left,
            right,
            ..
        } => matches!(
            (left.as_ref(), right.as_ref()),
            (EvalExpr::Column(_), EvalExpr::Literal(_))
                | (EvalExpr::Literal(_), EvalExpr::Column(_))
        ),
        EvalExpr::Between {
            subject, low, high, ..
        } => matches!(
            (subject.as_ref(), low.as_ref(), high.as_ref()),
            (
                EvalExpr::Column(_),
                EvalExpr::Literal(_),
                EvalExpr::Literal(_)
            )
        ),
        EvalExpr::And(left, right) => {
            is_simple_column_literal_conjunction(left)
                && is_simple_column_literal_conjunction(right)
        }
        _ => false,
    }
}
